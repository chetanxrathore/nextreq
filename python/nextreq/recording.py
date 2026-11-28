"""Record real HTTP exchanges once and replay them in tests: ``Cassette``.

A cassette takes the place of the transport, below redirects, cookies, auth,
retries and the cache. Every exchange is recorded on its own (each redirect
hop, each authentication challenge), so a replay runs the client's whole
pipeline again, only without a network.
"""

from __future__ import annotations

import base64
import json
import os
import threading
import time
from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING, Any, Final, Literal, Union
from urllib.parse import parse_qsl, urlencode

from .exceptions import NextReqError
from .models import Headers, Request, Response

if TYPE_CHECKING:
    from typing_extensions import Self

__all__ = ["Cassette", "CassetteMiss", "CassetteTypes"]

FORMAT_VERSION: Final = 1
REDACTED: Final = "REDACTED"
DEFAULT_REDACTED_HEADERS: Final = (
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "x-api-key",
    "x-auth-token",
)

Mode = Literal["once", "replay", "record", "append"]
_MODES: Final = ("once", "replay", "record", "append")
_MATCHERS: Final = ("method", "url", "path", "query", "body")

Interaction = dict[str, Any]
BeforeRecord = Callable[[Interaction], Union[Interaction, None]]

active: Cassette | None = None
"""The cassette a ``with Cassette(...):`` block has switched on for every client
that uses the network. The clients read this on each exchange."""
_stack: list[Cassette] = []
_stack_lock = threading.Lock()


class CassetteMiss(NextReqError, AssertionError):
    """A request has no recorded response left, and the cassette may not record one."""


def _encode_body(body: bytes | None) -> dict[str, str] | None:
    if not body:
        return None
    try:
        return {"text": body.decode("utf-8")}
    except UnicodeDecodeError:
        return {"base64": base64.b64encode(body).decode("ascii")}


def _decode_body(stored: Any) -> bytes:
    if not stored:
        return b""
    if "text" in stored:
        return str(stored["text"]).encode("utf-8")
    return base64.b64decode(stored["base64"])


def _redact(name: str, value: str) -> str:
    """Hide a header's value. Cookies keep their names and attributes, so that
    a replay still fills the cookie jar and sends a ``Cookie`` header."""
    if name == "set-cookie":
        pair, separator, attributes = value.partition(";")
        cookie, equals, _ = pair.partition("=")
        return f"{cookie}={REDACTED}{separator}{attributes}" if equals else REDACTED
    if name == "cookie":
        names = [part.partition("=")[0].strip() for part in value.split(";") if part.strip()]
        return "; ".join(f"{cookie}={REDACTED}" for cookie in names)
    return REDACTED


class _Recorded:
    """One interaction read from the file, and how often it was replayed."""

    __slots__ = ("data", "plays")

    def __init__(self, data: Interaction) -> None:
        self.data = data
        self.plays = 0


class Cassette:
    """Responses recorded from a real server, replayed in later runs.

    ::

        # For one client:
        client = nextreq.Client(cassette="tests/cassettes/users.json")

        # For every client in a block, without touching the code under test:
        with nextreq.Cassette("tests/cassettes/sync.json"):
            sync_users()

    The first run sends the requests and writes the exchanges to the file.
    Later runs answer from the file and never touch the network; a request
    that was not recorded raises :class:`CassetteMiss`. A replay does not
    wait: neither for a rate limit nor between the retries it replays.

    Args:
        path: the JSON file. Commit it with the tests.
        mode: ``"once"`` (default) records if the file does not exist and only
            replays if it does. ``"replay"`` only replays, and the file must
            exist. ``"record"`` sends everything and writes the file anew.
            ``"append"`` replays what is recorded and records the rest.
        match: what makes a request the same as a recorded one. Any of
            ``"method"``, ``"url"`` (with the query string), ``"path"`` (the
            URL without it), ``"query"`` (the parameters, in any order) and
            ``"body"``. Default: method and URL.
        allow_repeats: by default each recorded response is replayed once,
            in the order of recording, so a request sent more often than it
            was recorded is noticed. ``True`` replays the last one again.
        redact_headers: names of headers whose values are replaced with
            ``REDACTED`` in the file, in requests and responses. Default:
            ``Authorization``, ``Proxy-Authorization``, ``Cookie``,
            ``Set-Cookie``, ``X-API-Key`` and ``X-Auth-Token``. Cookies keep
            their names, so a replay still fills the cookie jar. Bodies are
            written as they are: use ``before_record`` for a secret in one.
        redact_query: names of query parameters whose values are replaced in
            the file, such as ``api_key``. They are then ignored for matching.
        before_record: called with each interaction (a ``dict`` in the shape
            of the file) before it is kept. It may change the interaction and
            return it, for example to remove a secret from a body, or return
            ``None`` to leave it out.

    The file is written when the client that was given the path is closed,
    when a ``with`` block ends, or by :meth:`save`. WebSockets are not
    recorded. While recording, a streamed response is read to its end before
    it is handed out, so an endless stream cannot be recorded.
    """

    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        mode: Mode = "once",
        match: Iterable[str] = ("method", "url"),
        allow_repeats: bool = False,
        redact_headers: Iterable[str] = DEFAULT_REDACTED_HEADERS,
        redact_query: Iterable[str] = (),
        before_record: BeforeRecord | None = None,
    ) -> None:
        if mode not in _MODES:
            raise ValueError(f"mode must be one of {', '.join(map(repr, _MODES))}; got {mode!r}")
        if isinstance(match, str):
            match = (match,)
        matchers = tuple(match)
        unknown = [name for name in matchers if name not in _MATCHERS]
        if unknown or not matchers:
            raise ValueError(
                f"match takes one or more of {', '.join(map(repr, _MATCHERS))}; got {matchers!r}"
            )
        if isinstance(redact_headers, str) or isinstance(redact_query, str):
            raise TypeError("redact_headers and redact_query take a list of names, not a string")
        self.path: Final = os.path.expanduser(os.fspath(path))
        self.mode: Final[Mode] = mode
        self.match: Final = matchers
        self.allow_repeats: Final = allow_repeats
        self.played = 0
        """Responses answered from the file so far."""
        self.recorded = 0
        """Exchanges recorded from the network so far."""
        self._redact_headers = frozenset(name.lower() for name in redact_headers)
        self._redact_query = frozenset(redact_query)
        self._before_record = before_record
        self._lock = threading.Lock()
        self._loaded: list[_Recorded] = []
        self._index: dict[tuple[Any, ...], list[_Recorded]] = {}
        self._new: list[Interaction] = []
        self._dirty = False

        exists = os.path.exists(self.path)
        if mode == "replay" and not exists:
            raise FileNotFoundError(
                f"Cassette {self.path!r} does not exist. Record it first with mode='once'."
            )
        # Whether requests are answered from the file, and whether a request
        # that is not in it may go to the network and be recorded.
        self._replays = mode in ("replay", "append") or (mode == "once" and exists)
        self._records = mode in ("record", "append") or (mode == "once" and not exists)
        if exists and self._replays:
            self._load()

    # -- the file ----------------------------------------------------------

    def _load(self) -> None:
        try:
            with open(self.path, encoding="utf-8") as file:
                document = json.load(file)
            if document["version"] != FORMAT_VERSION:
                raise ValueError(f"unsupported format version {document['version']!r}")
            for data in document["interactions"]:
                recorded = _Recorded(data)
                request = data["request"]
                # Scrubbed again, so that names added to redact_query since the
                # recording are ignored for matching too.
                url = self._scrub_url(request["url"])
                key = self._key(request["method"], url, _decode_body(request.get("body")))
                data["response"]["status"] = int(data["response"]["status"])
                self._loaded.append(recorded)
                self._index.setdefault(key, []).append(recorded)
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"{self.path!r} is not a nextreq cassette: {exc!r}") from None

    def save(self) -> None:
        """Write what was recorded to the file. Does nothing if nothing was."""
        with self._lock:
            if not self._dirty:
                return
            interactions = [recorded.data for recorded in self._loaded] + self._new
            document = {"version": FORMAT_VERSION, "interactions": interactions}
            directory = os.path.dirname(self.path)
            if directory:
                os.makedirs(directory, exist_ok=True)
            temporary = f"{self.path}.{os.getpid()}.tmp"
            try:
                with open(temporary, "w", encoding="utf-8", newline="\n") as file:
                    json.dump(document, file, indent=2, ensure_ascii=False)
                    file.write("\n")
                os.replace(temporary, self.path)
            except BaseException:
                if os.path.exists(temporary):
                    os.unlink(temporary)
                raise
            self._dirty = False

    def close(self) -> None:
        """Same as :meth:`save`."""
        self.save()

    # -- matching ----------------------------------------------------------

    def _scrub_url(self, url: str) -> str:
        """The URL as it is written to the file and compared: no fragment, and
        the values of the redacted query parameters replaced."""
        url = url.partition("#")[0]
        if not self._redact_query:
            return url
        base, mark, query = url.partition("?")
        if not mark:
            return url
        pairs = parse_qsl(query, keep_blank_values=True)
        if not any(name in self._redact_query for name, _ in pairs):
            return url
        scrubbed = [
            (name, REDACTED if name in self._redact_query else value) for name, value in pairs
        ]
        return f"{base}?{urlencode(scrubbed)}"

    def _key(self, method: str, url: str, body: bytes) -> tuple[Any, ...]:
        base, _, query = url.partition("?")
        parts: list[Any] = []
        for name in self.match:
            if name == "method":
                parts.append(method)
            elif name == "url":
                parts.append(url)
            elif name == "path":
                parts.append(base)
            elif name == "query":
                parts.append(tuple(sorted(parse_qsl(query, keep_blank_values=True))))
            else:
                parts.append(body)
        return tuple(parts)

    # -- what the clients call ---------------------------------------------

    def _play(self, request: Request) -> Response | None:
        """The recorded response for ``request``; ``None`` to send it and record.

        Raises :class:`CassetteMiss` when there is none and it may not be recorded.
        """
        if not self._replays:
            return None
        started = time.perf_counter()
        url = self._scrub_url(request.url._url)
        key = self._key(request.method, url, request.content if request.stream is None else b"")
        chosen: _Recorded | None = None
        with self._lock:
            candidates = self._index.get(key, ())
            for recorded in candidates:
                if recorded.plays == 0:
                    chosen = recorded
                    break
            if chosen is None and candidates and self.allow_repeats:
                chosen = candidates[-1]
            if chosen is not None:
                chosen.plays += 1
                self.played += 1
        if chosen is None:
            if self._records:
                return None
            raise CassetteMiss(self._describe_miss(request, url, len(candidates)), request=request)
        stored = chosen.data["response"]
        response = Response(
            stored["status"],
            headers=[(name, value) for name, value in stored.get("headers", ())],
            content=_decode_body(stored.get("body")),
            request=request,
            http_version=stored.get("http_version", "HTTP/1.1"),
        )
        response.from_cassette = True
        response._timings = (time.perf_counter() - started, None, None, None, None)
        return response

    def _record(self, request: Request, response: Response) -> None:
        """Keep an exchange. The response body must have been read."""
        data: Interaction = {
            "request": {
                "method": request.method,
                "url": self._scrub_url(request.url._url),
                "headers": self._headers(request.headers),
                # A body that was streamed to the server is gone by now.
                "body": _encode_body(request.content if request.stream is None else None),
            },
            "response": {
                "status": response.status_code,
                "http_version": response.http_version,
                "headers": self._headers(response.headers),
                "body": _encode_body(response._content),
            },
        }
        if self._before_record is not None:
            edited = self._before_record(data)
            if edited is None:
                return
            data = edited
        with self._lock:
            self._new.append(data)
            self.recorded += 1
            self._dirty = True

    def _headers(self, headers: Headers) -> list[list[str]]:
        redact = self._redact_headers
        return [
            [name, _redact(name, value) if name in redact else value]
            for name, value in headers._list
        ]

    def _describe_miss(self, request: Request, url: str, recorded: int) -> str:
        what = f"{request.method} {url}"
        if recorded:
            times = "once" if recorded == 1 else f"{recorded} times"
            reason = f"it was recorded {times}, and every recording has been replayed"
            hint = "Pass allow_repeats=True to replay the last one again"
        else:
            reason = f"none of its {len(self._loaded)} recorded exchanges matches on {self.match!r}"
            hint = "Delete the file to record it again"
        return (
            f"No recorded response for {what} in cassette {self.path!r}: {reason}. "
            f"{hint}, or use mode='append' to record what is missing."
        )

    # -- inspection --------------------------------------------------------

    @property
    def interactions(self) -> list[Interaction]:
        """Every interaction: those read from the file, then those recorded since."""
        with self._lock:
            return [recorded.data for recorded in self._loaded] + list(self._new)

    def __len__(self) -> int:
        with self._lock:
            return len(self._loaded) + len(self._new)

    def assert_all_played(self) -> None:
        """Raise ``AssertionError`` if a recorded response was never replayed."""
        with self._lock:
            unused = [recorded.data["request"] for recorded in self._loaded if not recorded.plays]
        if unused:
            listing = ", ".join(f"{request['method']} {request['url']}" for request in unused)
            raise AssertionError(
                f"{len(unused)} recorded response(s) in {self.path!r} were not replayed: {listing}"
            )

    # -- switching it on for every client ----------------------------------

    def __enter__(self) -> Self:
        global active
        with _stack_lock:
            _stack.append(self)
            active = self
        return self

    def __exit__(self, *exc_info: object) -> None:
        global active
        with _stack_lock:
            if self in _stack:
                _stack.remove(self)
            active = _stack[-1] if _stack else None
        self.save()

    def __repr__(self) -> str:
        return f"<Cassette {self.path!r} mode={self.mode!r} played={self.played} recorded={self.recorded}>"


CassetteTypes = Union[str, "os.PathLike[str]", Cassette, None]


def coerce_cassette(value: CassetteTypes) -> Cassette | None:
    if value is None or isinstance(value, Cassette):
        return value
    if isinstance(value, (str, os.PathLike)):
        return Cassette(value)
    raise TypeError("cassette must be a file path or a Cassette")
