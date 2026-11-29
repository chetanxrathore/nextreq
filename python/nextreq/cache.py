"""A private HTTP cache: ``Cache`` and the ``cache=`` client option.

The cache follows RFC 9111 as a *private* cache: it decides from the
response's own headers how long it may be reused, and asks the server whether
a stored response is still current (``If-None-Match`` / ``If-Modified-Since``)
once that time is over. It sits next to the transport, below redirects,
retries and auth, so it works the same for the network and for the mock,
ASGI and WSGI transports.
"""

from __future__ import annotations

import datetime
import hashlib
import json
import os
import re
import threading
import time
import weakref
from collections import OrderedDict
from collections.abc import Callable
from email.utils import parsedate_to_datetime
from typing import TYPE_CHECKING, Any, Final, Literal, Union

from .models import URL, Headers, Request, Response

if TYPE_CHECKING:
    from typing_extensions import Self

__all__ = ["Cache", "CacheTypes"]

DEFAULT_MAX_SIZE: Final = 100 * 1024 * 1024
DEFAULT_MAX_ENTRY_SIZE: Final = 10 * 1024 * 1024

_SCHEMA: Final = 1
_MAX_VARIANTS: Final = 8
"""Stored responses kept per URL (one per combination of ``Vary`` values)."""
_ENTRY_OVERHEAD: Final = 200
_TOUCH_INTERVAL: Final = 60.0
"""A cache file records the last use of a response at most this often, so
that reading from it does not mean writing to it every time."""
_EVICT_TO: Final = 0.9

_METHODS: Final = frozenset({"GET", "HEAD"})
_SAFE_METHODS: Final = frozenset({"GET", "HEAD", "OPTIONS", "TRACE"})
# Statuses that may be stored without the response saying so (RFC 9110, 15.1).
_HEURISTIC_STATUSES: Final = frozenset({200, 203, 204, 300, 301, 308, 404, 405, 410, 414, 501})
# Statuses that are stored only when the response states its own lifetime.
_EXPLICIT_STATUSES: Final = frozenset({302, 307})
STALE_ERROR_STATUSES: Final = frozenset({500, 502, 503, 504})
"""Answers for which a stored response may stand in (``stale-if-error``)."""
# A request that carries one of these manages validation or ranges itself.
_BYPASS_HEADERS: Final = frozenset(
    {"range", "if-none-match", "if-modified-since", "if-match", "if-unmodified-since", "if-range"}
)
_NOT_STORED: Final = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
        # Cookies are applied once, when the response arrives from the server.
        "set-cookie",
    }
)
# Headers of a 304 that describe the 304 itself, not the stored response.
_NOT_UPDATED: Final = _NOT_STORED | {"content-length", "content-encoding", "content-range"}
_HEURISTIC_FRACTION: Final = 0.1
_HEURISTIC_LIMIT: Final = 86400.0
_DEFAULT_VARY: Final = ("authorization",)
_MAX_ALONE: Final = 2048
"""URLs remembered as answering with responses that cannot be stored. Requests
for them are not held back to share a fetch: there would be nothing to share."""

_DIRECTIVE = re.compile(r'\s*([^=,\s]+)\s*(?:=\s*("(?:[^"\\]|\\.)*"|[^,]*))?\s*(?:,|$)')


def _directives(value: str | None) -> dict[str, str]:
    """Parse ``Cache-Control`` into ``{directive: argument}`` (``""`` if none)."""
    if not value:
        return {}
    found: dict[str, str] = {}
    for name, argument in _DIRECTIVE.findall(value):
        found.setdefault(name.lower(), argument.strip().strip('"'))
    return found


def _seconds(value: str | None) -> float | None:
    """A delta-seconds argument, or ``None`` when it is missing or malformed."""
    if not value:
        return None
    try:
        seconds = int(value)
    except ValueError:
        return None
    return float(seconds) if seconds >= 0 else None


def _http_date(value: str | None) -> float | None:
    """An HTTP date as seconds since the epoch, or ``None`` if it is not one."""
    if not value:
        return None
    try:
        moment = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=datetime.timezone.utc)
    try:
        return moment.timestamp()
    except (OverflowError, OSError):
        return None


def _key(method: str, url: str) -> str:
    return f"{method} {url.partition('#')[0]}"


def _vary_names(headers: Headers) -> tuple[str, ...] | None:
    """Request headers a stored response depends on; ``None`` for ``Vary: *``.

    ``Authorization`` is always among them, so that one cache used with
    several sets of credentials never hands one user's response to another.
    """
    names = {"authorization"}
    value = headers.get("vary")
    if value:
        for part in value.split(","):
            name = part.strip().lower()
            if name == "*":
                return None
            if name:
                names.add(name)
    return tuple(sorted(names))


def _variant(names: tuple[str, ...], headers: Headers) -> str:
    """Identify the request's values of ``names``.

    A digest, so that credentials and cookies are never written to the cache.
    """
    digest = hashlib.sha256()
    for name in names:
        value = headers.get(name)
        digest.update(name.encode("utf-8", "surrogateescape"))
        digest.update(b"\x00" if value is None else b"\x01")
        if value is not None:
            digest.update(value.encode("utf-8", "surrogateescape"))
        digest.update(b"\x00")
    return digest.hexdigest()[:32]


class _Entry:
    """One stored response."""

    __slots__ = (
        "_directives",
        "_initial_age",
        "body",
        "headers",
        "http_version",
        "request_time",
        "response_time",
        "status",
        "variant",
        "vary",
    )

    def __init__(
        self,
        status: int,
        http_version: str,
        headers: list[tuple[str, str]],
        body: bytes,
        vary: tuple[str, ...],
        variant: str,
        request_time: float,
        response_time: float,
    ) -> None:
        self.status = status
        self.http_version = http_version
        self.headers = headers
        self.body = body
        self.vary = vary
        self.variant = variant
        self.request_time = request_time
        self.response_time = response_time
        # Parsed on first use and kept: an entry never changes.
        self._directives: dict[str, str] | None = None
        self._initial_age: float | None = None

    def header(self, name: str) -> str | None:
        values = [value for key, value in self.headers if key == name]
        return ", ".join(values) if values else None

    @property
    def directives(self) -> dict[str, str]:
        """The response's ``Cache-Control`` directives."""
        found = self._directives
        if found is None:
            found = self._directives = _directives(self.header("cache-control"))
        return found

    @property
    def size(self) -> int:
        headers = sum(len(key) + len(value) for key, value in self.headers)
        return len(self.body) + headers + _ENTRY_OVERHEAD

    def age(self, now: float) -> float:
        """The response's current age in seconds (RFC 9111, 4.2.3)."""
        initial = self._initial_age
        if initial is None:
            date = _http_date(self.header("date"))
            apparent = max(0.0, self.response_time - date) if date is not None else 0.0
            reported = _seconds(self.header("age")) or 0.0
            corrected = reported + max(0.0, self.response_time - self.request_time)
            initial = self._initial_age = max(apparent, corrected)
        return initial + max(0.0, now - self.response_time)


_FlightName = tuple[str, str, Union[str, None]]
"""What makes two requests ask for the same response: the method and URL, the
values of the headers the response varies by, and the cookies."""


class _Flight:
    """A request that is on its way, and the requests that wait for its answer."""

    __slots__ = ("done", "entry", "name", "wakers")

    def __init__(self, name: _FlightName) -> None:
        self.name = name
        self.done = False
        self.entry: _Entry | None = None
        """What the request brought back and stored, for those that waited."""
        self.wakers: list[Callable[[], None]] = []


class _Plan:
    """What the cache decided for one request, carried through the exchange."""

    __slots__ = (
        "added",
        "entry",
        "flight",
        "key",
        "plain",
        "refresh",
        "request_time",
        "response",
        "vary",
    )

    def __init__(self, key: str, request_time: float) -> None:
        self.key = key
        self.request_time = request_time
        self.entry: _Entry | None = None
        """A stored response that has to be checked with the server first."""
        self.response: Response | None = None
        """The answer, when the server does not have to be asked at all."""
        self.added: list[str] = []
        """Validation headers this plan put on the request. The client takes
        them off again when the exchange is over, however it ends."""
        self.plain = False
        """The request asks nothing special of the cache (no ``Cache-Control``
        of its own), so a response fetched for an identical request will do."""
        self.vary: tuple[str, ...] = _DEFAULT_VARY
        """The request headers that responses stored for this URL depend on."""
        self.flight: _Flight | None = None
        """Set while this request is the one that others wait for."""
        self.refresh: _FlightName | None = None
        """Set when ``response`` is past its lifetime and the client is to
        check it with the server in the background (stale-while-revalidate)."""

    def restore(self, request: Request) -> None:
        headers = request.headers
        for name in self.added:
            if name in headers:
                del headers[name]
        self.added = []


# -- storage --------------------------------------------------------------------


class _MemoryStore:
    """Stored responses in a dictionary, least recently used evicted first."""

    def __init__(self, max_size: int) -> None:
        self._max = max_size
        self._entries: OrderedDict[tuple[str, str], _Entry] = OrderedDict()
        self._variants: dict[str, list[str]] = {}
        self._size = 0

    def vary_sets(self, key: str) -> list[tuple[str, ...]]:
        seen: list[tuple[str, ...]] = []
        for variant in reversed(self._variants.get(key, ())):
            names = self._entries[key, variant].vary
            if names not in seen:
                seen.append(names)
        return seen

    def get(self, key: str, variant: str) -> _Entry | None:
        entry = self._entries.get((key, variant))
        if entry is not None:
            self._entries.move_to_end((key, variant))
            variants = self._variants[key]
            variants.remove(variant)
            variants.append(variant)
        return entry

    def put(self, key: str, entry: _Entry) -> None:
        self._remove(key, entry.variant)
        self._entries[key, entry.variant] = entry
        variants = self._variants.setdefault(key, [])
        variants.append(entry.variant)
        self._size += entry.size
        while len(variants) > _MAX_VARIANTS:
            self._remove(key, variants[0])
        while self._size > self._max and self._entries:
            oldest_key, oldest_variant = next(iter(self._entries))
            self._remove(oldest_key, oldest_variant)

    def _remove(self, key: str, variant: str) -> None:
        entry = self._entries.pop((key, variant), None)
        if entry is None:
            return
        self._size -= entry.size
        variants = self._variants[key]
        variants.remove(variant)
        if not variants:
            del self._variants[key]

    def delete(self, key: str, variant: str | None = None) -> None:
        if variant is not None:
            self._remove(key, variant)
            return
        for name in list(self._variants.get(key, ())):
            self._remove(key, name)

    def clear(self) -> None:
        self._entries.clear()
        self._variants.clear()
        self._size = 0

    def stats(self) -> tuple[int, int]:
        return len(self._entries), self._size

    def close(self) -> None:
        self.clear()


_CREATE_TABLE: Final = """
CREATE TABLE entries (
    key TEXT NOT NULL,
    variant TEXT NOT NULL,
    vary TEXT NOT NULL,
    status INTEGER NOT NULL,
    http_version TEXT NOT NULL,
    headers TEXT NOT NULL,
    body BLOB NOT NULL,
    request_time REAL NOT NULL,
    response_time REAL NOT NULL,
    size INTEGER NOT NULL,
    used REAL NOT NULL,
    PRIMARY KEY (key, variant)
)
"""


class _SQLiteStore:
    """Stored responses in one SQLite file, shared safely between processes.

    A failure of the file after it has been opened (full disk, a lock held
    too long, a damaged file) is never an error for the request: reads then
    find nothing and writes are dropped.
    """

    def __init__(self, path: str, max_size: int) -> None:
        import sqlite3

        self._sqlite: Any = sqlite3
        self._errors: tuple[type[BaseException], ...] = (sqlite3.Error, OSError)
        # A row this version cannot read is treated like a missing one.
        self._read_errors: tuple[type[BaseException], ...] = (*self._errors, ValueError, TypeError)
        self._path = path
        self._max = max_size
        self._total = 0
        self._used = 0.0
        self._touch_interval = _TOUCH_INTERVAL
        self._pid = -1
        self._db: Any = None
        self._closed = False
        # Connections opened before a fork(). They must not be used or closed
        # in the child, so they are only kept from being collected.
        self._inherited: list[Any] = []
        self._connect()

    def _connect(self) -> Any:
        if self._closed:
            # Not opened again: a request that is still under way when its
            # client closes the cache must not leave the file open behind it.
            raise self._sqlite.ProgrammingError("the cache file is closed")
        pid = os.getpid()
        if self._db is not None:
            if pid == self._pid:
                return self._db
            self._inherited.append(self._db)
            self._db = None
        directory = os.path.dirname(self._path)
        if directory:
            os.makedirs(directory, exist_ok=True)
        if not os.path.exists(self._path):
            # The file holds response bodies: readable by its owner only.
            os.close(os.open(self._path, os.O_CREAT | os.O_RDWR, 0o600))
        db = self._sqlite.connect(
            self._path, timeout=5.0, isolation_level=None, check_same_thread=False
        )
        try:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA synchronous=NORMAL")
            if db.execute("PRAGMA user_version").fetchone()[0] != _SCHEMA:
                db.execute("DROP TABLE IF EXISTS entries")
                db.execute(_CREATE_TABLE)
                db.execute("CREATE INDEX entries_used ON entries (used)")
                db.execute(f"PRAGMA user_version={_SCHEMA}")
            self._total = db.execute("SELECT COALESCE(SUM(size), 0) FROM entries").fetchone()[0]
        except BaseException:
            db.close()
            raise
        self._db = db
        self._pid = pid
        return db

    def _tick(self) -> float:
        """The time of use to record: the clock, but never the same value twice,
        so that the order of use is known even where the clock is coarse."""
        now = time.time()
        if now <= self._used:
            now = self._used + 1e-6
        self._used = now
        return now

    def vary_sets(self, key: str) -> list[tuple[str, ...]]:
        try:
            rows = (
                self._connect()
                .execute("SELECT vary FROM entries WHERE key=? ORDER BY used DESC", (key,))
                .fetchall()
            )
        except self._errors:
            return []
        seen: list[tuple[str, ...]] = []
        for (vary,) in rows:
            names = tuple(json.loads(vary))
            if names not in seen:
                seen.append(names)
        return seen

    def get(self, key: str, variant: str) -> _Entry | None:
        try:
            db = self._connect()
            row = db.execute(
                "SELECT status, http_version, headers, body, vary, request_time, response_time, "
                "used FROM entries WHERE key=? AND variant=?",
                (key, variant),
            ).fetchone()
            if row is None:
                return None
            used = self._tick()
            if used - row[7] >= self._touch_interval:
                db.execute(
                    "UPDATE entries SET used=? WHERE key=? AND variant=?", (used, key, variant)
                )
            headers = [(name, value) for name, value in json.loads(row[2])]
            return _Entry(
                row[0],
                row[1],
                headers,
                bytes(row[3]),
                tuple(json.loads(row[4])),
                variant,
                row[5],
                row[6],
            )
        except self._read_errors:
            return None

    def put(self, key: str, entry: _Entry) -> None:
        size = entry.size
        try:
            db = self._connect()
            db.execute(
                "INSERT OR REPLACE INTO entries VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    key,
                    entry.variant,
                    json.dumps(entry.vary),
                    entry.status,
                    entry.http_version,
                    json.dumps(entry.headers),
                    entry.body,
                    entry.request_time,
                    entry.response_time,
                    size,
                    self._tick(),
                ),
            )
            db.execute(
                "DELETE FROM entries WHERE key=?1 AND variant IN ("
                "SELECT variant FROM entries WHERE key=?1 "
                "ORDER BY used DESC LIMIT -1 OFFSET ?2)",
                (key, _MAX_VARIANTS),
            )
            # A replaced row is counted twice here, so the running total can
            # only be too high. It is corrected before anything is evicted.
            self._total += size
            if self._total > self._max:
                self._evict(db)
        except self._errors:
            return

    def _evict(self, db: Any) -> None:
        self._total = db.execute("SELECT COALESCE(SUM(size), 0) FROM entries").fetchone()[0]
        if self._total <= self._max:
            return
        target = self._max * _EVICT_TO
        while self._total > target:
            rows = db.execute(
                "SELECT key, variant, size FROM entries ORDER BY used LIMIT 32"
            ).fetchall()
            if not rows:
                self._total = 0
                return
            for key, variant, size in rows:
                db.execute("DELETE FROM entries WHERE key=? AND variant=?", (key, variant))
                self._total -= size
                if self._total <= target:
                    break

    def delete(self, key: str, variant: str | None = None) -> None:
        try:
            db = self._connect()
            if variant is None:
                db.execute("DELETE FROM entries WHERE key=?", (key,))
            else:
                db.execute("DELETE FROM entries WHERE key=? AND variant=?", (key, variant))
        except self._errors:
            return

    def clear(self) -> None:
        try:
            self._connect().execute("DELETE FROM entries")
            self._total = 0
        except self._errors:
            return

    def stats(self) -> tuple[int, int]:
        try:
            row = (
                self._connect()
                .execute("SELECT COUNT(*), COALESCE(SUM(size), 0) FROM entries")
                .fetchone()
            )
        except self._errors:
            return 0, 0
        return int(row[0]), int(row[1])

    def close(self) -> None:
        self._closed = True
        db, self._db = self._db, None
        if db is None:
            return
        if self._pid != os.getpid():
            self._inherited.append(db)
            return
        try:
            db.close()
        except self._errors:
            return


# -- the cache ------------------------------------------------------------------


class Cache:
    """A store of responses that a client reuses instead of asking again.

    ::

        client = nextreq.Client(cache=True)                    # in memory
        client = nextreq.Client(cache="~/.cache/app/http.db")  # in a file
        client = nextreq.Client(cache=nextreq.Cache(default_ttl=300))

    Only ``GET`` and ``HEAD`` responses are stored, and only as the server
    allows: ``Cache-Control`` and ``Expires`` say how long a response may be
    reused, ``ETag`` and ``Last-Modified`` let it be checked with a
    conditional request once that time is over (a ``304`` costs no body), and
    ``Vary`` keeps one copy per variation. ``no-store`` is never stored. A
    request that changes something (``POST``, ``PUT``, ``PATCH``, ``DELETE``)
    removes what is stored for its URL.

    :attr:`Response.from_cache` tells where a response came from. Send
    ``Cache-Control: no-cache`` with a request to check with the server
    first, or ``no-store`` to leave the cache out of it.

    Requests for the same response that are made at the same moment share
    one fetch, and a response that carries ``stale-while-revalidate`` is
    returned at once while it is checked in the background (see ``coalesce``
    and ``stale_while_revalidate``).

    Args:
        path: a file to keep the responses in (SQLite), so they outlive the
            process and can be shared between processes. ``None`` keeps them
            in memory.
        max_size: bytes of stored responses to keep; the least recently used
            are dropped beyond it. Default 100 MiB.
        max_entry_size: the largest body that is stored. Default 10 MiB.
        default_ttl: seconds a response may be reused when it says nothing
            about its own lifetime. Default ``None``: it is then stored only
            if it can be checked with the server, and checked every time.
        heuristic: also reuse a response that has ``Last-Modified`` but no
            stated lifetime, for 10% of the time since it last changed (at
            most a day), as browsers do. Default ``False``: such a response
            is checked with the server every time.
        stale_if_error: seconds past its lifetime that a stored response may
            still be returned when the server cannot be reached or answers
            500, 502, 503 or 504, after the request's retries. A
            ``stale-if-error`` directive of the response or request takes
            precedence. Default: never.
        stale_while_revalidate: seconds past its lifetime that a stored
            response is returned at once, while the client checks it with the
            server in the background so that the next request finds a current
            one. A ``stale-while-revalidate`` directive of the response takes
            precedence. Default ``None``: only responses that carry the
            directive are treated this way. ``False`` switches it off: every
            response past its lifetime is checked before it is returned.
        coalesce: let requests for the same response that are made at the same
            moment share one fetch: the first goes to the server and the
            others wait for its answer. Default ``True``.

    One ``Cache`` can be given to several clients, sync or async, in any
    number of threads. Responses are kept apart by their ``Authorization``
    header, so clients with different credentials can share one.
    """

    def __init__(
        self,
        path: str | os.PathLike[str] | None = None,
        *,
        max_size: int = DEFAULT_MAX_SIZE,
        max_entry_size: int | None = None,
        default_ttl: float | None = None,
        heuristic: bool = False,
        stale_if_error: float | None = None,
        stale_while_revalidate: float | Literal[False] | None = None,
        coalesce: bool = True,
    ) -> None:
        if isinstance(max_size, bool) or not isinstance(max_size, int) or max_size <= 0:
            raise ValueError("max_size must be a positive number of bytes")
        if max_entry_size is None:
            max_entry_size = min(DEFAULT_MAX_ENTRY_SIZE, max_size)
        elif isinstance(max_entry_size, bool) or max_entry_size <= 0:
            raise ValueError("max_entry_size must be a positive number of bytes")
        if default_ttl is not None and not default_ttl >= 0:
            raise ValueError("default_ttl must be a number of seconds >= 0")
        if stale_if_error is not None and not stale_if_error >= 0:
            raise ValueError("stale_if_error must be a number of seconds >= 0")
        if stale_while_revalidate is True or (
            stale_while_revalidate is not None
            and stale_while_revalidate is not False
            and not stale_while_revalidate >= 0
        ):
            raise ValueError("stale_while_revalidate must be a number of seconds >= 0, or False")
        self.path: Final = None if path is None else os.path.expanduser(os.fspath(path))
        self.max_size: Final = max_size
        self.max_entry_size: Final = max_entry_size
        self.default_ttl: Final = default_ttl
        self.heuristic: Final = heuristic
        self.stale_if_error: Final = stale_if_error
        self.stale_while_revalidate: Final = stale_while_revalidate
        self.coalesce: Final = bool(coalesce)
        self.hits = 0
        """Responses served from the store without asking the server."""
        self.revalidations = 0
        """Stored responses the server confirmed with a ``304``."""
        self.misses = 0
        """Requests that needed a full response from the server."""
        self.shared = 0
        """Requests answered by the response an identical request, made a
        moment earlier, was already fetching. They are counted in ``hits`` too."""
        self._lock = threading.Lock()
        # Requests on their way, by what they ask for. Guarded by its own lock,
        # which is never held while the store (possibly a file) is used.
        self._flights: dict[_FlightName, _Flight] = {}
        self._flights_lock = threading.Lock()
        self._alone: OrderedDict[str, None] = OrderedDict()
        # Responses being checked in the background. Guarded by `_lock`.
        self._refreshing: set[_FlightName] = set()
        _caches.add(self)
        self._clock = time.time
        self._store: _MemoryStore | _SQLiteStore = (
            _MemoryStore(max_size) if self.path is None else _SQLiteStore(self.path, max_size)
        )

    # -- what the clients call ---------------------------------------------

    @staticmethod
    def _applies(request: Request) -> dict[str, str] | None:
        """The request's ``Cache-Control`` directives, or ``None`` when the cache
        has no part in this request."""
        if request.method not in _METHODS or request.content or request.stream is not None:
            return None
        for name, _ in request.headers._list:
            if name in _BYPASS_HEADERS:
                return None
        directives = _directives(request.headers.get("cache-control"))
        return None if "no-store" in directives else directives

    def _plan(self, request: Request, background: bool = False) -> _Plan | None:
        """Decide how to answer ``request``. ``None``: the cache stays out of it.

        ``background`` says that the client can check a response with the
        server after it has been returned (stale-while-revalidate).
        """
        directives = self._applies(request)
        if directives is None:
            return None
        method = request.method
        headers = request.headers
        started = time.perf_counter()
        now = self._clock()
        plan = _Plan(_key(method, request.url._url), now)
        plan.plain = not directives and "pragma" not in headers
        with self._lock:
            entry = None
            known = self._store.vary_sets(plan.key)
            for names in known:
                entry = self._store.get(plan.key, _variant(names, headers))
                if entry is not None:
                    break
            if entry is None:
                if known:
                    plan.vary = known[0]
            else:
                age = entry.age(now)
                if self._servable(entry, headers, directives, age):
                    self.hits += 1
                    plan.response = self._respond(entry, request, age, started)
                    return plan
                if background and plan.plain and self._while_revalidating(entry, age):
                    self.hits += 1
                    plan.response = self._respond(entry, request, age, started)
                    check = (plan.key, entry.variant, headers.get("cookie"))
                    if check not in self._refreshing:
                        # One check at a time, however many requests come in.
                        self._refreshing.add(check)
                        plan.refresh = check
                    return plan
        if "only-if-cached" in directives:
            plan.response = Response(504, request=request)
            return plan
        if entry is not None:
            plan.entry = entry
            for name, validator in (
                ("if-none-match", "etag"),
                ("if-modified-since", "last-modified"),
            ):
                value = entry.header(validator)
                if value:
                    headers[name] = value
                    plan.added.append(name)
        return plan

    def _finish(self, request: Request, response: Response, plan: _Plan | None) -> Response:
        """Take the server's answer into account; returns the response to hand out."""
        status = response.status_code
        if plan is None:
            if request.method not in _SAFE_METHODS and status < 400:
                self._invalidate(request, response)
            return response
        entry = plan.entry
        flight = plan.flight
        now = self._clock()
        with self._lock:
            if entry is not None and status == 304:
                entry = self._refresh(plan, entry, response, now)
                self.revalidations += 1
                if flight is not None:
                    flight.entry = entry
                return self._respond(entry, request, entry.age(now), None, response)
            self.misses += 1
            fresh = self._entry_for(request, response, plan.request_time, now)
            if fresh is not None:
                self._store.put(plan.key, fresh)
                if flight is not None:
                    flight.entry = fresh
            elif entry is not None and status not in STALE_ERROR_STATUSES:
                # Replaced by a response that may not be stored. A server error
                # replaces nothing: the stored response may have to stand in.
                self._store.delete(plan.key, entry.variant)
        if fresh is None:
            if flight is not None and status < 500:
                self._remember_alone(plan.key, True)
        elif plan.key in self._alone:
            self._remember_alone(plan.key, False)
        return response

    # -- requests that share one fetch --------------------------------------

    def _board(self, plan: _Plan, request: Request, lead: bool) -> _Flight | None:
        """Find the request that is already fetching what ``plan`` needs.

        Returns it, for the caller to wait for. Returns ``None`` when there is
        none: the caller then goes to the server itself, and with ``lead`` it
        becomes the request that later ones wait for (``plan.flight`` is set,
        and the caller must call :meth:`_land` however its exchange ends).
        """
        entry = plan.entry
        headers = request.headers
        variant = entry.variant if entry is not None else _variant(plan.vary, headers)
        name = (plan.key, variant, headers.get("cookie"))
        with self._flights_lock:
            flight = self._flights.get(name)
            if flight is not None:
                # A request with wishes of its own (`Cache-Control: max-age=0`,
                # say) does not settle for the answer to another request.
                return flight if plan.plain else None
            if lead and plan.key not in self._alone:
                plan.flight = self._flights[name] = _Flight(name)
        return None

    def _land(self, plan: _Plan) -> None:
        """The request that others wait for is over: let them go on."""
        flight = plan.flight
        if flight is None:
            return
        plan.flight = None
        with self._flights_lock:
            if self._flights.get(flight.name) is flight:
                del self._flights[flight.name]
            flight.done = True
            wakers, flight.wakers = flight.wakers, []
        for wake in wakers:
            wake()

    def _watch(self, flight: _Flight, wake: Callable[[], None]) -> bool:
        """Have ``wake`` called, from whatever thread, when the flight is over.

        ``False`` when it is over already: ``wake`` will not be called.
        """
        with self._flights_lock:
            if flight.done:
                return False
            flight.wakers.append(wake)
            return True

    def _wait(self, flight: _Flight, timeout: float | None) -> bool:
        """Block until the flight is over. ``False`` if ``timeout`` ran out first."""
        landed = threading.Event()
        if not self._watch(flight, landed.set):
            return True
        if timeout is not None:
            return landed.wait(timeout)
        while not landed.wait(1.0):  # in slices, so that Ctrl-C is noticed everywhere
            pass
        return True

    def _shared(self, flight: _Flight, request: Request, started: float) -> Response | None:
        """The answer for a request that waited for ``flight``, if it brought one."""
        entry = flight.entry
        if entry is None:
            return None  # it failed, or its response may not be stored
        if entry.variant != _variant(entry.vary, request.headers):
            # The response turned out to depend on a header (`Vary`) in which
            # this request differs from the one that fetched it.
            return None
        with self._lock:
            self.hits += 1
            self.shared += 1
        return self._respond(entry, request, entry.age(self._clock()), started)

    def _remember_alone(self, key: str, alone: bool) -> None:
        with self._flights_lock:
            if not alone:
                self._alone.pop(key, None)
                return
            self._alone[key] = None
            self._alone.move_to_end(key)
            while len(self._alone) > _MAX_ALONE:
                self._alone.popitem(last=False)

    def _refreshed(self, name: _FlightName) -> None:
        """The background check of a stored response is over, however it went."""
        with self._lock:
            self._refreshing.discard(name)

    def _after_fork(self) -> None:
        # The requests and checks under way belong to threads of the parent.
        self._flights = {}
        self._flights_lock = threading.Lock()
        self._refreshing = set()

    def _fallback(self, request: Request | None) -> Response | None:
        """A stored response to return in place of a failed request, if one may be.

        The clients ask once a request has failed for good (after its retries):
        the server could not be reached, or answered 500, 502, 503 or 504.
        """
        if request is None or self._applies(request) is None:
            return None
        started = time.perf_counter()
        now = self._clock()
        with self._lock:
            entry = self._find(_key(request.method, request.url._url), request.headers)
            if entry is None or not self._stale_allowed(entry, request, now):
                return None
            self.hits += 1
            return self._respond(entry, request, entry.age(now), started)

    # -- decisions ---------------------------------------------------------

    def _find(self, key: str, headers: Headers) -> _Entry | None:
        for names in self._store.vary_sets(key):
            entry = self._store.get(key, _variant(names, headers))
            if entry is not None:
                return entry
        return None

    def _lifetime(self, entry: _Entry) -> float:
        """Seconds the response may be reused without asking (RFC 9111, 4.2.1)."""
        directives = entry.directives
        if "max-age" in directives:
            return _seconds(directives["max-age"]) or 0.0
        date = _http_date(entry.header("date"))
        if date is None:
            date = entry.response_time
        expires = entry.header("expires")
        if expires is not None:
            moment = _http_date(expires)
            return max(0.0, moment - date) if moment is not None else 0.0
        if entry.status not in _HEURISTIC_STATUSES:
            return 0.0
        if self.default_ttl is not None:
            return self.default_ttl
        if self.heuristic:
            modified = _http_date(entry.header("last-modified"))
            if modified is not None and modified < date:
                return min((date - modified) * _HEURISTIC_FRACTION, _HEURISTIC_LIMIT)
        return 0.0

    def _servable(
        self, entry: _Entry, headers: Headers, directives: dict[str, str], age: float
    ) -> bool:
        """May the stored response answer this request without asking the server?"""
        stored = entry.directives
        if "no-cache" in stored or "no-cache" in directives:
            return False
        if not directives and "no-cache" in (headers.get("pragma") or "").lower():
            return False
        lifetime = self._lifetime(entry)
        limit = lifetime
        if "max-age" in directives:
            limit = min(limit, _seconds(directives["max-age"]) or 0.0)
        if "min-fresh" in directives:
            limit -= _seconds(directives["min-fresh"]) or 0.0
        if age < limit:
            return True
        if "max-stale" in directives and "must-revalidate" not in stored:
            allowance = directives["max-stale"]
            if not allowance:
                return True
            seconds = _seconds(allowance)
            return seconds is not None and age - lifetime <= seconds
        return False

    def _stale_allowed(self, entry: _Entry, request: Request, now: float) -> bool:
        """May the stored response stand in for a failed exchange?"""
        stored = entry.directives
        if "must-revalidate" in stored or "no-cache" in stored:
            return False
        asked = _directives(request.headers.get("cache-control"))
        window: float | None
        if "stale-if-error" in asked:
            window = _seconds(asked["stale-if-error"])
        elif "stale-if-error" in stored:
            window = _seconds(stored["stale-if-error"])
        else:
            window = self.stale_if_error
        if window is None:
            return False
        return entry.age(now) - self._lifetime(entry) <= window

    def _while_revalidating(self, entry: _Entry, age: float) -> bool:
        """May the stored response be returned now and checked afterwards?"""
        default = self.stale_while_revalidate
        if default is False:
            return False
        stored = entry.directives
        if "must-revalidate" in stored or "no-cache" in stored:
            return False
        window: float | None
        if "stale-while-revalidate" in stored:
            window = _seconds(stored["stale-while-revalidate"])
        else:
            window = default
        if not window:
            return False
        return age - self._lifetime(entry) <= window

    def _entry_for(
        self, request: Request, response: Response, request_time: float, now: float
    ) -> _Entry | None:
        """The entry to store for this response, or ``None`` if it may not be stored."""
        status = response.status_code
        headers = response.headers
        directives = _directives(headers.get("cache-control"))
        if "no-store" in directives:
            return None
        if status not in _HEURISTIC_STATUSES and not (
            status in _EXPLICIT_STATUSES and ("max-age" in directives or "expires" in headers)
        ):
            return None
        body = response._content
        if body is None or len(body) > self.max_entry_size:
            return None  # a streamed body (not read here) or one too large to keep
        names = _vary_names(headers)
        if names is None:
            return None
        entry = _Entry(
            status,
            response.http_version,
            [item for item in headers._list if item[0] not in _NOT_STORED],
            body,
            names,
            _variant(names, request.headers),
            request_time,
            now,
        )
        if "etag" in headers or "last-modified" in headers:
            return entry
        # Without a validator it is only worth keeping while it may be reused.
        if "no-cache" not in directives and self._lifetime(entry) > 0:
            return entry
        return None

    def _refresh(self, plan: _Plan, entry: _Entry, response: Response, now: float) -> _Entry:
        """Update a stored response from the ``304`` that confirmed it."""
        items = [item for item in response.headers._list if item[0] not in _NOT_UPDATED]
        replaced = {name for name, _ in items}
        headers = [item for item in entry.headers if item[0] not in replaced]
        headers.extend(items)
        fresh = _Entry(
            entry.status,
            entry.http_version,
            headers,
            entry.body,
            entry.vary,
            entry.variant,
            plan.request_time,
            now,
        )
        self._store.put(plan.key, fresh)
        return fresh

    def _respond(
        self,
        entry: _Entry,
        request: Request,
        age: float,
        started: float | None,
        network: Response | None = None,
    ) -> Response:
        """Build the response to hand out for a stored one."""
        headers = [item for item in entry.headers if item[0] != "age"]
        headers.append(("age", str(int(age))))
        response = Response(
            entry.status, content=entry.body, request=request, http_version=entry.http_version
        )
        response.headers = Headers._from_raw(headers)
        response.from_cache = True
        if network is not None:
            response.from_cassette = network.from_cassette
        if network is not None:
            response._timings = network._timings
        elif started is not None:
            response._timings = (time.perf_counter() - started, None, None, None, None)
        return response

    def _invalidate(self, request: Request, response: Response) -> None:
        """Forget what is stored for the URL a request changed (RFC 9111, 4.4)."""
        url = request.url
        targets = [url._url]
        for name in ("location", "content-location"):
            value = response.headers.get(name)
            if not value:
                continue
            try:
                other = url.join(value)
            except ValueError:
                continue
            if other.origin == url.origin:
                targets.append(other._url)
        with self._lock:
            for target in targets:
                for method in _METHODS:
                    self._store.delete(_key(method, target))

    # -- public API --------------------------------------------------------

    def delete(self, url: str | URL) -> None:
        """Forget every response stored for ``url``."""
        target = url if isinstance(url, str) else str(url)
        with self._lock:
            for method in _METHODS:
                self._store.delete(_key(method, target))

    def clear(self) -> None:
        """Forget every stored response."""
        with self._lock:
            self._store.clear()

    @property
    def size(self) -> int:
        """Bytes of responses currently stored."""
        with self._lock:
            return self._store.stats()[1]

    def __len__(self) -> int:
        with self._lock:
            return self._store.stats()[0]

    def close(self) -> None:
        """Release the cache file; after that it stores and finds nothing.

        An in-memory cache forgets its responses.
        """
        with self._lock:
            self._store.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def __repr__(self) -> str:
        where = "memory" if self.path is None else repr(self.path)
        return f"<Cache {where} hits={self.hits} misses={self.misses}>"


_caches: weakref.WeakSet[Cache] = weakref.WeakSet()


def _forget_in_child() -> None:
    for cache in list(_caches):
        cache._after_fork()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_forget_in_child)

CacheTypes = Union[bool, str, "os.PathLike[str]", Cache, None]


def coerce_cache(value: CacheTypes) -> tuple[Cache | None, bool]:
    """Returns the cache and whether the client that asked owns (closes) it."""
    if value is None or value is False:
        return None, False
    if value is True:
        return Cache(), True
    if isinstance(value, Cache):
        return value, False
    if isinstance(value, (str, os.PathLike)):
        return Cache(value), True
    raise TypeError("cache must be True, a file path or a Cache")
