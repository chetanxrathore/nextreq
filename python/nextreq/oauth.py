"""OAuth 2.0 for programs that call an API in their own name:
``OAuth2ClientCredentials``."""

from __future__ import annotations

import asyncio
import base64
import math
import threading
import time
import weakref
from collections.abc import AsyncGenerator, Callable, Generator, Iterable, Mapping
from typing import Any, Final, Literal
from urllib.parse import quote_plus

from .client import Auth, _total_timeout
from .exceptions import OAuth2Error
from .models import URL, Request, Response, URLTypes

__all__ = ["OAuth2ClientCredentials"]

_FOREVER: Final = math.inf


class OAuth2ClientCredentials(Auth):
    """Get an access token with the client's own credentials, and keep it current.

    ::

        auth = nextreq.OAuth2ClientCredentials(
            "https://login.example.com/oauth/token",
            client_id="my-service",
            client_secret=os.environ["CLIENT_SECRET"],
            scope="orders:read",
        )
        client = nextreq.Client(base_url="https://api.example.com", auth=auth)
        client.get("/orders")          # fetches a token first, then sends it

    This is the "client credentials" grant of OAuth 2.0 (RFC 6749, section
    4.4), the one for a service that acts for itself and not for a user.

    * The token is fetched when the first request needs it and is sent as
      ``Authorization: Bearer <token>`` from then on.
    * It is fetched again shortly before it expires (``leeway`` seconds
      before the ``expires_in`` the server stated), and when the API answers
      ``401``: the request is then sent once more with the new token.
    * Requests that need a token at the same moment fetch one between them.
      The others wait for it, in threads and in tasks alike.
    * A token endpoint that refuses raises :class:`OAuth2Error`.

    One object can be given to several clients, sync or async, which then
    share the token.

    Args:
        token_url: the token endpoint of the authorization server.
        client_id: the identifier the server gave this program.
        client_secret: its secret.
        scope: the access to ask for: one string, or several to be joined
            with spaces. Default: whatever the server grants by default.
        extra: further form fields for the token request, for servers that
            need them, such as ``{"audience": "https://api.example.com"}``.
        client_auth: how the credentials reach the token endpoint.
            ``"basic"`` (the default, and what the standard prefers) sends
            them in an ``Authorization: Basic`` header; ``"body"`` sends them
            as the form fields ``client_id`` and ``client_secret``.
        leeway: seconds before its stated expiry at which a token is no
            longer used. Default 30.
    """

    def __init__(
        self,
        token_url: URLTypes,
        client_id: str,
        client_secret: str,
        *,
        scope: str | Iterable[str] | None = None,
        extra: Mapping[str, str] | None = None,
        client_auth: Literal["basic", "body"] = "basic",
        leeway: float = 30.0,
    ) -> None:
        if not client_id:
            raise ValueError("client_id must not be empty")
        if client_auth not in ("basic", "body"):
            raise ValueError('client_auth must be "basic" or "body"')
        if isinstance(leeway, bool) or not (math.isfinite(leeway) and leeway >= 0):
            raise ValueError("leeway must be a number of seconds >= 0")
        self.token_url: Final = token_url if isinstance(token_url, URL) else URL(token_url)
        if self.token_url.scheme not in ("http", "https"):
            raise ValueError("token_url must be an http:// or https:// URL")
        self.client_id: Final = client_id
        self.leeway: Final = float(leeway)
        self.fetches = 0
        """How many tokens this object has fetched."""
        form = {"grant_type": "client_credentials"}
        if scope is not None:
            form["scope"] = scope if isinstance(scope, str) else " ".join(scope)
        if extra:
            form.update(extra)
        headers = {"accept": "application/json"}
        if client_auth == "basic":
            # The standard has both parts form-encoded before they are joined.
            pair = f"{quote_plus(client_id)}:{quote_plus(client_secret)}"
            headers["authorization"] = "Basic " + base64.b64encode(pair.encode()).decode("ascii")
        else:
            form["client_id"] = client_id
            form["client_secret"] = client_secret
        self._form = form
        self._headers = headers
        self._token: str | None = None
        self._expires_at = 0.0
        self._clock: Callable[[], float] = time.monotonic
        # One lock for threads, and one per event loop for tasks: whoever
        # holds it is fetching a token, and the others wait for that token.
        self._lock = threading.Lock()
        self._task_locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = (
            weakref.WeakKeyDictionary()
        )

    # -- looking at it ----------------------------------------------------

    @property
    def token(self) -> str | None:
        """The access token in use, or ``None`` when there is none that is current."""
        token = self._token
        if token is not None and self._clock() < self._expires_at:
            return token
        return None

    def invalidate(self) -> None:
        """Forget the token, so that the next request fetches a new one."""
        self._token = None

    def __repr__(self) -> str:
        state = "no token" if self.token is None else "token held"
        return f"<OAuth2ClientCredentials {self.client_id!r} at {self.token_url} ({state})>"

    # -- the token request ------------------------------------------------

    def _token_request(self, request: Request) -> Request:
        """The request for a token, sent through the client that ``request`` uses.

        It is marked as prepared, so the client adds none of its default
        headers, parameters or credentials to it: they are meant for the API,
        and the token endpoint is often another host.
        """
        headers = dict(self._headers)
        agent = request.headers.get("user-agent")
        if agent:
            headers["user-agent"] = agent
        asked = Request("POST", self.token_url, data=self._form, headers=headers)
        asked.timeout = request.timeout
        asked._prepared = True
        return asked

    def _accept(self, asked: Request, response: Response) -> str:
        """Take the token out of the endpoint's answer, or raise :class:`OAuth2Error`."""
        document: Any = None
        try:
            document = response.json()
        except ValueError:
            document = None
        if not isinstance(document, dict):
            document = {}
        token = document.get("access_token")
        status = response.status_code
        if status != 200 or not isinstance(token, str) or not token:
            error = document.get("error")
            description = document.get("error_description")
            reason = f"answered {status}"
            if isinstance(error, str) and error:
                reason += f" ({error}" + (f": {description}" if description else "") + ")"
            elif status == 200:
                reason = "sent no access_token"
            raise OAuth2Error(
                f"no access token: the token endpoint {self.token_url} {reason}",
                request=asked,
                response=response,
                error=error if isinstance(error, str) else None,
                description=description if isinstance(description, str) else None,
            )
        kind = document.get("token_type", "Bearer")
        if not isinstance(kind, str) or kind.lower() != "bearer":
            raise OAuth2Error(
                f"the token endpoint {self.token_url} sent a token of type {kind!r}; "
                "only bearer tokens can be used",
                request=asked,
                response=response,
            )
        lifetime = document.get("expires_in")
        try:
            seconds = float(lifetime) if lifetime is not None else None
        except (TypeError, ValueError):
            seconds = None
        if seconds is None or not math.isfinite(seconds) or seconds <= 0:
            usable = _FOREVER  # no stated expiry: used until the API answers 401
        elif seconds > 2 * self.leeway:
            usable = seconds - self.leeway
        else:
            usable = seconds / 2  # a short-lived token: the leeway would leave nothing
        self._expires_at = self._clock() + usable
        self._token = token
        self.fetches += 1
        return token

    @staticmethod
    def _can_resend(request: Request) -> bool:
        return request.stream is None or request.stream.replayable

    # -- for Client: threads wait on a lock --------------------------------

    def _acquire(self, request: Request) -> None:
        deadline = request._deadline
        if deadline is None:
            self._lock.acquire()
        elif not self._lock.acquire(timeout=max(deadline - time.perf_counter(), 0.0)):
            raise _total_timeout(request)  # waiting for the token counts against the total

    def sync_auth_flow(self, request: Request) -> Generator[Request, Response, None]:
        token = self.token
        fetched = False
        if token is None:
            self._acquire(request)
            try:
                token = self.token  # another thread may have fetched it meanwhile
                if token is None:
                    asked = self._token_request(request)
                    answer = yield asked
                    answer.read()
                    token = self._accept(asked, answer)
                    fetched = True
            finally:
                self._lock.release()
        assert token is not None
        request.headers["authorization"] = "Bearer " + token
        response = yield request
        if response.status_code != 401 or fetched or not self._can_resend(request):
            return
        # The API no longer takes the token (revoked, or expired early): one new try.
        self._acquire(request)
        try:
            if self._token == token:
                self._token = None  # nobody has replaced it yet
            token = self.token
            if token is None:
                asked = self._token_request(request)
                answer = yield asked
                answer.read()
                token = self._accept(asked, answer)
        finally:
            self._lock.release()
        assert token is not None
        request.headers["authorization"] = "Bearer " + token
        yield request

    # -- for AsyncClient: tasks wait on a lock of their event loop ----------

    def _task_lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        lock = self._task_locks.get(loop)
        if lock is None:
            lock = self._task_locks[loop] = asyncio.Lock()
        return lock

    async def _acquire_task_lock(self, request: Request) -> asyncio.Lock:
        lock = self._task_lock()
        deadline = request._deadline
        if deadline is None:
            await lock.acquire()
            return lock
        try:
            await asyncio.wait_for(lock.acquire(), max(deadline - time.perf_counter(), 0.0))
        except asyncio.TimeoutError:
            raise _total_timeout(request) from None
        return lock

    async def async_auth_flow(self, request: Request) -> AsyncGenerator[Request, Response]:
        token = self.token
        fetched = False
        if token is None:
            lock = await self._acquire_task_lock(request)
            try:
                token = self.token  # another task may have fetched it meanwhile
                if token is None:
                    asked = self._token_request(request)
                    answer = yield asked
                    await answer.aread()
                    token = self._accept(asked, answer)
                    fetched = True
            finally:
                lock.release()
        assert token is not None
        request.headers["authorization"] = "Bearer " + token
        response = yield request
        if response.status_code != 401 or fetched or not self._can_resend(request):
            return
        lock = await self._acquire_task_lock(request)
        try:
            if self._token == token:
                self._token = None
            token = self.token
            if token is None:
                asked = self._token_request(request)
                answer = yield asked
                await answer.aread()
                token = self._accept(asked, answer)
        finally:
            lock.release()
        assert token is not None
        request.headers["authorization"] = "Bearer " + token
        yield request
