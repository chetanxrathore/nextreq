"""OAuth 2.0 client credentials (``OAuth2ClientCredentials``) and the auth
flows that can wait (``Auth.sync_auth_flow`` / ``async_auth_flow``)."""

from __future__ import annotations

import asyncio
import base64
import threading
import time
from collections.abc import AsyncGenerator, Generator, Iterator
from typing import Any
from urllib.parse import parse_qsl

import pytest

import nextreq
from nextreq import (
    Auth,
    MockTransport,
    OAuth2ClientCredentials,
    OAuth2Error,
    Request,
    Response,
    RetryPolicy,
    Timeout,
    TotalTimeout,
)

from .conftest import LiveServer

LOGIN = "https://login.example.com/oauth/token"
API = "https://api.example.com"


class Clock:
    def __init__(self) -> None:
        self.now = 5000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class Service:
    """A fake authorization server and a fake API behind one handler."""

    def __init__(self) -> None:
        self.token_requests: list[Request] = []
        self.api_calls: list[str | None] = []
        self.valid: set[str] = set()
        self.expires_in: Any = 3600
        self.token_type = "Bearer"
        self.refusal: Response | None = None
        self.fail_first: BaseException | None = None
        self.gate: threading.Event | None = None
        self._lock = threading.Lock()

    def __call__(self, request: Request) -> Response:
        if request.url.host == "login.example.com":
            with self._lock:
                self.token_requests.append(request)
                number = len(self.token_requests)
            if self.gate is not None:
                assert self.gate.wait(10), "the test never opened the gate"
            if self.fail_first is not None and number == 1:
                raise self.fail_first
            if self.refusal is not None:
                return self.refusal
            token = f"token-{number}"
            self.valid.add(token)
            body: dict[str, Any] = {"access_token": token, "token_type": self.token_type}
            if self.expires_in is not None:
                body["expires_in"] = self.expires_in
            return Response(200, json=body)
        sent = request.headers.get("authorization")
        with self._lock:
            self.api_calls.append(sent)
        if sent is None or sent.removeprefix("Bearer ") not in self.valid:
            return Response(401, json={"error": "invalid_token"})
        return Response(200, json={"path": request.url.path})

    def form(self, index: int = 0) -> dict[str, str]:
        return dict(parse_qsl(self.token_requests[index].content.decode()))


@pytest.fixture
def service() -> Service:
    return Service()


@pytest.fixture
def clock() -> Clock:
    return Clock()


def credentials(clock: Clock | None = None, **options: Any) -> OAuth2ClientCredentials:
    auth = OAuth2ClientCredentials(LOGIN, "my-service", "s3cret", **options)
    if clock is not None:
        auth._clock = clock
    return auth


def client_for(service: Any, auth: Any, **options: Any) -> nextreq.Client:
    return nextreq.Client(base_url=API, transport=MockTransport(service), auth=auth, **options)


# -- the token request ---------------------------------------------------------


def test_the_first_request_fetches_a_token_and_later_ones_reuse_it(service: Service) -> None:
    auth = credentials()
    assert auth.token is None
    with client_for(service, auth) as client:
        assert client.get("/orders").json() == {"path": "/orders"}
        assert client.post("/orders", json={}).status_code == 200
        assert client.get("/items").status_code == 200
    assert len(service.token_requests) == 1
    assert service.api_calls == ["Bearer token-1"] * 3
    assert (auth.token, auth.fetches) == ("token-1", 1)


def test_the_shape_of_the_token_request(service: Service) -> None:
    auth = credentials(scope="orders:read")
    with client_for(
        service, auth, headers={"X-API-Key": "for-the-api-only"}, params={"tenant": "7"}
    ) as client:
        client.get("/orders")
    asked = service.token_requests[0]
    assert asked.method == "POST" and str(asked.url) == LOGIN  # no default params added
    assert asked.headers["content-type"] == "application/x-www-form-urlencoded"
    assert asked.headers["accept"] == "application/json"
    assert asked.headers["user-agent"].startswith("nextreq/")
    # The client's own defaults are for the API: they do not go to the login host.
    assert "x-api-key" not in asked.headers
    assert service.form() == {"grant_type": "client_credentials", "scope": "orders:read"}
    expected = base64.b64encode(b"my-service:s3cret").decode()
    assert asked.headers["authorization"] == f"Basic {expected}"


def test_credentials_in_the_body(service: Service) -> None:
    auth = credentials(client_auth="body", scope=["a", "b"], extra={"audience": API})
    with client_for(service, auth) as client:
        client.get("/orders")
    assert "authorization" not in service.token_requests[0].headers
    assert service.form() == {
        "grant_type": "client_credentials",
        "scope": "a b",
        "audience": API,
        "client_id": "my-service",
        "client_secret": "s3cret",
    }


def test_credentials_with_special_characters_are_form_encoded(service: Service) -> None:
    auth = OAuth2ClientCredentials(LOGIN, "my id", "p@ss:word+1")
    with client_for(service, auth) as client:
        client.get("/orders")
    sent = base64.b64decode(service.token_requests[0].headers["authorization"][6:]).decode()
    assert sent == "my+id:p%40ss%3Aword%2B1"


@pytest.mark.parametrize(
    "arguments",
    [
        {"client_id": ""},
        {"client_auth": "header"},
        {"leeway": -1},
        {"leeway": float("nan")},
        {"token_url": "wss://login.example.com/token"},
    ],
)
def test_arguments_are_checked(arguments: dict[str, Any]) -> None:
    settings: dict[str, Any] = {"token_url": LOGIN, "client_id": "id", "client_secret": "x"}
    settings.update(arguments)
    with pytest.raises(ValueError):
        OAuth2ClientCredentials(**settings)


def test_the_secret_is_not_in_the_repr(service: Service) -> None:
    auth = credentials()
    assert "s3cret" not in repr(auth) and "no token" in repr(auth)
    with client_for(service, auth) as client:
        client.get("/orders")
    assert "token-1" not in repr(auth) and "token held" in repr(auth)


# -- keeping the token current ---------------------------------------------------


def test_a_token_is_replaced_shortly_before_it_expires(service: Service, clock: Clock) -> None:
    auth = credentials(clock)  # an hour of life, 30 seconds of leeway
    with client_for(service, auth) as client:
        client.get("/a")
        clock.advance(3569)
        client.get("/b")
        assert len(service.token_requests) == 1
        clock.advance(2)  # 3571 s: inside the leeway
        assert auth.token is None
        client.get("/c")
    assert service.api_calls == ["Bearer token-1", "Bearer token-1", "Bearer token-2"]
    assert auth.fetches == 2


def test_a_short_lived_token_is_used_for_half_its_life(service: Service, clock: Clock) -> None:
    service.expires_in = 20  # less than the leeway of 30
    auth = credentials(clock)
    with client_for(service, auth) as client:
        client.get("/a")
        clock.advance(9)
        client.get("/b")
        clock.advance(2)
        client.get("/c")
    assert service.api_calls == ["Bearer token-1", "Bearer token-1", "Bearer token-2"]


@pytest.mark.parametrize("stated", [None, 0, -5, "soon"])
def test_a_token_without_a_usable_expiry_is_kept_until_it_is_refused(
    stated: Any, service: Service, clock: Clock
) -> None:
    service.expires_in = stated
    auth = credentials(clock)
    with client_for(service, auth) as client:
        client.get("/a")
        clock.advance(10_000_000)
        client.get("/b")
    assert len(service.token_requests) == 1


def test_expires_in_as_a_string_is_understood(service: Service, clock: Clock) -> None:
    service.expires_in = "100"
    auth = credentials(clock)
    with client_for(service, auth) as client:
        client.get("/a")
        clock.advance(71)
        client.get("/b")
    assert len(service.token_requests) == 2


def test_a_refused_token_is_replaced_and_the_request_sent_again(service: Service) -> None:
    auth = credentials()
    with client_for(service, auth) as client:
        client.get("/a")
        service.valid.clear()  # the server revoked it
        response = client.post("/b", json={"n": 1})
        assert response.status_code == 200 and response.json() == {"path": "/b"}
    assert service.api_calls == ["Bearer token-1", "Bearer token-1", "Bearer token-2"]
    assert auth.fetches == 2


def test_a_new_token_that_is_refused_too_is_not_replaced_again(service: Service) -> None:
    auth = credentials()
    with client_for(service, auth) as client:
        client.get("/a")

        def nothing_is_valid(request: Request) -> Response:
            answer = Service.__call__(service, request)
            service.valid.clear()
            return answer

        client._transport = MockTransport(nothing_is_valid)
        service.valid.clear()
        assert client.get("/b").status_code == 401
    # The old token, one new token, and then the 401 is the answer.
    assert service.api_calls == ["Bearer token-1", "Bearer token-1", "Bearer token-2"]
    assert len(service.token_requests) == 2


def test_a_token_that_was_just_fetched_is_not_fetched_again_on_401() -> None:
    calls: list[str] = []

    def handler(request: Request) -> Response:
        calls.append(request.url.host)
        if request.url.host == "login.example.com":
            return Response(200, json={"access_token": "t", "expires_in": 60})
        return Response(401)  # this API takes no token at all

    with client_for(handler, credentials()) as client:
        assert client.get("/a").status_code == 401
    assert calls == ["login.example.com", "api.example.com"]


def test_a_body_that_cannot_be_sent_twice_is_not_sent_again() -> None:
    def pieces() -> Iterator[bytes]:
        yield b"once"

    # Driven by hand: `MockTransport` reads a streamed body into memory, after
    # which it could be sent again, so the case only exists on a real connection.
    auth = credentials()
    auth._token, auth._expires_at = "stale", float("inf")
    request = Request("POST", f"{API}/upload", content=pieces())
    assert request.stream is not None and not request.stream.replayable
    flow = auth.sync_auth_flow(request)
    assert next(flow) is request
    assert request.headers["authorization"] == "Bearer stale"
    with pytest.raises(StopIteration):
        flow.send(Response(401))  # no new token, no second send: the 401 is the answer
    assert auth.fetches == 0

    # The same request with a body in memory does get a second try.
    again = Request("POST", f"{API}/upload", content=b"once")
    flow = auth.sync_auth_flow(again)
    next(flow)
    asked = flow.send(Response(401))
    assert str(asked.url) == LOGIN
    flow.close()
    assert not auth._lock.locked()


def test_invalidate_forces_a_new_token(service: Service) -> None:
    auth = credentials()
    with client_for(service, auth) as client:
        client.get("/a")
        auth.invalidate()
        assert auth.token is None
        client.get("/b")
    assert service.api_calls == ["Bearer token-1", "Bearer token-2"]


# -- a token endpoint that refuses -----------------------------------------------


def test_a_refusal_raises_with_what_the_server_said(service: Service) -> None:
    service.refusal = Response(
        401, json={"error": "invalid_client", "error_description": "unknown client"}
    )
    with client_for(service, credentials()) as client, pytest.raises(OAuth2Error) as info:
        client.get("/orders")
    error = info.value
    assert (error.error, error.description) == ("invalid_client", "unknown client")
    assert error.response is not None and error.response.status_code == 401
    assert error.request is not None and str(error.request.url) == LOGIN
    assert str(error) == (
        f"no access token: the token endpoint {LOGIN} answered 401 (invalid_client: unknown client)"
    )
    assert service.api_calls == []  # the request itself was never sent
    assert isinstance(error, nextreq.NextReqError)
    assert not isinstance(error, nextreq.TransportError)


@pytest.mark.parametrize(
    ("answer", "message"),
    [
        (Response(200, json={"token_type": "Bearer"}), "sent no access_token"),
        (Response(200, json={"access_token": ""}), "sent no access_token"),
        (Response(200, json=["not", "an", "object"]), "sent no access_token"),
        (Response(200, text="<html>login</html>"), "sent no access_token"),
        (Response(503, text="down"), "answered 503"),
        (Response(302, headers={"location": "/elsewhere"}), "answered 302"),
        (Response(400, json={"error": "invalid_scope"}), "answered 400 (invalid_scope)"),
        (Response(200, json={"access_token": "t", "token_type": "mac"}), "token of type 'mac'"),
    ],
)
def test_answers_that_are_not_a_token(answer: Response, message: str, service: Service) -> None:
    service.refusal = answer
    auth = credentials()
    with client_for(service, auth) as client, pytest.raises(OAuth2Error, match="token"):
        client.get("/orders")
    assert auth.token is None and auth.fetches == 0
    with client_for(service, auth) as client, pytest.raises(OAuth2Error) as info:
        client.get("/orders")
    assert message in str(info.value)


def test_a_refusal_is_not_remembered(service: Service) -> None:
    service.refusal = Response(500)
    auth = credentials()
    with client_for(service, auth) as client:
        with pytest.raises(OAuth2Error):
            client.get("/a")
        service.refusal = None
        assert client.get("/a").status_code == 200


def test_a_token_endpoint_that_cannot_be_reached(service: Service) -> None:
    service.fail_first = nextreq.ConnectError("refused")
    auth = credentials()
    with client_for(service, auth) as client:
        with pytest.raises(nextreq.ConnectError):
            client.get("/a")
        assert not auth._lock.locked()  # the next request is not stuck behind the failed one
        assert client.get("/a").status_code == 200


def test_retries_cover_the_token_request(service: Service) -> None:
    service.fail_first = nextreq.ConnectError("refused")
    policy = RetryPolicy(max_attempts=2, backoff_factor=0, jitter=False)
    with client_for(service, credentials(), retries=policy) as client:
        response = client.get("/a")
    assert response.status_code == 200 and response.retry_count == 1
    assert len(service.token_requests) == 2


# -- many requests, one token ----------------------------------------------------


def test_threads_that_need_a_token_at_once_fetch_one(service: Service) -> None:
    service.gate = threading.Event()
    auth = credentials()
    results: list[int] = []
    with client_for(service, auth) as client:

        def work() -> None:
            results.append(client.get("/orders").status_code)

        threads = [threading.Thread(target=work) for _ in range(16)]
        for thread in threads:
            thread.start()
        time.sleep(0.2)  # all of them are waiting for the one token by now
        service.gate.set()
        for thread in threads:
            thread.join(10)
    assert results == [200] * 16
    assert len(service.token_requests) == 1 and auth.fetches == 1


def test_threads_whose_token_is_refused_fetch_one_new_token(service: Service) -> None:
    auth = credentials()
    results: list[int] = []
    with client_for(service, auth) as client:
        client.get("/warm-up")
        service.valid.clear()
        service.gate = threading.Event()

        def work() -> None:
            results.append(client.get("/orders").status_code)

        threads = [threading.Thread(target=work) for _ in range(8)]
        for thread in threads:
            thread.start()
        time.sleep(0.2)
        service.gate.set()
        for thread in threads:
            thread.join(10)
    assert results == [200] * 8
    assert len(service.token_requests) == 2  # the first one, and one replacement for all


def test_waiting_for_the_token_counts_against_the_total_timeout(service: Service) -> None:
    service.gate = threading.Event()
    auth = credentials()
    with client_for(service, auth) as client:
        first = threading.Thread(target=lambda: client.get("/a"))
        first.start()
        while not service.token_requests:
            time.sleep(0.005)
        started = time.perf_counter()
        with pytest.raises(TotalTimeout):
            client.get("/b", timeout=Timeout(total=0.3))
        assert 0.25 <= time.perf_counter() - started < 2
        service.gate.set()
        first.join(10)
        assert client.get("/c").status_code == 200
    assert len(service.token_requests) == 1


def test_one_object_serves_several_clients(service: Service) -> None:
    auth = credentials()
    with client_for(service, auth) as one, client_for(service, auth) as two:
        one.get("/a")
        two.get("/b")
    assert len(service.token_requests) == 1


def test_auth_for_one_request(service: Service) -> None:
    auth = credentials()
    with nextreq.Client(base_url=API, transport=MockTransport(service)) as client:
        assert client.get("/a").status_code == 401
        assert client.get("/a", auth=auth).status_code == 200
    assert service.api_calls == [None, "Bearer token-1"]


def test_a_streamed_response_stays_a_stream(service: Service) -> None:
    with client_for(service, credentials()) as client:
        with client.stream("GET", "/orders") as response:
            assert response.status_code == 200
            assert b"".join(response.iter_bytes()) == b'{"path":"/orders"}'
    assert len(service.token_requests) == 1


def test_hooks_see_the_token_request(service: Service) -> None:
    seen: list[str] = []
    with client_for(
        service, credentials(), on_request=lambda request: seen.append(request.url.host)
    ) as client:
        client.get("/a")
    assert seen == ["login.example.com", "api.example.com"]


# -- async -----------------------------------------------------------------------


class AsyncService:
    def __init__(self) -> None:
        self.token_requests = 0
        self.api_calls: list[str | None] = []
        self.valid: set[str] = set()
        self.refusal: Response | None = None
        self.gate: asyncio.Event | None = None

    async def __call__(self, request: Request) -> Response:
        if request.url.host == "login.example.com":
            self.token_requests += 1
            number = self.token_requests
            if self.gate is not None:
                await self.gate.wait()
            if self.refusal is not None:
                return self.refusal
            self.valid.add(f"token-{number}")
            return Response(200, json={"access_token": f"token-{number}", "expires_in": 3600})
        sent = request.headers.get("authorization")
        self.api_calls.append(sent)
        if sent is None or sent.removeprefix("Bearer ") not in self.valid:
            return Response(401)
        return Response(200, json={"path": request.url.path})


def async_client_for(service: Any, auth: Any, **options: Any) -> nextreq.AsyncClient:
    return nextreq.AsyncClient(base_url=API, transport=MockTransport(service), auth=auth, **options)


async def test_async_token_is_fetched_once_and_reused() -> None:
    service = AsyncService()
    auth = credentials()
    async with async_client_for(service, auth) as client:
        assert (await client.get("/a")).json() == {"path": "/a"}
        assert (await client.get("/b")).status_code == 200
    assert service.token_requests == 1
    assert service.api_calls == ["Bearer token-1", "Bearer token-1"]


async def test_async_tasks_that_need_a_token_at_once_fetch_one() -> None:
    service = AsyncService()
    service.gate = asyncio.Event()
    auth = credentials()
    async with async_client_for(service, auth) as client:
        tasks = [asyncio.ensure_future(client.get(f"/orders/{n}")) for n in range(50)]
        await asyncio.sleep(0.05)
        assert service.token_requests == 1  # 49 tasks are waiting, not asking
        service.gate.set()
        responses = await asyncio.gather(*tasks)
    assert [r.status_code for r in responses] == [200] * 50
    assert service.token_requests == 1 and auth.fetches == 1


async def test_async_gather_fetches_one_token() -> None:
    service = AsyncService()
    async with async_client_for(service, credentials()) as client:
        responses = await client.gather([f"/orders/{n}" for n in range(30)], max_concurrency=30)
    assert [r.status_code for r in responses] == [200] * 30
    assert service.token_requests == 1


async def test_async_refused_token_is_replaced_once_for_all() -> None:
    service = AsyncService()
    auth = credentials()
    async with async_client_for(service, auth) as client:
        await client.get("/warm-up")
        service.valid.clear()
        responses = await asyncio.gather(*(client.get(f"/orders/{n}") for n in range(10)))
    assert [r.status_code for r in responses] == [200] * 10
    assert service.token_requests == 2


async def test_async_refusal_raises() -> None:
    service = AsyncService()
    service.refusal = Response(400, json={"error": "invalid_scope"})
    auth = credentials()
    async with async_client_for(service, auth) as client:
        with pytest.raises(OAuth2Error) as info:
            await client.get("/a")
        assert info.value.error == "invalid_scope"
        # The lock is free again: the next request gets its own answer at once.
        service.refusal = None
        assert (await asyncio.wait_for(client.get("/a"), 2)).status_code == 200


async def test_async_cancelled_fetch_frees_the_lock() -> None:
    service = AsyncService()
    service.gate = asyncio.Event()
    auth = credentials()
    async with async_client_for(service, auth) as client:
        first = asyncio.ensure_future(client.get("/a"))
        await asyncio.sleep(0.02)
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        service.gate.set()
        assert (await asyncio.wait_for(client.get("/b"), 2)).status_code == 200
    assert service.token_requests == 2


async def test_async_waiting_for_the_token_counts_against_the_total_timeout() -> None:
    service = AsyncService()
    service.gate = asyncio.Event()
    async with async_client_for(service, credentials()) as client:
        first = asyncio.ensure_future(client.get("/a"))
        await asyncio.sleep(0.02)
        started = time.perf_counter()
        with pytest.raises(TotalTimeout):
            await client.get("/b", timeout=Timeout(total=0.3))
        assert 0.25 <= time.perf_counter() - started < 2
        service.gate.set()
        assert (await first).status_code == 200


async def test_a_sync_and_an_async_client_share_the_token(service: Service) -> None:
    auth = credentials()
    with client_for(service, auth) as client:
        client.get("/a")

    async def handler(request: Request) -> Response:
        return service(request)

    async with async_client_for(handler, auth) as aclient:
        assert (await aclient.get("/b")).status_code == 200
    assert len(service.token_requests) == 1
    assert service.api_calls == ["Bearer token-1", "Bearer token-1"]


# -- flows that can wait, written by hand ----------------------------------------


class Stamped(Auth):
    """An auth scheme with a flow for each kind of client, and no ``auth_flow``."""

    def sync_auth_flow(self, request: Request) -> Generator[Request, Response, None]:
        request.headers["x-flow"] = "sync"
        yield request

    async def async_auth_flow(self, request: Request) -> AsyncGenerator[Request, Response]:
        await asyncio.sleep(0)  # it may wait
        request.headers["x-flow"] = "async"
        yield request


def echo(request: Request) -> Response:
    return Response(200, json={"flow": request.headers.get("x-flow")})


async def test_each_client_runs_its_own_flow() -> None:
    with nextreq.Client(transport=MockTransport(echo), auth=Stamped()) as client:
        assert client.get(API).json() == {"flow": "sync"}

    async def handler(request: Request) -> Response:
        return echo(request)

    async with nextreq.AsyncClient(transport=MockTransport(handler), auth=Stamped()) as aclient:
        assert (await aclient.get(API)).json() == {"flow": "async"}


class Challenged(Auth):
    """The classic shape: one generator for both clients."""

    def auth_flow(self, request: Request) -> Generator[Request, Response, None]:
        response = yield request
        if response.status_code == 401:
            request.headers["authorization"] = "Bearer after-challenge"
            yield request


async def test_the_default_flows_run_auth_flow() -> None:
    request = Request("GET", API)
    auth = Challenged()
    flow = auth.sync_auth_flow(request)
    assert next(flow) is request
    assert flow.send(Response(401)) is request
    assert request.headers["authorization"] == "Bearer after-challenge"

    second = Request("GET", API)
    waiting = auth.async_auth_flow(second)
    assert await waiting.__anext__() is second
    assert await waiting.asend(Response(401)) is second
    with pytest.raises(StopAsyncIteration):
        await waiting.asend(Response(200))
    third = Request("GET", API)
    waiting = auth.async_auth_flow(third)
    await waiting.__anext__()
    with pytest.raises(StopAsyncIteration):
        await waiting.asend(Response(200))  # no challenge: the flow is over
    assert "authorization" not in third.headers


# -- against a real server -------------------------------------------------------


def live_auth(server: LiveServer, secret: str = "s3cret", **query: Any) -> OAuth2ClientCredentials:
    suffix = "".join(f"?{name}={value}" for name, value in query.items())
    return OAuth2ClientCredentials(
        f"{server.url}/oauth/token{suffix}", "svc", secret, scope="orders"
    )


def test_live_client_credentials(server: LiveServer) -> None:
    auth = live_auth(server)
    with nextreq.Client(base_url=server.url, trust_env=False, auth=auth) as client:
        assert client.get("/oauth/orders").json() == {"orders": [1, 2, 3]}
        assert client.get("/oauth/orders").status_code == 200
        assert server.oauth_tokens == 1
        assert server.oauth_requests[0]["grant_type"] == "client_credentials"
        assert server.oauth_requests[0]["scope"] == "orders"
        # Someone else gets a newer token, which makes ours stale on this server.
        server.oauth_tokens += 1
        assert client.get("/oauth/orders").status_code == 200
        assert server.oauth_tokens == 3 and auth.token == "live-3"


def test_live_wrong_secret(server: LiveServer) -> None:
    auth = live_auth(server, secret="wrong")
    with nextreq.Client(base_url=server.url, trust_env=False, auth=auth) as client:
        with pytest.raises(OAuth2Error) as info:
            client.get("/oauth/orders")
    assert info.value.error == "invalid_client"
    assert server.oauth_tokens == 0


def test_live_threads_fetch_one_token(server: LiveServer) -> None:
    auth = live_auth(server)
    statuses: list[int] = []
    with nextreq.Client(base_url=server.url, trust_env=False, auth=auth) as client:

        def work() -> None:
            statuses.append(client.get("/oauth/orders").status_code)

        threads = [threading.Thread(target=work) for _ in range(12)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(10)
    assert statuses == [200] * 12
    assert server.oauth_tokens == 1


async def test_async_live_client_credentials(server: LiveServer) -> None:
    auth = live_auth(server)
    async with nextreq.AsyncClient(base_url=server.url, trust_env=False, auth=auth) as client:
        responses = await asyncio.gather(*(client.get("/oauth/orders") for _ in range(20)))
        assert [r.status_code for r in responses] == [200] * 20
        assert server.oauth_tokens == 1
        async with client.stream("GET", "/oauth/orders") as response:
            assert await response.aread() == b'{"orders": [1, 2, 3]}'


def test_live_websocket_handshake_carries_the_token(server: LiveServer) -> None:
    auth = live_auth(server)
    with nextreq.Client(base_url=server.url, trust_env=False, auth=auth) as client:
        with client.websocket("/ws-headers") as ws:
            headers = ws.receive_json()
    assert headers["authorization"] == "Bearer live-1"
    assert server.oauth_tokens == 1


async def test_async_live_websocket_handshake_carries_the_token(server: LiveServer) -> None:
    auth = live_auth(server)
    async with nextreq.AsyncClient(base_url=server.url, trust_env=False, auth=auth) as client:
        async with client.websocket("/ws-headers") as ws:
            headers = await ws.receive_json()
        assert headers["authorization"] == "Bearer live-1"
        assert (await client.get("/oauth/orders")).status_code == 200
    assert server.oauth_tokens == 1
