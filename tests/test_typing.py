"""NXRQ-302: static typing guarantees.

This file is checked with ``mypy --strict`` *and* executed by pytest.
``assert_type`` makes mypy fail if an inferred type ever regresses, and every
``# type: ignore[...]`` marks a call that must be *rejected* (strict mode
reports unused ignores, so those lines fail the check if mypy starts
accepting them).
"""

from __future__ import annotations

import dataclasses
import pathlib
import sys
from collections.abc import AsyncIterator, Iterator
from typing import Any, Literal

import pydantic

import nextreq
from nextreq import (
    URL,
    AsyncClient,
    Client,
    Elapsed,
    Headers,
    MockTransport,
    Request,
    Response,
    RetryPolicy,
    SSEEvent,
    Timeout,
    WebSocket,
)
from nextreq._nextreq import HttpClient, ResponseStream, SSEParser
from nextreq.testing import ASGITransport

if sys.version_info >= (3, 11):
    from typing import assert_type
else:
    from typing_extensions import assert_type

BASE = "https://api.example.test"


class User(pydantic.BaseModel):
    id: int
    name: str


@dataclasses.dataclass
class Item:
    sku: str
    qty: int


def make_mock() -> MockTransport:
    mock = MockTransport()
    mock.route(url=f"{BASE}/users/1").respond(json={"id": 1, "name": "Ada"})
    mock.route(url=f"{BASE}/users").respond(
        json=[{"id": 1, "name": "Ada"}, {"id": 2, "name": "Bo"}]
    )
    mock.route(url=f"{BASE}/items/1").respond(json={"sku": "abc", "qty": 3})
    mock.route(url=f"{BASE}/index").respond(json={"a": {"id": 1, "name": "Ada"}})
    mock.route(url=f"{BASE}/events").respond(sse=[SSEEvent(data="one"), "two"])
    return mock


def test_sync_client_overloads() -> None:
    with Client(transport=make_mock(), base_url=BASE) as client:
        assert_type(client, Client)

        response = client.get("/users/1")
        assert_type(response, Response)
        assert_type(response.status_code, int)
        assert_type(response.headers, Headers)
        assert_type(response.url, URL)
        assert_type(response.content, bytes)
        assert_type(response.text, str)
        assert_type(response.elapsed, Elapsed)
        assert_type(response.retry_count, int)
        assert_type(response.history, list[Response])
        assert_type(response.raise_for_status(), Response)
        assert_type(response.json(), Any)
        assert_type(response.json(model=User), User)
        assert_type(client.get("/users").json(model=list[User]), list[User])

        user = client.get("/users/1", model=User)
        assert_type(user, User)
        assert user.name == "Ada"

        users = client.get("/users", model=list[User])
        assert_type(users, list[User])
        assert [u.id for u in users] == [1, 2]

        item = client.get("/items/1", model=Item)
        assert_type(item, Item)
        assert item.qty == 3

        index = client.get("/index", model=dict[str, User])
        assert_type(index, dict[str, User])
        assert index["a"].id == 1

        assert_type(client.post("/users/1", json={"a": 1}), Response)
        assert_type(client.post("/users/1", json={"a": 1}, model=User), User)
        assert_type(client.put("/users/1", model=User), User)
        assert_type(client.patch("/users/1", model=User), User)
        assert_type(client.delete("/users/1", model=User), User)
        assert_type(client.delete("/users/1"), Response)
        assert_type(client.head("/users/1"), Response)
        assert_type(client.options("/users/1"), Response)
        assert_type(client.request("GET", "/users/1"), Response)
        assert_type(client.request("GET", "/users/1", model=User), User)

        request = client.build_request("GET", "/users/1", params={"a": 1}, timeout=3.0)
        assert_type(request, Request)
        assert_type(client.send(request), Response)

        with client.stream("GET", "/events") as streamed:
            assert_type(streamed, Response)
            assert_type(streamed.iter_bytes(), Iterator[bytes])
            assert_type(streamed.iter_lines(), Iterator[str])
            events = list(streamed.iter_sse())
            assert_type(events, list[SSEEvent])
            assert [e.data for e in events] == ["one", "two"]


async def test_async_client_overloads() -> None:
    async with AsyncClient(transport=make_mock(), base_url=BASE) as client:
        assert_type(client, AsyncClient)

        response = await client.get("/users/1")
        assert_type(response, Response)

        user = await client.get("/users/1", model=User)
        assert_type(user, User)

        users = await client.get("/users", model=list[User])
        assert_type(users, list[User])
        assert len(users) == 2

        assert_type(await client.post("/users/1", model=User, json={"x": 1}), User)
        assert_type(await client.put("/users/1"), Response)
        assert_type(await client.patch("/items/1", model=Item), Item)
        assert_type(await client.delete("/users/1"), Response)
        assert_type(await client.head("/users/1"), Response)
        assert_type(await client.options("/users/1"), Response)
        assert_type(await client.request("GET", "/items/1", model=Item), Item)
        assert_type(await client.send(client.build_request("GET", "/users/1")), Response)

        gathered = await client.gather(["/users/1", "/items/1"], max_concurrency=2)
        assert_type(gathered, list[Response])
        assert [r.status_code for r in gathered] == [200, 200]

        mixed = await client.gather(["/users/1"], return_exceptions=True)
        assert_type(mixed, list[Response | BaseException])

        async with client.stream("GET", "/events") as streamed:
            assert_type(streamed, Response)
            assert_type(streamed.aiter_bytes(), AsyncIterator[bytes])
            assert_type(streamed.aiter_sse(), AsyncIterator[SSEEvent])
            assert [e.data async for e in streamed.aiter_sse()] == ["one", "two"]


def test_config_types() -> None:
    timeout = Timeout(5, connect=1.0)
    assert_type(timeout, Timeout)
    assert_type(timeout.connect, float | None)
    assert_type(Timeout(total=20).total, float | None)
    assert_type(Timeout(timeout, total=None), Timeout)
    policy = RetryPolicy(3, retry_statuses={429, 503}, jitter=0.5)
    assert_type(policy.max_attempts, int)
    assert_type(policy.retry_statuses, frozenset[int])
    assert_type(policy.delay(1, "3"), float)
    assert_type(nextreq.parse_retry_after("3"), float | None)
    assert_type(SSEParser().feed(b"data: x\n\n"), list[SSEEvent])
    assert_type(SSEEvent(data="x").data, str)
    assert_type(SSEEvent(data="x").retry, int | None)
    assert_type(nextreq.__version__, str)
    assert_type(nextreq.HTTP3_ENABLED, bool)

    client = Client(
        transport=make_mock(),
        timeout=timeout,
        retries=policy,
        headers={"X-A": "1"},
        params=[("a", "b")],
        cookies={"c": "d"},
        auth=("user", "pass"),
        on_request=lambda request: None,
        on_response=[lambda response: None],
    )
    assert_type(client.timeout, Timeout | None)
    assert_type(client.retries, RetryPolicy | None)
    client.close()


def _static_only(engine: HttpClient, stream: ResponseStream, ws: WebSocket) -> None:
    """Never executed (it would hit the network); checked by mypy only."""
    assert_type(nextreq.get("https://example.com"), Response)
    assert_type(nextreq.get("https://example.com", model=User), User)
    assert_type(nextreq.post("https://example.com", json={}, model=list[Item]), list[Item])
    assert_type(nextreq.put("https://example.com", verify=False), Response)
    assert_type(nextreq.patch("https://example.com", model=Item), Item)
    assert_type(nextreq.delete("https://example.com", timeout=None), Response)
    assert_type(nextreq.head("https://example.com"), Response)
    assert_type(nextreq.options("https://example.com"), Response)
    assert_type(nextreq.request("GET", "https://example.com", retries=3), Response)
    assert_type(nextreq.request("GET", "https://example.com", model=User), User)

    assert_type(stream.read(), bytes | None)
    assert_type(stream.read_all(), bytes)
    assert_type(engine.is_closed, bool)
    assert_type(ws.subprotocol, str | None)

    # Blocking WebSockets, streamed uploads and response-aware auth.
    with Client().websocket("wss://example.com/ws", compression=True) as sync_socket:
        assert_type(sync_socket, nextreq.SyncWebSocket)
        assert_type(sync_socket.receive(timeout=1.0), str | bytes)
        assert_type(sync_socket.receive_text(), str)
        assert_type(sync_socket.compressed, bool)
    with open(__file__, "rb") as handle:
        assert_type(Client().post("https://example.com", content=handle), Response)
        assert_type(Client().post("https://example.com", files={"f": handle}), Response)
    assert_type(Client().put("https://example.com", content=iter([b"chunk"])), Response)
    request = nextreq.Request("POST", "https://example.com", content=iter([b"chunk"]))
    assert_type(request.stream, nextreq.RequestStream | None)
    assert_type(request.read(), bytes)
    assert_type(
        Client(auth=nextreq.DigestAuth("user", "pass")).get("https://example.com"), Response
    )

    # A refused WebSocket handshake carries the server's answer.
    assert_type(nextreq.WebSocketError("refused").response, Response | None)
    assert_type(nextreq.WSGITransport.streams_requests, bool)

    # Pagination, JSON Lines, downloads and rate limits.
    for page in Client().paginate("https://example.com", max_pages=2):
        assert_type(page, Response)
        assert_type(page.links, dict[str, dict[str, str]])
        for value in page.iter_json_lines(model=User):
            assert_type(value, User)
        for untyped in page.iter_json_lines():
            assert_type(untyped, Any)
    assert_type(Client().download("https://example.com", "file.bin", resume=True), pathlib.Path)
    assert_type(nextreq.download("https://example.com", pathlib.Path("file.bin")), pathlib.Path)
    assert_type(Client(rate_limit=10, uds="/tmp/app.sock").rate_limit, nextreq.RateLimit | None)
    assert_type(nextreq.RateLimit(600, per=60, burst=5).reserve(), float)

    # The cache.
    cache = nextreq.Cache("http.db", max_size=1 << 20, default_ttl=300, stale_if_error=60.0)
    nextreq.Cache(stale_while_revalidate=300, coalesce=False)
    nextreq.Cache(stale_while_revalidate=False)
    assert_type(cache.shared, int)
    assert_type(cache.coalesce, bool)
    assert_type(Client(cache=cache).cache, nextreq.Cache | None)
    assert_type(Client(cache=True).get("https://example.com").from_cache, bool)
    assert_type(AsyncClient(cache=pathlib.Path("http.db")).cache, nextreq.Cache | None)
    assert_type(
        (cache.hits, cache.misses, cache.revalidations, len(cache)), tuple[int, int, int, int]
    )
    assert_type(cache.path, str | None)
    cache.delete(URL("https://example.com"))

    # Record and replay.
    tape = nextreq.Cassette(
        pathlib.Path("tape.json"),
        mode="append",
        match=("method", "url", "body"),
        redact_headers=["x-tenant"],
        before_record=lambda interaction: None if interaction["request"]["body"] else interaction,
    )
    assert_type(Client(cassette=tape).cassette, nextreq.Cassette | None)
    assert_type(AsyncClient(cassette="tape.json").cassette, nextreq.Cassette | None)
    assert_type(Client().get("https://example.com").from_cassette, bool)
    assert_type((tape.played, tape.recorded, len(tape)), tuple[int, int, int])
    assert_type(tape.interactions, list[dict[str, Any]])
    with tape as entered:
        assert_type(entered, nextreq.Cassette)
    breaker = nextreq.CircuitBreaker(
        3,
        reset_after=10,
        statuses={500, 503},
        on_change=lambda origin, state: print(origin.upper(), state),
    )
    assert_type(breaker.failures, int)
    assert_type(breaker.reset_after, float)
    assert_type(breaker.statuses, frozenset[int])
    assert_type(breaker.state("https://example.com"), Literal["closed", "open", "half-open"])
    assert_type(Client(circuit_breaker=breaker).circuit_breaker, nextreq.CircuitBreaker | None)
    assert_type(AsyncClient(circuit_breaker=True).circuit_breaker, nextreq.CircuitBreaker | None)
    watched = nextreq.CircuitBreaker(failure_rate=0.5, window=30.0, min_requests=10)
    assert_type(
        (watched.failure_rate, watched.window, watched.min_requests),
        tuple[float | None, float, int],
    )

    # OAuth 2.0.
    oauth = nextreq.OAuth2ClientCredentials(
        "https://login.example.com/token",
        "id",
        "secret",
        scope=["a", "b"],
        extra={"audience": "https://api.example.com"},
        client_auth="body",
        leeway=10.0,
    )
    assert_type((oauth.token, oauth.fetches, oauth.client_id), tuple[str | None, int, str])
    assert_type(oauth.token_url, URL)
    assert_type(Client(auth=oauth).get("https://example.com"), Response)
    refusal = nextreq.OAuth2Error("no token", error="invalid_client")
    assert_type((refusal.error, refusal.description), tuple[str | None, str | None])
    assert_type(refusal.response, Response | None)

    # Cookie files and curl commands.
    jar = nextreq.Cookies()
    jar.save("cookies.json", format="netscape")
    jar.load(pathlib.Path("cookies.txt"), missing_ok=True)
    assert_type(Client(cookie_file="cookies.json").cookies, nextreq.Cookies)
    assert_type(AsyncClient(cookie_file=pathlib.Path("cookies.txt")).cookies, nextreq.Cookies)
    assert_type(nextreq.Request("GET", "https://example.com").to_curl(redact=False), str)
    refused = nextreq.CircuitOpen("refused", origin="https://example.com", retry_after=1.5)
    assert_type((refused.origin, refused.retry_after), tuple[str, float])

    # Each of these must be a type error.
    Client(rate_limit="fast")  # type: ignore[arg-type]
    Client(cache=5.0)  # type: ignore[arg-type]
    Client(cassette=5)  # type: ignore[arg-type]
    Client(circuit_breaker="strict")  # type: ignore[arg-type]
    nextreq.CircuitBreaker(failures="five")  # type: ignore[arg-type]
    nextreq.CircuitBreaker(failure_rate="half")  # type: ignore[arg-type]
    nextreq.OAuth2ClientCredentials("https://x", "id", "s", client_auth="header")  # type: ignore[arg-type]
    jar.save("cookies.yaml", format="yaml")  # type: ignore[arg-type]
    Client(cookie_file=5)  # type: ignore[arg-type]
    Timeout(total="soon")  # type: ignore[arg-type]
    nextreq.Cassette("tape.json", mode="rewind")  # type: ignore[arg-type]
    nextreq.Cache(max_size="1GB")  # type: ignore[arg-type]
    Client().paginate("https://example.com", max_pages="all")  # type: ignore[arg-type]
    nextreq.get("https://example.com", nonsense=True)  # type: ignore[call-overload]
    nextreq.get(42)  # type: ignore[call-overload]
    Client().get("https://example.com", timeout="soon")  # type: ignore[call-overload]
    Client(timeout="soon")  # type: ignore[arg-type]
    Client(retries="many")  # type: ignore[arg-type]
    Timeout(connect="x")  # type: ignore[arg-type]
    RetryPolicy(max_attempts="3")  # type: ignore[arg-type]
    wrong: Item = Client().get("https://example.com", model=User)  # type: ignore[assignment]
    del wrong


async def _asgi_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
    """A stand-in ASGI application for the static checks."""


async def _static_only_async(client: AsyncClient) -> None:
    """Never executed; checked by mypy only."""
    async with client.websocket("wss://example.com/ws") as socket:
        assert_type(socket, WebSocket)
        assert_type(await socket.receive(), str | bytes)
        assert_type(await socket.receive_text(), str)
        assert_type(await socket.receive_bytes(), bytes)
    assert_type(await nextreq.gather(["https://example.com"]), list[Response])

    async def body() -> AsyncIterator[bytes]:
        yield b"chunk"

    assert_type(await client.post("https://example.com", content=body()), Response)
    assert_type(ASGITransport(_asgi_app, lifespan=True).state, dict[str, Any])
    async for page in client.paginate("https://example.com"):
        assert_type(page, Response)
        async for value in page.aiter_json_lines(model=User):
            assert_type(value, User)
    assert_type(await client.download("https://example.com", "file.bin"), pathlib.Path)
    await client.get("https://example.com", follow_redirects="yes")  # type: ignore[call-overload]


def test_static_only_helpers_exist() -> None:
    assert callable(_static_only) and callable(_static_only_async)
