"""The cache under concurrency: requests that share one fetch, and
stale-while-revalidate (a stored response returned at once and checked afterwards)."""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

import nextreq
from nextreq import Cache, MockTransport, RateLimit, Request, Response, Timeout, TotalTimeout
from nextreq import cache as cache_module

from .conftest import LiveServer

DOC = "https://api.example.com/doc"
OTHER = "https://api.example.com/other"


def wait_until(condition: Callable[[], bool], timeout: float = 5.0) -> None:
    end = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > end:
            raise AssertionError("the condition did not come true in time")
        time.sleep(0.002)


def waiting(cache: Cache) -> int:
    """How many requests are waiting for the answer to another one."""
    return sum(len(flight.wakers) for flight in list(cache._flights.values()))


def settle(cache: Cache) -> None:
    """Wait until no stored response is being checked in the background."""
    wait_until(lambda: not cache._refreshing)


class Gate:
    """A fake server that holds every answer back until the test opens it."""

    def __init__(self) -> None:
        self.headers: dict[str, str] = {"cache-control": "max-age=60"}
        self.body = "one"
        self.status = 200
        self.fail_first: BaseException | None = None
        self.seen: list[dict[str, str]] = []
        self.open = threading.Event()
        self._lock = threading.Lock()

    def __call__(self, request: Request) -> Response:
        with self._lock:
            self.seen.append(dict(request.headers))
            number = len(self.seen)
        assert self.open.wait(10), "the test never opened the gate"
        if self.fail_first is not None and number == 1:
            raise self.fail_first
        etag = self.headers.get("etag")
        if etag and request.headers.get("if-none-match") == etag:
            return Response(304, headers=self.headers)
        return Response(self.status, headers=self.headers, text=self.body)

    @property
    def calls(self) -> int:
        return len(self.seen)


class Clock:
    def __init__(self, now: float = 1_800_000_000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class Crowd:
    """Calls made at the same moment, each in a thread of its own."""

    def __init__(self, count: int, call: Callable[[int], Any]) -> None:
        self.results: list[Any] = [None] * count

        def run(index: int) -> None:
            try:
                self.results[index] = call(index)
            except BaseException as exc:
                self.results[index] = exc

        self.threads = [threading.Thread(target=run, args=(n,)) for n in range(count)]
        for thread in self.threads:
            thread.start()

    def finish(self) -> list[Any]:
        for thread in self.threads:
            thread.join(10)
            assert not thread.is_alive(), "a request never came back"
        return self.results


@pytest.fixture
def gate() -> Gate:
    return Gate()


@pytest.fixture(params=["memory", "file"])
def cache(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Cache]:
    made = Cache(tmp_path / "http.db") if request.param == "file" else Cache()
    yield made
    made.close()


def client_for(origin: Any, cache: Cache, **options: Any) -> nextreq.Client:
    return nextreq.Client(transport=MockTransport(origin), cache=cache, **options)


# -- requests that share one fetch --------------------------------------------


def test_identical_requests_share_one_fetch(gate: Gate, cache: Cache) -> None:
    with client_for(gate, cache) as client:
        crowd = Crowd(8, lambda n: client.get(DOC))
        wait_until(lambda: gate.calls == 1 and waiting(cache) == 7)
        gate.open.set()
        responses = crowd.finish()
    assert gate.calls == 1
    assert [r.text for r in responses] == ["one"] * 8
    assert sorted(r.from_cache for r in responses) == [False] + [True] * 7
    assert (cache.shared, cache.hits, cache.misses) == (7, 7, 1)
    assert not cache._flights
    # Each caller has a response of its own, for its own request.
    assert len({id(r) for r in responses}) == 8
    assert len({id(r.request) for r in responses}) == 8


def test_requests_for_different_urls_do_not_wait(gate: Gate, cache: Cache) -> None:
    with client_for(gate, cache) as client:
        crowd = Crowd(2, lambda n: client.get(DOC if n == 0 else OTHER))
        wait_until(lambda: gate.calls == 2)  # both are at the server at once
        gate.open.set()
        crowd.finish()
    assert cache.shared == 0


@pytest.mark.parametrize("header", ["authorization", "cookie"])
def test_requests_of_different_users_do_not_share(header: str, gate: Gate, cache: Cache) -> None:
    with client_for(gate, cache) as client:
        crowd = Crowd(2, lambda n: client.get(DOC, headers={header: f"user={n}"}))
        wait_until(lambda: gate.calls == 2)
        gate.open.set()
        crowd.finish()
        assert cache.shared == 0
        # The same user asking twice does share.
        gate.open.clear()
        crowd = Crowd(2, lambda n: client.get(OTHER, headers={header: "user=7"}))
        wait_until(lambda: gate.calls == 3 and waiting(cache) == 1)
        gate.open.set()
        crowd.finish()
    assert (gate.calls, cache.shared) == (3, 1)


def test_requests_that_differ_in_a_header_the_response_varies_by(gate: Gate, cache: Cache) -> None:
    gate.headers["vary"] = "Accept-Language"
    gate.open.set()
    with client_for(gate, cache) as client:
        client.get(DOC, headers={"accept-language": "de"})  # now the cache knows about Vary
        gate.open.clear()
        crowd = Crowd(2, lambda n: client.get(DOC, headers={"accept-language": ("fr", "es")[n]}))
        wait_until(lambda: gate.calls == 3)  # neither waits for the other
        gate.open.set()
        crowd.finish()
        gate.open.clear()
        crowd = Crowd(3, lambda n: client.get(DOC, headers={"accept-language": "it"}))
        wait_until(lambda: gate.calls == 4 and waiting(cache) == 2)
        gate.open.set()
        crowd.finish()
    assert (gate.calls, cache.shared) == (4, 2)


def test_the_first_requests_for_a_url_whose_response_varies(gate: Gate, cache: Cache) -> None:
    # Nothing is stored yet, so the cache cannot know that the response depends
    # on the language until the first one is there.
    gate.headers["vary"] = "Accept-Language"
    with client_for(gate, cache) as client:
        crowd = Crowd(2, lambda n: client.get(DOC, headers={"accept-language": ("de", "fr")[n]}))
        wait_until(lambda: gate.calls == 1 and waiting(cache) == 1)
        gate.open.set()
        responses = crowd.finish()
    # The one that waited was not handed a response in the other language.
    assert [r.from_cache for r in responses] == [False, False]
    assert (gate.calls, cache.shared) == (2, 0)
    assert {seen["accept-language"] for seen in gate.seen} == {"de", "fr"}


def test_a_response_that_may_not_be_stored_is_not_shared(gate: Gate, cache: Cache) -> None:
    gate.headers = {"cache-control": "no-store"}
    with client_for(gate, cache) as client:
        crowd = Crowd(3, lambda n: client.get(DOC))
        wait_until(lambda: gate.calls == 1 and waiting(cache) == 2)
        gate.open.set()
        responses = crowd.finish()
        # The two that waited had to ask for themselves after all.
        assert gate.calls == 3
        assert [r.from_cache for r in responses] == [False] * 3
        assert cache.shared == 0
        # The cache remembers: the next ones do not wait for nothing.
        gate.open.clear()
        crowd = Crowd(3, lambda n: client.get(DOC))
        wait_until(lambda: gate.calls == 6)
        gate.open.set()
        crowd.finish()
        # Once the URL answers with something that can be stored, sharing is back.
        gate.headers = {"cache-control": "max-age=0", "etag": '"v1"'}
        client.get(DOC)
        gate.open.clear()
        crowd = Crowd(3, lambda n: client.get(DOC))
        wait_until(lambda: gate.calls == 8 and waiting(cache) == 2)
        gate.open.set()
        assert [r.from_cache for r in crowd.finish()] == [True] * 3
    assert cache.shared == 2


def test_a_failed_request_is_not_shared(gate: Gate, cache: Cache) -> None:
    gate.fail_first = nextreq.ConnectError("refused")
    with client_for(gate, cache) as client:
        crowd = Crowd(3, lambda n: client.get(DOC))
        wait_until(lambda: gate.calls == 1 and waiting(cache) == 2)
        gate.open.set()
        results = crowd.finish()
    failed = [r for r in results if isinstance(r, BaseException)]
    assert len(failed) == 1 and isinstance(failed[0], nextreq.ConnectError)
    assert sorted(r.text for r in results if isinstance(r, Response)) == ["one", "one"]
    assert not cache._flights


def test_a_server_error_is_not_shared_and_does_not_stop_sharing(gate: Gate, cache: Cache) -> None:
    gate.status = 503
    with client_for(gate, cache) as client:
        crowd = Crowd(2, lambda n: client.get(DOC))
        wait_until(lambda: gate.calls == 1 and waiting(cache) == 1)
        gate.open.set()
        assert [r.status_code for r in crowd.finish()] == [503, 503]
        assert gate.calls == 2
        gate.status = 200
        gate.open.clear()
        crowd = Crowd(2, lambda n: client.get(DOC))
        wait_until(lambda: gate.calls == 3 and waiting(cache) == 1)
        gate.open.set()
        crowd.finish()
    assert cache.shared == 1


def test_checking_a_stored_response_is_shared(gate: Gate) -> None:
    clock = Clock()
    cache = Cache()
    cache._clock = clock
    gate.headers["etag"] = '"v1"'
    gate.open.set()
    with client_for(gate, cache) as client:
        client.get(DOC)
        clock.advance(120)  # past its lifetime: it has to be checked
        gate.open.clear()
        crowd = Crowd(5, lambda n: client.get(DOC))
        wait_until(lambda: gate.calls == 2 and waiting(cache) == 4)
        gate.open.set()
        responses = crowd.finish()
    assert gate.calls == 2 and gate.seen[1]["if-none-match"] == '"v1"'
    assert [r.from_cache for r in responses] == [True] * 5
    assert (cache.revalidations, cache.shared) == (1, 4)
    # Nobody's request keeps the validation header the cache put on it.
    assert all("if-none-match" not in r.request.headers for r in responses)


@pytest.mark.parametrize("directive", ["no-cache", "max-age=0", "max-stale=5"])
def test_a_request_with_wishes_of_its_own_does_not_wait(
    directive: str, gate: Gate, cache: Cache
) -> None:
    with client_for(gate, cache) as client:
        first = Crowd(1, lambda n: client.get(DOC))
        wait_until(lambda: gate.calls == 1)
        second = Crowd(1, lambda n: client.get(DOC, headers={"cache-control": directive}))
        wait_until(lambda: gate.calls == 2)
        gate.open.set()
        first.finish()
        second.finish()
    assert cache.shared == 0


def test_waiting_counts_against_the_total_timeout(gate: Gate) -> None:
    clock = Clock()
    cache = Cache()
    cache._clock = clock
    gate.headers["etag"] = '"v1"'
    gate.open.set()
    errors: list[BaseException] = []
    with client_for(gate, cache, on_error=lambda request, exc: errors.append(exc)) as client:
        client.get(DOC)
        clock.advance(120)
        gate.open.clear()
        leader = Crowd(1, lambda n: client.get(DOC))
        wait_until(lambda: gate.calls == 2)
        started = time.perf_counter()
        with pytest.raises(TotalTimeout) as info:
            client.get(DOC, timeout=Timeout(total=0.3))
        assert 0.25 <= time.perf_counter() - started < 1.5
        assert info.value.request is not None
        assert "if-none-match" not in info.value.request.headers
        assert errors == [info.value]
        gate.open.set()
        assert leader.finish()[0].from_cache
    assert gate.calls == 2 and not cache._flights


def test_sharing_can_be_switched_off(gate: Gate) -> None:
    cache = Cache(coalesce=False)
    assert Cache().coalesce and not cache.coalesce
    with client_for(gate, cache) as client:
        crowd = Crowd(3, lambda n: client.get(DOC))
        wait_until(lambda: gate.calls == 3)
        gate.open.set()
        crowd.finish()
    assert cache.shared == 0 and not cache._flights


def test_a_streamed_request_is_not_waited_for_but_can_wait(gate: Gate, cache: Cache) -> None:
    def streamed(client: nextreq.Client) -> tuple[bool, bytes]:
        with client.stream("GET", DOC) as response:
            return response.from_cache, response.read()

    with client_for(gate, cache) as client:
        # Its body is not stored, so there would be nothing to wait for.
        first = Crowd(1, lambda n: streamed(client))
        wait_until(lambda: gate.calls == 1)
        second = Crowd(1, lambda n: client.get(DOC))
        wait_until(lambda: gate.calls == 2)
        # A streamed request does wait for an ordinary one.
        third = Crowd(1, lambda n: streamed(client))
        wait_until(lambda: waiting(cache) == 1)
        gate.open.set()
        assert first.finish() == [(False, b"one")]
        assert not second.finish()[0].from_cache
        assert third.finish() == [(True, b"one")]
    assert gate.calls == 2


def test_clients_that_use_one_cache_share(gate: Gate, cache: Cache) -> None:
    with client_for(gate, cache) as one, client_for(gate, cache) as two:
        crowd = Crowd(2, lambda n: (one, two)[n].get(DOC))
        wait_until(lambda: gate.calls == 1 and waiting(cache) == 1)
        gate.open.set()
        crowd.finish()
    assert (gate.calls, cache.shared) == (1, 1)


def test_a_shared_answer_takes_no_rate_limit_slot(gate: Gate) -> None:
    cache = Cache()
    with client_for(gate, cache, rate_limit=RateLimit(1, per=60)) as client:
        started = time.perf_counter()
        crowd = Crowd(4, lambda n: client.get(DOC))
        wait_until(lambda: gate.calls == 1 and waiting(cache) == 3)
        gate.open.set()
        crowd.finish()
        assert time.perf_counter() - started < 5  # nobody waited for a second slot
    assert cache.shared == 3


def test_hooks_see_every_shared_response(gate: Gate) -> None:
    cache = Cache()
    seen: list[bool] = []
    lock = threading.Lock()

    def note(response: Response) -> None:
        with lock:
            seen.append(response.from_cache)

    with client_for(gate, cache, on_response=note) as client:
        crowd = Crowd(3, lambda n: client.get(DOC))
        wait_until(lambda: gate.calls == 1 and waiting(cache) == 2)
        gate.open.set()
        crowd.finish()
    assert sorted(seen) == [False, True, True]


def test_the_time_a_shared_response_took_is_the_time_waited(gate: Gate) -> None:
    cache = Cache()
    with client_for(gate, cache) as client:
        crowd = Crowd(2, lambda n: client.get(DOC))
        wait_until(lambda: gate.calls == 1 and waiting(cache) == 1)
        time.sleep(0.2)
        gate.open.set()
        shared = next(r for r in crowd.finish() if r.from_cache)
    assert 0.15 <= shared.elapsed.total_seconds() < 5


def test_a_forked_process_forgets_the_requests_of_its_parent(gate: Gate) -> None:
    cache = Cache()
    with client_for(gate, cache) as client:
        leader = Crowd(1, lambda n: client.get(DOC))
        wait_until(lambda: gate.calls == 1)
        assert len(cache._flights) == 1
        flights = cache._flights
        cache_module._forget_in_child()  # what a fork runs in the child
        assert cache._flights == {} and not cache._refreshing
        cache._flights = flights
        gate.open.set()
        leader.finish()


def test_live_identical_requests_share_one_fetch(server: LiveServer) -> None:
    server.document_delay = 0.3
    cache = Cache()
    with nextreq.Client(base_url=server.url, trust_env=False, cache=cache) as client:
        crowd = Crowd(10, lambda n: client.get("/document?max_age=60"))
        responses = crowd.finish()
        assert len(server.document_requests) == 1
        assert [r.json()["version"] for r in responses] == [1] * 10
        assert cache.shared == 9
        # Without a cache every request goes out.
    server.document_requests.clear()
    with nextreq.Client(base_url=server.url, trust_env=False) as client:
        Crowd(4, lambda n: client.get("/document?max_age=60")).finish()
    assert len(server.document_requests) == 4


# -- async ---------------------------------------------------------------------


class AsyncGate:
    def __init__(self) -> None:
        self.headers: dict[str, str] = {"cache-control": "max-age=60"}
        self.body = "one"
        self.calls = 0
        self.open = asyncio.Event()

    async def __call__(self, request: Request) -> Response:
        self.calls += 1
        await self.open.wait()
        etag = self.headers.get("etag")
        if etag and request.headers.get("if-none-match") == etag:
            return Response(304, headers=self.headers)
        return Response(200, headers=self.headers, text=self.body)


async def until(condition: Callable[[], bool], timeout: float = 5.0) -> None:
    end = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > end:
            raise AssertionError("the condition did not come true in time")
        await asyncio.sleep(0.002)


async def test_async_identical_requests_share_one_fetch() -> None:
    gate = AsyncGate()
    cache = Cache()
    async with nextreq.AsyncClient(transport=MockTransport(gate), cache=cache) as client:
        tasks = [asyncio.ensure_future(client.get(DOC)) for _ in range(10)]
        await until(lambda: gate.calls == 1 and waiting(cache) == 9)
        gate.open.set()
        responses = await asyncio.gather(*tasks)
    assert gate.calls == 1
    assert sorted(r.from_cache for r in responses) == [False] + [True] * 9
    assert (cache.shared, cache.misses) == (9, 1) and not cache._flights


async def test_async_gather_of_one_url_asks_once() -> None:
    gate = AsyncGate()
    gate.open.set()
    cache = Cache()
    async with nextreq.AsyncClient(transport=MockTransport(gate), cache=cache) as client:
        responses = await client.gather([DOC] * 20, max_concurrency=20)
    assert gate.calls == 1 and [r.text for r in responses] == ["one"] * 20


async def test_async_a_cancelled_waiter_leaves_the_others_alone() -> None:
    gate = AsyncGate()
    cache = Cache()
    async with nextreq.AsyncClient(transport=MockTransport(gate), cache=cache) as client:
        leader = asyncio.ensure_future(client.get(DOC))
        await until(lambda: gate.calls == 1)
        waiter = asyncio.ensure_future(client.get(DOC))
        other = asyncio.ensure_future(client.get(DOC))
        await until(lambda: waiting(cache) == 2)
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        gate.open.set()
        assert not (await leader).from_cache
        assert (await other).from_cache
    assert gate.calls == 1


async def test_async_a_cancelled_request_lets_those_who_waited_go_on() -> None:
    gate = AsyncGate()
    cache = Cache()
    async with nextreq.AsyncClient(transport=MockTransport(gate), cache=cache) as client:
        leader = asyncio.ensure_future(client.get(DOC))
        await until(lambda: gate.calls == 1)
        waiter = asyncio.ensure_future(client.get(DOC))
        await until(lambda: waiting(cache) == 1)
        leader.cancel()
        with pytest.raises(asyncio.CancelledError):
            await leader
        await until(lambda: gate.calls == 2)  # the one that waited now asks itself
        gate.open.set()
        assert not (await waiter).from_cache
    assert not cache._flights


async def test_async_waiting_counts_against_the_total_timeout() -> None:
    gate = AsyncGate()
    cache = Cache()
    async with nextreq.AsyncClient(transport=MockTransport(gate), cache=cache) as client:
        leader = asyncio.ensure_future(client.get(DOC))
        await until(lambda: gate.calls == 1)
        started = time.perf_counter()
        with pytest.raises(TotalTimeout):
            await client.get(DOC, timeout=Timeout(total=0.3))
        assert 0.25 <= time.perf_counter() - started < 1.5
        gate.open.set()
        assert (await leader).text == "one"
        assert (await client.get(DOC)).from_cache
    assert gate.calls == 1


async def test_an_async_request_waits_for_one_made_in_a_thread(gate: Gate) -> None:
    cache = Cache()
    handler = AsyncGate()
    handler.open.set()
    with client_for(gate, cache) as sync_client:
        leader = Crowd(1, lambda n: sync_client.get(DOC))
        await until(lambda: gate.calls == 1)
        async with nextreq.AsyncClient(transport=MockTransport(handler), cache=cache) as client:
            waiter = asyncio.ensure_future(client.get(DOC))
            await until(lambda: waiting(cache) == 1)
            gate.open.set()
            response = await waiter
        leader.finish()
    assert response.from_cache and response.text == "one"
    assert (gate.calls, handler.calls) == (1, 0)


async def test_async_live_identical_requests_share_one_fetch(server: LiveServer) -> None:
    server.document_delay = 0.3
    cache = Cache()
    async with nextreq.AsyncClient(base_url=server.url, trust_env=False, cache=cache) as client:
        responses = await asyncio.gather(*(client.get("/document?max_age=60") for _ in range(10)))
    assert len(server.document_requests) == 1
    assert [r.json()["version"] for r in responses] == [1] * 10
    assert cache.shared == 9


# -- stale-while-revalidate ----------------------------------------------------


class Document:
    """A fake server with one document that the test can change."""

    def __init__(self) -> None:
        self.headers: dict[str, str] = {"cache-control": "max-age=60, stale-while-revalidate=300"}
        self.version = 1
        self.fail = False
        self.seen: list[dict[str, str]] = []
        self.open = threading.Event()
        self.open.set()

    def __call__(self, request: Request) -> Response:
        self.seen.append(dict(request.headers))
        assert self.open.wait(10), "the test never opened the gate"
        if self.fail:
            raise nextreq.ConnectError("refused")
        etag = f'"v{self.version}"'
        headers = {"etag": etag, **self.headers}
        if request.headers.get("if-none-match") == etag:
            return Response(304, headers=headers)
        return Response(200, headers=headers, text=f"version {self.version}")

    @property
    def calls(self) -> int:
        return len(self.seen)


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def document() -> Document:
    return Document()


def timed(clock: Clock, **options: Any) -> Cache:
    made = Cache(**options)
    made._clock = clock
    return made


def test_a_stale_response_is_returned_at_once_and_checked_afterwards(
    document: Document, clock: Clock
) -> None:
    cache = timed(clock)
    with client_for(document, cache) as client:
        assert client.get(DOC, headers={"authorization": "Bearer t"}).text == "version 1"
        clock.advance(100)  # 40 s past its lifetime, inside the 300 s window
        document.version = 2
        document.open.clear()  # the server is slow ...
        stale = client.get(DOC, headers={"authorization": "Bearer t"})
        # ... and the caller has its answer all the same.
        assert stale.from_cache and stale.text == "version 1"
        assert stale.headers["age"] == "100"
        wait_until(lambda: document.calls == 2)
        document.open.set()
        settle(cache)
        # The check was a conditional request with the caller's credentials.
        assert document.seen[1]["if-none-match"] == '"v1"'
        assert document.seen[1]["authorization"] == "Bearer t"
        fresh = client.get(DOC, headers={"authorization": "Bearer t"})
        assert fresh.from_cache and fresh.text == "version 2"
    assert document.calls == 2
    assert (cache.hits, cache.misses, cache.revalidations) == (2, 2, 0)


def test_a_check_that_confirms_the_response_renews_it(document: Document, clock: Clock) -> None:
    cache = timed(clock)
    with client_for(document, cache) as client:
        client.get(DOC)
        clock.advance(100)
        assert client.get(DOC).text == "version 1"
        settle(cache)
        assert (document.calls, cache.revalidations) == (2, 1)
        clock.advance(30)  # within the renewed lifetime: no further check
        assert client.get(DOC).headers["age"] == "30"
        settle(cache)
    assert document.calls == 2


def test_past_the_window_the_response_is_checked_first(document: Document, clock: Clock) -> None:
    cache = timed(clock)
    with client_for(document, cache) as client:
        client.get(DOC)
        clock.advance(361)  # lifetime 60 + window 300, and a second more
        document.version = 2
        assert client.get(DOC).text == "version 2"
    assert document.calls == 2 and not cache._refreshing


@pytest.mark.parametrize(
    "cache_control",
    [
        "max-age=60",  # nothing said about it
        "max-age=60, stale-while-revalidate=300, must-revalidate",
        "max-age=60, stale-while-revalidate=300, no-cache",
        "max-age=60, stale-while-revalidate=0",
        "max-age=60, stale-while-revalidate=soon",
    ],
)
def test_responses_that_are_checked_before_they_are_returned(
    cache_control: str, document: Document, clock: Clock
) -> None:
    document.headers = {"cache-control": cache_control}
    cache = timed(clock)
    with client_for(document, cache) as client:
        client.get(DOC)
        clock.advance(100)
        document.version = 2
        assert client.get(DOC).text == "version 2"
    assert not cache._refreshing


def test_the_cache_can_set_the_window_itself(document: Document, clock: Clock) -> None:
    document.headers = {"cache-control": "max-age=60"}
    cache = timed(clock, stale_while_revalidate=300)
    assert cache.stale_while_revalidate == 300
    with client_for(document, cache) as client:
        client.get(DOC)
        clock.advance(100)
        document.version = 2
        assert client.get(DOC).text == "version 1"
        settle(cache)
        # What the response says takes precedence.
        document.headers = {"cache-control": "max-age=60, stale-while-revalidate=10"}
        client.get(OTHER)
        clock.advance(100)
        document.version = 3
        assert client.get(OTHER).text == "version 3"


def test_it_can_be_switched_off(document: Document, clock: Clock) -> None:
    cache = timed(clock, stale_while_revalidate=False)
    with client_for(document, cache) as client:
        client.get(DOC)
        clock.advance(100)
        document.version = 2
        assert client.get(DOC).text == "version 2"
    assert document.calls == 2 and not cache._refreshing


@pytest.mark.parametrize("value", [-1, float("nan"), True])
def test_the_window_is_checked(value: Any) -> None:
    with pytest.raises(ValueError, match="stale_while_revalidate"):
        Cache(stale_while_revalidate=value)


def test_one_check_at_a_time(document: Document, clock: Clock) -> None:
    cache = timed(clock)
    with client_for(document, cache) as client:
        client.get(DOC)
        clock.advance(100)
        document.open.clear()
        for _ in range(5):
            assert client.get(DOC).text == "version 1"
        wait_until(lambda: document.calls == 2)
        time.sleep(0.05)
        assert document.calls == 2  # five requests, one check
        document.open.set()
        settle(cache)
    assert document.calls == 2


def test_a_check_that_fails_changes_nothing(document: Document, clock: Clock) -> None:
    cache = timed(clock)
    errors: list[BaseException] = []
    with client_for(document, cache, on_error=lambda request, exc: errors.append(exc)) as client:
        client.get(DOC)
        clock.advance(100)
        document.fail = True
        assert client.get(DOC).text == "version 1"  # no error for the caller
        settle(cache)
        assert document.calls == 2 and len(errors) == 1
        # The next request tries again, and this time the server is back.
        document.fail = False
        document.version = 2
        assert client.get(DOC).text == "version 1"
        settle(cache)
        assert client.get(DOC).text == "version 2"
    assert document.calls == 3


def test_a_request_with_wishes_of_its_own_is_not_given_a_stale_response(
    document: Document, clock: Clock
) -> None:
    cache = timed(clock)
    with client_for(document, cache) as client:
        client.get(DOC)
        clock.advance(100)
        document.version = 2
        response = client.get(DOC, headers={"cache-control": "max-age=0"})
        assert response.text == "version 2"
    assert not cache._refreshing


def test_hooks_see_the_check(document: Document, clock: Clock) -> None:
    cache = timed(clock)
    sent: list[str] = []
    received: list[int] = []
    with client_for(
        document,
        cache,
        on_request=lambda request: sent.append(request.headers.get("if-none-match", "")),
        on_response=lambda response: received.append(response.status_code),
    ) as client:
        client.get(DOC)
        clock.advance(100)
        client.get(DOC)
        settle(cache)
        wait_until(lambda: len(received) == 3)
    # The caller's request, the stale answer, and the check with its confirmed answer.
    assert sent[:2] == ["", ""] and len(sent) == 3
    assert received == [200, 200, 200]


def test_closing_the_client_does_not_wait_for_a_check(document: Document, clock: Clock) -> None:
    cache = timed(clock)
    client = client_for(document, cache)
    client.get(DOC)
    clock.advance(100)
    document.open.clear()
    assert client.get(DOC).text == "version 1"
    wait_until(lambda: document.calls == 2)
    started = time.perf_counter()
    client.close()
    assert time.perf_counter() - started < 1
    document.open.set()
    settle(cache)


def test_a_check_does_not_reopen_a_cache_file_its_client_has_closed(
    document: Document, clock: Clock, tmp_path: Path
) -> None:
    client = nextreq.Client(transport=MockTransport(document), cache=tmp_path / "http.db")
    cache = client.cache
    assert cache is not None
    cache._clock = clock
    client.get(DOC)
    clock.advance(100)
    document.open.clear()
    assert client.get(DOC).text == "version 1"
    wait_until(lambda: document.calls == 2)
    client.close()  # closes the cache it opened, with the check still under way
    store: Any = cache._store
    assert store._db is None
    document.open.set()
    settle(cache)
    assert store._db is None
    assert len(cache) == 0  # a closed cache finds nothing; it is not an error to ask


def live_clock() -> Clock:
    """A clock for a cache that talks to the real server.

    The server stamps its responses with the real time, so the cache's clock
    starts two minutes behind it and is real once a test has advanced it by
    120 seconds: what is fetched after that is new by both clocks.
    """
    return Clock(time.time() - 120)


def test_live_stale_while_revalidate(server: LiveServer) -> None:
    clock = live_clock()
    cache = timed(clock)
    target = "/document?max_age=60&swr=600"
    with nextreq.Client(base_url=server.url, trust_env=False, cache=cache) as client:
        assert client.get(target).json()["version"] == 1
        clock.advance(120)
        server.document_version = 2
        server.document_delay = 0.3
        started = time.perf_counter()
        stale = client.get(target)
        assert time.perf_counter() - started < 0.25  # it did not wait for the server
        assert stale.from_cache and stale.json()["version"] == 1
        settle(cache)
        assert len(server.document_requests) == 2
        assert server.document_requests[1]["if-none-match"] == '"v1"'
        fresh = client.get(target)
        assert fresh.from_cache and fresh.json()["version"] == 2
        assert fresh.headers["age"] == "0"
        settle(cache)
    assert len(server.document_requests) == 2


def test_live_a_cassette_gets_no_background_requests(server: LiveServer, tmp_path: Path) -> None:
    clock = live_clock()
    cache = timed(clock)
    target = "/document?max_age=60&swr=600"
    with nextreq.Client(
        base_url=server.url, trust_env=False, cache=cache, cassette=tmp_path / "tape.json"
    ) as client:
        client.get(target)
        clock.advance(120)
        # A recording must not depend on when a background thread runs: the
        # response is checked first, as it would be without the directive.
        response = client.get(target)
        assert len(server.document_requests) == 2
        assert response.from_cache and not cache._refreshing


# -- stale-while-revalidate, async ---------------------------------------------


class AsyncDocument:
    def __init__(self) -> None:
        self.version = 1
        self.calls = 0
        self.open = asyncio.Event()
        self.open.set()

    async def __call__(self, request: Request) -> Response:
        self.calls += 1
        await self.open.wait()
        etag = f'"v{self.version}"'
        headers = {"etag": etag, "cache-control": "max-age=60, stale-while-revalidate=300"}
        if request.headers.get("if-none-match") == etag:
            return Response(304, headers=headers)
        return Response(200, headers=headers, text=f"version {self.version}")


async def test_async_stale_response_is_returned_at_once_and_checked_afterwards(
    clock: Clock,
) -> None:
    cache = timed(clock)
    origin = AsyncDocument()
    async with nextreq.AsyncClient(transport=MockTransport(origin), cache=cache) as client:
        assert (await client.get(DOC)).text == "version 1"
        clock.advance(100)
        origin.version = 2
        origin.open.clear()
        stale = await client.get(DOC)
        assert stale.from_cache and stale.text == "version 1"
        # More requests meanwhile start no second check.
        assert (await client.get(DOC)).text == "version 1"
        await until(lambda: origin.calls == 2)
        origin.open.set()
        await until(lambda: not cache._refreshing)
        fresh = await client.get(DOC)
        assert fresh.from_cache and fresh.text == "version 2"
        assert not client._refreshes
    assert origin.calls == 2


async def test_async_closing_the_client_drops_a_check(clock: Clock) -> None:
    cache = timed(clock)
    origin = AsyncDocument()
    client = nextreq.AsyncClient(transport=MockTransport(origin), cache=cache)
    await client.get(DOC)
    clock.advance(100)
    origin.open.clear()  # never opened again
    assert (await client.get(DOC)).text == "version 1"
    await until(lambda: origin.calls == 2)
    await asyncio.wait_for(client.aclose(), 2)
    assert not cache._refreshing and not client._refreshes


async def test_async_live_stale_while_revalidate(server: LiveServer) -> None:
    clock = live_clock()
    cache = timed(clock)
    target = "/document?max_age=60&swr=600"
    async with nextreq.AsyncClient(base_url=server.url, trust_env=False, cache=cache) as client:
        assert (await client.get(target)).json()["version"] == 1
        clock.advance(120)
        server.document_version = 2
        stale = await client.get(target)
        assert stale.from_cache and stale.json()["version"] == 1
        await until(lambda: not cache._refreshing)
        assert (await client.get(target)).json()["version"] == 2
        assert not cache._refreshing  # that one was current: nothing more to check
    assert len(server.document_requests) == 2
