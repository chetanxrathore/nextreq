"""The total timeout: ``Timeout(total=...)`` bounds everything one call does."""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Generator, Iterator
from typing import Any
from urllib.parse import quote

import pytest

import nextreq
from nextreq import (
    Cache,
    MockTransport,
    RateLimit,
    Request,
    Response,
    RetryPolicy,
    Timeout,
    TotalTimeout,
)

from .conftest import LiveServer

#: Longer than any total timeout used here, so that only the timeout can end the wait.
SLOW = "/delay/3"


def hop(delay: float, target: str) -> str:
    """A URL that waits ``delay`` seconds and then redirects to ``target``."""
    return f"/redirect-to?delay={delay}&url={quote(target, safe='')}"


class Stopwatch:
    def __init__(self) -> None:
        self.started = time.perf_counter()

    @property
    def elapsed(self) -> float:
        return time.perf_counter() - self.started


# -- configuration ------------------------------------------------------------


def test_total_is_off_unless_it_is_given() -> None:
    assert Timeout().total is None
    assert Timeout(5).total is None  # a bare number sets the four phases
    assert Timeout(None).total is None
    assert repr(Timeout()) == "Timeout(connect=5.0, read=30.0, write=30.0, pool=10.0)"


def test_total_construction_forms() -> None:
    timeout = Timeout(total=20)
    assert timeout.total == 20.0
    assert timeout.as_tuple() == (5.0, 30.0, 30.0, 10.0)  # the phases keep their defaults
    assert repr(timeout) == "Timeout(connect=5.0, read=30.0, write=30.0, pool=10.0, total=20.0)"
    assert Timeout(2, total=9).as_tuple() == (2.0, 2.0, 2.0, 2.0)
    assert Timeout(2, total=9).total == 9.0
    only_total = Timeout(None, total=1.5)
    assert only_total.as_tuple() == (None, None, None, None) and only_total.total == 1.5
    # A copy keeps the total; a keyword replaces or removes it.
    assert Timeout(timeout).total == 20.0
    assert Timeout(timeout, read=1).total == 20.0
    assert Timeout(timeout, total=3).total == 3.0
    assert Timeout(timeout, total=None).total is None


def test_total_takes_part_in_equality_and_hashing() -> None:
    assert Timeout(total=2) == Timeout(total=2)
    assert Timeout(total=2) != Timeout()
    assert Timeout(total=2) != Timeout(total=3)
    assert hash(Timeout(total=2)) == hash(Timeout(total=2))
    assert len({Timeout(), Timeout(total=2), Timeout(total=3)}) == 3


@pytest.mark.parametrize("bad", [0, -1, float("inf"), float("nan")])
def test_total_must_be_a_positive_number(bad: float) -> None:
    with pytest.raises(ValueError, match="total timeout must be a positive"):
        Timeout(total=bad)


def test_total_rejects_other_types() -> None:
    with pytest.raises(TypeError, match="total timeout must be a number"):
        Timeout(total="soon")  # type: ignore[arg-type]


def test_total_timeout_is_a_timeout_error() -> None:
    assert issubclass(TotalTimeout, nextreq.TimeoutException)
    assert issubclass(TotalTimeout, nextreq.TransportError)
    assert issubclass(TotalTimeout, TimeoutError)


# -- one exchange -------------------------------------------------------------


def test_slow_response_runs_into_the_total(server: LiveServer) -> None:
    errors: list[BaseException] = []
    with nextreq.Client(base_url=server.url, on_error=lambda _, exc: errors.append(exc)) as client:
        watch = Stopwatch()
        with pytest.raises(TotalTimeout) as info:
            client.get(SLOW, timeout=Timeout(total=0.3))
        assert 0.25 <= watch.elapsed < 1.5
        assert "total timeout of 0.300s" in str(info.value)
        assert info.value.request is not None and info.value.request.url.path == SLOW
        assert errors == [info.value]
        # The connection that was given up is not handed to the next request.
        assert client.get("/json").status_code == 200


def test_total_can_be_a_client_default(server: LiveServer) -> None:
    with nextreq.Client(base_url=server.url, timeout=Timeout(total=0.3)) as client:
        assert client.timeout is not None and client.timeout.total == 0.3
        with pytest.raises(TotalTimeout):
            client.get(SLOW)
        # A timeout given with the request replaces the client's as a whole.
        assert client.get("/delay/0.5", timeout=5).status_code == 200


def test_total_covers_the_body(server: LiveServer) -> None:
    # The headers and the first chunk arrive at once; the rest never does.
    with nextreq.Client(base_url=server.url) as client:
        watch = Stopwatch()
        with pytest.raises(TotalTimeout):
            client.get("/slow-body?stall=3", timeout=Timeout(total=0.4))
        assert watch.elapsed < 1.5


def test_a_phase_timeout_still_applies_first(server: LiveServer) -> None:
    with nextreq.Client(base_url=server.url) as client, pytest.raises(nextreq.ReadTimeout):
        client.get(SLOW, timeout=Timeout(read=0.2, total=2))


# -- streamed bodies and downloads --------------------------------------------


def test_the_headers_of_a_streamed_response_count(server: LiveServer) -> None:
    with (
        nextreq.Client(base_url=server.url) as client,
        pytest.raises(TotalTimeout),
        client.stream("GET", SLOW, timeout=Timeout(total=0.3)),
    ):
        pass


def test_a_streamed_body_counts(server: LiveServer) -> None:
    with nextreq.Client(base_url=server.url) as client:
        watch = Stopwatch()
        # The server sends a first chunk and then nothing for three seconds.
        with client.stream("GET", "/slow-body?stall=3", timeout=Timeout(total=0.5)) as response:
            chunks = response.iter_bytes()
            assert next(chunks) == b"first chunk"
            with pytest.raises(TotalTimeout) as info:
                next(chunks)
        assert 0.4 <= watch.elapsed < 2
        assert "total timeout of 0.500s" in str(info.value)
        assert isinstance(info.value, nextreq.TimeoutException)


def test_reading_a_streamed_body_in_one_go_counts(server: LiveServer) -> None:
    with nextreq.Client(base_url=server.url) as client:
        watch = Stopwatch()
        with (
            client.stream("GET", "/slow-body?stall=3", timeout=Timeout(total=0.5)) as response,
            pytest.raises(TotalTimeout),
        ):
            response.read()
        assert watch.elapsed < 2


def test_a_long_stream_ends_when_the_time_is_up(server: LiveServer) -> None:
    with nextreq.Client(base_url=server.url) as client:
        watch = Stopwatch()
        seen = 0
        # 400 chunks, 5 ms apart: two seconds, of which the call allows 0.5.
        with (
            client.stream("GET", "/stream/400", timeout=Timeout(total=0.5)) as response,
            pytest.raises(TotalTimeout),
        ):
            for _ in response.iter_bytes():
                seen += 1
        assert seen > 0  # what arrived in time was handed out
        assert watch.elapsed < 1.5


def test_server_sent_events_count(server: LiveServer) -> None:
    with nextreq.Client(base_url=server.url) as client:
        events = []
        with (
            client.stream(
                "GET", "/sse?count=50&delay=0.1", timeout=Timeout(total=0.55)
            ) as response,
            pytest.raises(TotalTimeout),
        ):
            for event in response.iter_sse():
                events.append(event.id)
        assert events[:3] == ["0", "1", "2"]
        assert len(events) < 20


def test_a_stream_that_is_done_in_time_is_not_touched(server: LiveServer) -> None:
    with (
        nextreq.Client(base_url=server.url) as client,
        client.stream("GET", "/stream/5", timeout=Timeout(total=5)) as response,
    ):
        assert b"".join(response.iter_bytes()) == b"chunk-0;chunk-1;chunk-2;chunk-3;chunk-4;"


def test_a_caller_that_waits_too_long_before_reading_is_out_of_time(server: LiveServer) -> None:
    with (
        nextreq.Client(base_url=server.url) as client,
        client.stream("GET", "/stream/3", timeout=Timeout(total=0.4)) as response,
    ):
        time.sleep(0.6)  # the clock of the call keeps running while the caller waits
        with pytest.raises(TotalTimeout):
            response.read()


def test_a_download_counts_as_one_call(server: LiveServer, tmp_path: Any) -> None:
    target = tmp_path / "file.bin"
    with nextreq.Client(base_url=server.url) as client:
        watch = Stopwatch()
        with pytest.raises(TotalTimeout):
            client.download("/slow-body?stall=3", target, timeout=Timeout(total=0.5))
        assert 0.4 <= watch.elapsed < 2
        assert not target.exists()


def test_a_download_does_not_pause_longer_than_the_time_left(
    server: LiveServer, tmp_path: Any
) -> None:
    # Every connection is cut after 1000 bytes. The pauses before picking the
    # download up again are 0.4 s and 0.8 s; the second one no longer fits.
    policy = RetryPolicy(max_attempts=8, backoff_factor=0.4, jitter=False)
    with nextreq.Client(base_url=server.url, retries=policy) as client:
        watch = Stopwatch()
        with pytest.raises(nextreq.TransportError) as info:
            client.download(
                "/file?size=50000&drop_after=1000&drops=99&key=pause",
                tmp_path / "file.bin",
                timeout=Timeout(total=1.2),
            )
        assert not isinstance(info.value, TotalTimeout)  # the real failure is reported
        assert watch.elapsed < 1.2
        assert len(server.file_requests) == 2


def broken_then_slow(calls: list[float]) -> Any:
    """A handler whose first body breaks after half a second and whose second
    body takes 0.6 s to arrive."""

    def first() -> Iterator[bytes]:
        yield b"a" * 10
        time.sleep(0.5)
        raise nextreq.ReadError("connection lost")

    def second() -> Iterator[bytes]:
        for _ in range(6):
            time.sleep(0.1)
            yield b"b" * 10

    def handler(request: Request) -> Response:
        calls.append(time.perf_counter())
        headers = {"etag": '"v1"'}
        return Response(200, headers=headers, stream=first() if len(calls) == 1 else second())

    return handler


def test_picking_a_download_up_again_does_not_restart_the_clock(tmp_path: Any) -> None:
    calls: list[float] = []
    policy = RetryPolicy(max_attempts=3, backoff_factor=0, jitter=False)
    transport = MockTransport(broken_then_slow(calls))
    with nextreq.Client(transport=transport, retries=policy) as client:
        watch = Stopwatch()
        # 0.5 s for the first try and 0.6 s for the second are more than 0.8 s.
        with pytest.raises(TotalTimeout):
            client.download(
                "https://files.example.com/a", tmp_path / "a", timeout=Timeout(total=0.8)
            )
        assert 0.75 <= watch.elapsed < 2
        assert len(calls) == 2


def test_a_transport_body_is_checked_between_its_pieces() -> None:
    def body() -> Iterator[bytes]:
        for n in range(20):
            time.sleep(0.05)
            yield b"%d;" % n

    transport = MockTransport(lambda request: Response(200, stream=body()))
    with nextreq.Client(transport=transport) as client:
        seen = []
        watch = Stopwatch()
        with (
            client.stream(
                "GET", "https://api.example.com/", timeout=Timeout(total=0.3)
            ) as response,
            pytest.raises(TotalTimeout) as info,
        ):
            seen.extend(response.iter_bytes())
        assert 0 < len(seen) < 10
        assert watch.elapsed < 1.5
        assert info.value.request is response.request
        # Read in one go inside the call, the body is bounded in the same way.
        with pytest.raises(TotalTimeout):
            client.get("https://api.example.com/", timeout=Timeout(total=0.3))


def test_waiting_for_a_connection_counts(server: LiveServer) -> None:
    with nextreq.Client(base_url=server.url, max_connections=1) as client:
        busy = threading.Thread(target=lambda: client.get("/delay/1.5"))
        busy.start()
        try:
            time.sleep(0.2)  # the only connection slot is taken now
            watch = Stopwatch()
            with pytest.raises(TotalTimeout):
                client.get("/json", timeout=Timeout(total=0.3))
            assert watch.elapsed < 1.2
        finally:
            busy.join()


def test_slow_upload_runs_into_the_total(server: LiveServer) -> None:
    def body() -> Iterator[bytes]:
        for _ in range(20):
            time.sleep(0.1)
            yield b"x" * 1024

    with nextreq.Client(base_url=server.url) as client:
        watch = Stopwatch()
        with pytest.raises(TotalTimeout):
            client.post("/echo", content=body(), timeout=Timeout(total=0.35))
        assert watch.elapsed < 1.5


def test_the_total_starts_again_with_every_call(server: LiveServer) -> None:
    with nextreq.Client(base_url=server.url) as client:
        request = client.build_request("GET", "/delay/0.4", timeout=Timeout(total=0.7))
        # Sent twice, the same request gets the whole time twice.
        assert client.send(request).status_code == 200
        assert client.send(request).status_code == 200


# -- redirects, retries and auth share one budget ---------------------------------


def test_redirects_share_the_total(server: LiveServer) -> None:
    chain = hop(0.4, hop(0.4, hop(0.4, "/echo")))
    with nextreq.Client(base_url=server.url) as client:
        # Each hop alone is quick enough; together they are not.
        watch = Stopwatch()
        with pytest.raises(TotalTimeout):
            client.get(chain, timeout=Timeout(total=0.7))
        assert 0.65 <= watch.elapsed < 2
        assert server.request_count == 2  # it ran out during the second hop
        assert client.get(chain, timeout=Timeout(total=5)).status_code == 200


def test_no_retry_is_started_that_cannot_finish_its_wait(server: LiveServer) -> None:
    policy = RetryPolicy(max_attempts=8, backoff_factor=0.4, jitter=False)  # 0.4 s, 0.8 s, ...
    with nextreq.Client(base_url=server.url, retries=policy) as client:
        watch = Stopwatch()
        response = client.get("/flaky/total?fail=99", timeout=Timeout(total=1))
        # 503, 0.4 s, 503 - and the 0.8 s that would follow no longer fit.
        assert response.status_code == 503 and response.retry_count == 1
        assert response.json() == {"attempt": 2}
        assert watch.elapsed < 1
        assert server.flaky["total"] == 2


def test_the_real_error_is_raised_when_time_for_retries_runs_out(server: LiveServer) -> None:
    # The server drops the connection, which fails at once on every platform.
    # (A refused connection is not suitable: Windows retries for about 2 seconds
    # before reporting it, which is longer than the total used here.)
    policy = RetryPolicy(max_attempts=8, backoff_factor=0.4, jitter=False)
    with nextreq.Client(base_url=server.url, retries=policy) as client:
        watch = Stopwatch()
        with pytest.raises(nextreq.TransportError) as info:
            client.get("/drop", timeout=Timeout(total=1))
        # Dropped, 0.4 s, dropped - and the 0.8 s that would follow no longer fit.
        assert isinstance(info.value, (nextreq.RemoteProtocolError, nextreq.ReadError))
        assert watch.elapsed < 1
        assert info.value.retry_count == 1  # type: ignore[attr-defined]
        assert server.request_count == 2


def test_retry_after_longer_than_the_time_left_is_not_waited_for(server: LiveServer) -> None:
    with nextreq.Client(base_url=server.url, retries=3) as client:
        watch = Stopwatch()
        response = client.get("/status/503?retry_after=30", timeout=Timeout(total=1))
        assert response.status_code == 503 and response.retry_count == 0
        assert watch.elapsed < 0.5


def test_a_slow_attempt_is_not_retried_after_the_total(server: LiveServer) -> None:
    with nextreq.Client(base_url=server.url, retries=3) as client:
        watch = Stopwatch()
        with pytest.raises(TotalTimeout) as info:
            client.get(SLOW, timeout=Timeout(total=0.3))
        assert watch.elapsed < 1.5
        assert info.value.retry_count == 0  # type: ignore[attr-defined]
        assert server.request_count == 1


def test_retries_succeed_within_the_total(server: LiveServer) -> None:
    policy = RetryPolicy(max_attempts=3, backoff_factor=0.05, jitter=False)
    with nextreq.Client(base_url=server.url, retries=policy) as client:
        response = client.get("/flaky/fits?fail=2", timeout=Timeout(total=5))
        assert response.status_code == 200 and response.retry_count == 2


def test_requests_of_an_auth_flow_share_the_total(server: LiveServer) -> None:
    class SlowToken(nextreq.Auth):
        def auth_flow(self, request: Request) -> Generator[Request, Response, None]:
            token = yield Request("GET", f"{server.url}/delay/0.3")
            request.headers["authorization"] = f"Bearer {token.json()['delayed']}"
            yield request

    with nextreq.Client(base_url=server.url, auth=SlowToken()) as client:
        assert client.get("/delay/0.3", timeout=Timeout(total=5)).status_code == 200
        watch = Stopwatch()
        with pytest.raises(TotalTimeout) as info:
            client.get("/delay/0.5", timeout=Timeout(total=0.6))
        assert 0.55 <= watch.elapsed < 2
        assert info.value.request is not None and info.value.request.url.path == "/delay/0.5"


# -- rate limits, the cache and transports ----------------------------------------


def test_reserve_within_books_nothing_when_the_wait_is_too_long() -> None:
    limit = RateLimit(1, per=10)
    assert limit.reserve() == 0.0
    assert limit._reserve_within(0.5) is None
    assert limit._reserve_within(0.5) is None
    # Nothing was booked: the next slot is still the one 10 seconds away.
    wait = limit._reserve_within(30)
    assert wait is not None and 9 < wait <= 10
    after = limit.reserve()
    assert 19 < after <= 20


def test_rate_limit_wait_longer_than_the_total_fails_at_once() -> None:
    mock = MockTransport()
    mock.get("/").respond(200)
    limit = RateLimit(1, per=30)
    with nextreq.Client(transport=mock, rate_limit=limit) as client:
        client.get("https://api.example.com/")
        watch = Stopwatch()
        with pytest.raises(TotalTimeout) as info:
            client.get("https://api.example.com/", timeout=Timeout(total=0.5))
        assert watch.elapsed < 0.3  # it did not wait for the half second
        assert info.value.request is not None
        assert len(mock.calls) == 1


def test_rate_limit_wait_within_the_total_is_made() -> None:
    mock = MockTransport()
    mock.get("/").respond(200)
    with nextreq.Client(transport=mock, rate_limit=RateLimit(1, per=0.2)) as client:
        client.get("https://api.example.com/")
        watch = Stopwatch()
        assert client.get("https://api.example.com/", timeout=Timeout(total=5)).status_code == 200
        assert watch.elapsed >= 0.15


def test_stale_response_stands_in_when_the_total_runs_out(server: LiveServer) -> None:
    cache = Cache(stale_if_error=60)
    with nextreq.Client(base_url=server.url, cache=cache) as client:
        fresh = client.get("/document?max_age=0")
        assert not fresh.from_cache
        server.document_delay = 3.0
        stale = client.get("/document?max_age=0", timeout=Timeout(total=0.3))
        assert stale.from_cache and stale.json() == fresh.json()
    # Without a stored response the timeout is what the caller gets.
    with nextreq.Client(base_url=server.url, cache=Cache(stale_if_error=60)) as client:
        with pytest.raises(TotalTimeout):
            client.get("/document?max_age=0", timeout=Timeout(total=0.3))


def test_transport_is_checked_before_each_exchange() -> None:
    calls: list[str] = []

    def handler(request: Request) -> Response:
        calls.append(request.url.path)
        time.sleep(0.3)
        if request.url.path == "/start":
            return Response(302, headers={"location": "/target"})
        return Response(200, text="done")

    with nextreq.Client(transport=MockTransport(handler)) as client:
        # A transport is not interrupted, so a single slow exchange completes ...
        late = client.get("https://api.example.com/target", timeout=Timeout(total=0.1))
        assert late.text == "done"
        calls.clear()
        # ... but nothing more is sent once the time is up.
        with pytest.raises(TotalTimeout) as info:
            client.get("https://api.example.com/start", timeout=Timeout(total=0.1))
        assert calls == ["/start"]
        assert info.value.request is not None and info.value.request.url.path == "/target"


def test_cassette_replay_takes_no_time_from_the_total(server: LiveServer, tmp_path: Any) -> None:
    path = tmp_path / "slow.json"
    with nextreq.Client(base_url=server.url, cassette=path) as client:
        client.get("/delay/0.4")
    with nextreq.Client(base_url=server.url, cassette=path) as client:
        replayed = client.get("/delay/0.4", timeout=Timeout(total=0.1))
        assert replayed.from_cassette and replayed.json() == {"delayed": 0.4}


# -- async ------------------------------------------------------------------------


async def test_async_slow_response_runs_into_the_total(server: LiveServer) -> None:
    errors: list[BaseException] = []
    async with nextreq.AsyncClient(
        base_url=server.url, on_error=lambda _, exc: errors.append(exc)
    ) as client:
        watch = Stopwatch()
        with pytest.raises(TotalTimeout) as info:
            await client.get(SLOW, timeout=Timeout(total=0.3))
        assert 0.25 <= watch.elapsed < 1.5
        assert "total timeout of 0.300s" in str(info.value)
        assert info.value.request is not None
        assert errors == [info.value]
        assert (await client.get("/json")).status_code == 200


async def test_async_total_covers_the_body(server: LiveServer) -> None:
    async with nextreq.AsyncClient(base_url=server.url) as client:
        watch = Stopwatch()
        with pytest.raises(TotalTimeout):
            await client.get("/slow-body?stall=3", timeout=Timeout(total=0.4))
        assert watch.elapsed < 1.5


async def test_async_headers_of_a_streamed_response_count(server: LiveServer) -> None:
    async with nextreq.AsyncClient(base_url=server.url) as client:
        with pytest.raises(TotalTimeout):
            async with client.stream("GET", SLOW, timeout=Timeout(total=0.3)):
                pass


async def test_async_streamed_body_counts(server: LiveServer) -> None:
    async with nextreq.AsyncClient(base_url=server.url) as client:
        watch = Stopwatch()
        timeout = Timeout(total=0.5)
        async with client.stream("GET", "/slow-body?stall=3", timeout=timeout) as response:
            chunks = response.aiter_bytes()
            assert await chunks.__anext__() == b"first chunk"
            with pytest.raises(TotalTimeout) as info:
                await chunks.__anext__()
        assert 0.4 <= watch.elapsed < 2
        assert "total timeout of 0.500s" in str(info.value)


async def test_async_reading_a_streamed_body_in_one_go_counts(server: LiveServer) -> None:
    async with nextreq.AsyncClient(base_url=server.url) as client:
        watch = Stopwatch()
        timeout = Timeout(total=0.5)
        async with client.stream("GET", "/slow-body?stall=3", timeout=timeout) as response:
            with pytest.raises(TotalTimeout):
                await response.aread()
        assert watch.elapsed < 2


async def test_async_server_sent_events_count(server: LiveServer) -> None:
    async with nextreq.AsyncClient(base_url=server.url) as client:
        events = []
        timeout = Timeout(total=0.55)
        async with client.stream("GET", "/sse?count=50&delay=0.1", timeout=timeout) as response:
            with pytest.raises(TotalTimeout):
                async for event in response.aiter_sse():
                    events.append(event.id)
        assert events[:3] == ["0", "1", "2"]
        assert len(events) < 20


async def test_async_download_counts_as_one_call(server: LiveServer, tmp_path: Any) -> None:
    target = tmp_path / "file.bin"
    async with nextreq.AsyncClient(base_url=server.url) as client:
        watch = Stopwatch()
        with pytest.raises(TotalTimeout):
            await client.download("/slow-body?stall=3", target, timeout=Timeout(total=0.5))
        assert 0.4 <= watch.elapsed < 2
        assert not target.exists()
        # A download that is done in time is complete.
        done = await client.download("/file?size=40000", target, timeout=Timeout(total=5))
        assert done.read_bytes() == server.file_bytes(40000)


async def test_async_download_does_not_pause_longer_than_the_time_left(
    server: LiveServer, tmp_path: Any
) -> None:
    policy = RetryPolicy(max_attempts=8, backoff_factor=0.4, jitter=False)
    async with nextreq.AsyncClient(base_url=server.url, retries=policy) as client:
        watch = Stopwatch()
        with pytest.raises(nextreq.TransportError) as info:
            await client.download(
                "/file?size=50000&drop_after=1000&drops=99&key=apause",
                tmp_path / "file.bin",
                timeout=Timeout(total=1.2),
            )
        assert not isinstance(info.value, TotalTimeout)
        assert watch.elapsed < 1.2
        assert len(server.file_requests) == 2


async def test_async_transport_body_is_checked_between_its_pieces() -> None:
    async def body() -> Any:
        for n in range(20):
            await asyncio.sleep(0.05)
            yield b"%d;" % n

    async def handler(request: Request) -> Response:
        return Response(200, stream=body())

    async with nextreq.AsyncClient(transport=MockTransport(handler)) as client:
        seen = []
        timeout = Timeout(total=0.3)
        async with client.stream("GET", "https://api.example.com/", timeout=timeout) as response:
            with pytest.raises(TotalTimeout):
                async for chunk in response.aiter_bytes():
                    seen.append(chunk)
        assert 0 < len(seen) < 10


async def test_async_waiting_for_a_connection_counts(server: LiveServer) -> None:
    async with nextreq.AsyncClient(base_url=server.url, max_connections=1) as client:
        busy = asyncio.ensure_future(client.get("/delay/1.5"))
        await asyncio.sleep(0.2)
        watch = Stopwatch()
        with pytest.raises(TotalTimeout):
            await client.get("/json", timeout=Timeout(total=0.3))
        assert watch.elapsed < 1.2
        assert (await busy).status_code == 200


async def test_async_slow_upload_runs_into_the_total(server: LiveServer) -> None:
    async def body() -> Any:
        for _ in range(20):
            await asyncio.sleep(0.1)
            yield b"x" * 1024

    async with nextreq.AsyncClient(base_url=server.url) as client:
        watch = Stopwatch()
        with pytest.raises(TotalTimeout):
            await client.post("/echo", content=body(), timeout=Timeout(total=0.35))
        assert watch.elapsed < 1.5


async def test_async_redirects_share_the_total(server: LiveServer) -> None:
    chain = hop(0.4, hop(0.4, hop(0.4, "/echo")))
    async with nextreq.AsyncClient(base_url=server.url) as client:
        watch = Stopwatch()
        with pytest.raises(TotalTimeout):
            await client.get(chain, timeout=Timeout(total=0.7))
        assert 0.65 <= watch.elapsed < 2
        assert (await client.get(chain, timeout=Timeout(total=5))).status_code == 200


async def test_async_no_retry_is_started_that_cannot_finish_its_wait(server: LiveServer) -> None:
    policy = RetryPolicy(max_attempts=8, backoff_factor=0.4, jitter=False)
    async with nextreq.AsyncClient(base_url=server.url, retries=policy) as client:
        watch = Stopwatch()
        response = await client.get("/flaky/atotal?fail=99", timeout=Timeout(total=1))
        assert response.status_code == 503 and response.retry_count == 1
        assert watch.elapsed < 1
        assert server.flaky["atotal"] == 2


async def test_async_real_error_is_raised_when_time_for_retries_runs_out(
    server: LiveServer,
) -> None:
    policy = RetryPolicy(max_attempts=8, backoff_factor=0.4, jitter=False)
    async with nextreq.AsyncClient(base_url=server.url, retries=policy) as client:
        with pytest.raises(nextreq.TransportError) as info:
            await client.get("/drop", timeout=Timeout(total=1))
        assert isinstance(info.value, (nextreq.RemoteProtocolError, nextreq.ReadError))
        assert info.value.retry_count == 1  # type: ignore[attr-defined]
        assert server.request_count == 2


async def test_async_requests_of_an_auth_flow_share_the_total(server: LiveServer) -> None:
    class SlowToken(nextreq.Auth):
        def auth_flow(self, request: Request) -> Generator[Request, Response, None]:
            yield Request("GET", f"{server.url}/delay/0.3")
            yield request

    async with nextreq.AsyncClient(base_url=server.url, auth=SlowToken()) as client:
        with pytest.raises(TotalTimeout):
            await client.get("/delay/0.5", timeout=Timeout(total=0.6))


async def test_async_rate_limit_wait_longer_than_the_total_fails_at_once() -> None:
    mock = MockTransport()
    mock.get("/").respond(200)
    async with nextreq.AsyncClient(transport=mock, rate_limit=RateLimit(1, per=30)) as client:
        await client.get("https://api.example.com/")
        watch = Stopwatch()
        with pytest.raises(TotalTimeout):
            await client.get("https://api.example.com/", timeout=Timeout(total=0.5))
        assert watch.elapsed < 0.3
        assert len(mock.calls) == 1


async def test_async_stale_response_stands_in_when_the_total_runs_out(
    server: LiveServer,
) -> None:
    async with nextreq.AsyncClient(base_url=server.url, cache=Cache(stale_if_error=60)) as client:
        fresh = await client.get("/document?max_age=0")
        server.document_delay = 3.0
        stale = await client.get("/document?max_age=0", timeout=Timeout(total=0.3))
        assert stale.from_cache and stale.json() == fresh.json()


async def test_gather_gives_every_request_its_own_total(server: LiveServer) -> None:
    timeout = Timeout(total=0.7)
    async with nextreq.AsyncClient(base_url=server.url, timeout=timeout) as client:
        # Two at a time: the last two end after the total of the first two has passed.
        requests = [client.build_request("GET", "/delay/0.4") for _ in range(4)]
        responses = await client.gather(requests, max_concurrency=2)
        assert [response.status_code for response in responses] == [200] * 4
        results = await client.gather(["/delay/0.1", SLOW], return_exceptions=True)
        assert isinstance(results[0], Response) and isinstance(results[1], TotalTimeout)


async def test_cancelling_a_call_with_a_total_frees_the_connection(server: LiveServer) -> None:
    async with nextreq.AsyncClient(base_url=server.url, max_connections=1) as client:
        task = asyncio.ensure_future(client.get(SLOW, timeout=Timeout(total=2)))
        await asyncio.sleep(0.2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert (await client.get("/json", timeout=Timeout(total=1))).status_code == 200
