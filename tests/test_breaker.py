"""The circuit breaker: ``CircuitBreaker`` and the ``circuit_breaker=`` client option."""

from __future__ import annotations

import asyncio
import threading
from typing import Any

import pytest

import nextreq
from nextreq import (
    Cache,
    CircuitBreaker,
    CircuitOpen,
    MockTransport,
    RateLimit,
    Request,
    Response,
    Timeout,
)

from .conftest import LiveServer

API = "https://api.example.com"


class Clock:
    """A clock that only moves when it is told to."""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class Host:
    """A fake host: answers with ``status``, or raises ``fail``."""

    def __init__(self) -> None:
        self.status = 200
        self.fail: BaseException | None = None
        self.calls = 0
        self._lock = threading.Lock()

    def __call__(self, request: Request) -> Response:
        with self._lock:  # some tests call it from several threads at once
            self.calls += 1
        if self.fail is not None:
            raise self.fail
        return Response(self.status, text="ok")


def breaker_with(clock: Clock, failures: int = 3, **options: Any) -> CircuitBreaker:
    breaker = CircuitBreaker(failures, reset_after=30, **options)
    breaker._clock = clock
    return breaker


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def host() -> Host:
    return Host()


def client_for(host: Host, breaker: CircuitBreaker | bool, **options: Any) -> nextreq.Client:
    return nextreq.Client(
        base_url=API, transport=MockTransport(host), circuit_breaker=breaker, **options
    )


# -- configuration ------------------------------------------------------------


def test_defaults_and_repr() -> None:
    breaker = CircuitBreaker()
    assert (breaker.failures, breaker.reset_after) == (5, 30.0)
    assert breaker.statuses == frozenset({500, 502, 503, 504})
    assert repr(breaker) == "CircuitBreaker(failures=5, reset_after=30)"
    assert repr(CircuitBreaker(2, reset_after=0.5)) == "CircuitBreaker(failures=2, reset_after=0.5)"
    assert breaker.state(API) == "closed"


@pytest.mark.parametrize(
    "options",
    [
        {"failures": 0},
        {"failures": -1},
        {"failures": 2.5},
        {"failures": True},
        {"reset_after": 0},
        {"reset_after": -5},
        {"reset_after": float("inf")},
        {"reset_after": float("nan")},
    ],
)
def test_rejects_bad_numbers(options: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        CircuitBreaker(**options)


def test_statuses_must_be_a_collection() -> None:
    with pytest.raises(TypeError):
        CircuitBreaker(statuses=503)  # type: ignore[arg-type]
    assert CircuitBreaker(statuses=[429, "503"]).statuses == frozenset({429, 503})  # type: ignore[list-item]


def test_client_option_forms(host: Host) -> None:
    with client_for(host, True) as client:
        assert isinstance(client.circuit_breaker, CircuitBreaker)
        assert client.circuit_breaker.failures == 5
    breaker = CircuitBreaker(2)
    with client_for(host, breaker) as client:
        assert client.circuit_breaker is breaker
    with nextreq.Client() as client:
        assert client.circuit_breaker is None
    with nextreq.Client(circuit_breaker=False) as client:
        assert client.circuit_breaker is None
    with pytest.raises(TypeError, match="circuit_breaker must be True or a CircuitBreaker"):
        nextreq.Client(circuit_breaker=5)  # type: ignore[arg-type]


def test_circuit_open_is_a_transport_error() -> None:
    assert issubclass(CircuitOpen, nextreq.TransportError)
    error = CircuitOpen("refused", origin=API, retry_after=2.5)
    assert (error.origin, error.retry_after, error.request) == (API, 2.5, None)


# -- opening ------------------------------------------------------------------


def test_opens_after_failures_in_a_row(host: Host, clock: Clock) -> None:
    breaker = breaker_with(clock)
    host.status = 503
    with client_for(host, breaker) as client:
        for _ in range(3):
            assert client.get("/a").status_code == 503  # a response is still handed out
        assert breaker.state(API) == "open"
        clock.advance(10)
        with pytest.raises(CircuitOpen) as info:
            client.get("/a")
    assert host.calls == 3  # the fourth request was not sent
    error = info.value
    assert error.origin == API and error.retry_after == pytest.approx(20)
    assert error.request is not None and error.request.url.path == "/a"
    assert str(error) == (
        "the circuit for https://api.example.com is open after 3 failures in a row; "
        "the host is tried again in 20.0s"
    )


def test_errors_without_a_response_count(host: Host, clock: Clock) -> None:
    breaker = breaker_with(clock)
    with client_for(host, breaker) as client:
        for failure in (
            nextreq.ConnectError("refused"),
            nextreq.ReadTimeout("slow"),
            nextreq.RemoteProtocolError("garbage"),
        ):
            host.fail = failure
            with pytest.raises(type(failure)):
                client.get("/")
        with pytest.raises(CircuitOpen):
            client.get("/")
    assert host.calls == 3


def test_a_success_starts_the_count_again(host: Host, clock: Clock) -> None:
    breaker = breaker_with(clock)
    with client_for(host, breaker) as client:
        for status in (503, 503, 200, 503, 503, 404, 500, 502):
            host.status = status
            assert client.get("/").status_code == status
            assert breaker.state(API) == "closed"
        host.status = 504
        client.get("/")
        assert breaker.state(API) == "open"
    assert host.calls == 9


@pytest.mark.parametrize(
    "failure",
    [
        nextreq.PoolTimeout("no free connection"),
        nextreq.LocalProtocolError("bad header"),
        nextreq.UnsupportedProtocol("ftp"),
        ValueError("a bug in a transport"),
    ],
)
def test_failures_on_this_side_do_not_count(
    host: Host, clock: Clock, failure: BaseException
) -> None:
    breaker = breaker_with(clock, failures=1)
    host.fail = failure
    with client_for(host, breaker) as client:
        for _ in range(3):
            with pytest.raises(type(failure)):
                client.get("/")
        assert breaker.state(API) == "closed"
    assert host.calls == 3


def test_only_the_listed_statuses_count(host: Host, clock: Clock) -> None:
    breaker = breaker_with(clock, failures=1)
    with client_for(host, breaker) as client:
        for status in (400, 401, 404, 429, 501):
            host.status = status
            client.get("/")
        assert breaker.state(API) == "closed"
    custom = breaker_with(clock, failures=1, statuses={429})
    with client_for(host, custom) as client:
        host.status = 503
        client.get("/")
        assert custom.state(API) == "closed"
        host.status = 429
        client.get("/")
        assert custom.state(API) == "open"
    none = breaker_with(clock, failures=1, statuses=())
    with client_for(host, none) as client:
        host.status = 503
        client.get("/")
        assert none.state(API) == "closed"


def test_streamed_response_counts_by_its_status(host: Host, clock: Clock) -> None:
    breaker = breaker_with(clock, failures=1)
    host.status = 503
    with client_for(host, breaker) as client:
        with client.stream("GET", "/") as response:
            assert response.status_code == 503
        assert breaker.state(API) == "open"


def test_nothing_is_kept_for_hosts_that_work(host: Host, clock: Clock) -> None:
    breaker = breaker_with(clock)
    with client_for(host, breaker) as client:
        for n in range(50):
            client.get(f"https://host-{n}.example.com/")
        assert breaker._circuits == {}
        host.status = 503
        client.get("https://host-1.example.com/")
        assert len(breaker._circuits) == 1
        host.status = 200
        client.get("https://host-1.example.com/")
        assert breaker._circuits == {}


# -- trying the host again --------------------------------------------------------


def test_one_request_tries_the_host_and_closes_the_circuit(host: Host, clock: Clock) -> None:
    changes: list[tuple[str, str]] = []
    breaker = breaker_with(clock, on_change=lambda origin, state: changes.append((origin, state)))
    host.status = 503
    with client_for(host, breaker) as client:
        for _ in range(3):
            client.get("/")
        clock.advance(29.9)
        assert breaker.state(API) == "open"
        with pytest.raises(CircuitOpen):
            client.get("/")
        clock.advance(0.2)
        assert breaker.state(API) == "half-open"
        host.status = 200
        assert client.get("/").status_code == 200
        assert breaker.state(API) == "closed"
        # Closed for good: the old failures are forgotten.
        host.status = 503
        client.get("/")
        client.get("/")
        assert breaker.state(API) == "closed"
    assert changes == [(API, "open"), (API, "half-open"), (API, "closed")]


def test_a_failed_trial_opens_the_circuit_again(host: Host, clock: Clock) -> None:
    changes: list[str] = []
    breaker = breaker_with(clock, on_change=lambda _, state: changes.append(state))
    host.status = 503
    with client_for(host, breaker) as client:
        for _ in range(3):
            client.get("/")
        clock.advance(31)
        assert client.get("/").status_code == 503  # the trial: one request, and it fails
        assert breaker.state(API) == "open"
        with pytest.raises(CircuitOpen) as info:
            client.get("/")
        assert info.value.retry_after == pytest.approx(30)  # the whole wait again
        clock.advance(31)
        host.fail = nextreq.ConnectError("still down")
        with pytest.raises(nextreq.ConnectError):
            client.get("/")
        assert breaker.state(API) == "open"
    assert host.calls == 5
    assert changes == ["open", "half-open", "open", "half-open", "open"]


def test_only_one_request_tries_at_a_time(clock: Clock) -> None:
    breaker = breaker_with(clock, failures=1)
    started = threading.Event()
    release = threading.Event()
    down = [True]

    def handler(request: Request) -> Response:
        if down[0]:
            return Response(503)
        started.set()
        assert release.wait(5)
        return Response(200)

    with nextreq.Client(
        base_url=API, transport=MockTransport(handler), circuit_breaker=breaker
    ) as client:
        client.get("/")
        down[0] = False
        clock.advance(31)
        results: list[int] = []
        trial = threading.Thread(target=lambda: results.append(client.get("/").status_code))
        trial.start()
        try:
            assert started.wait(5)
            with pytest.raises(CircuitOpen) as info:
                client.get("/")
            assert info.value.retry_after == 0.0
            assert "half-open: another request is trying the host" in str(info.value)
        finally:
            release.set()
            trial.join()
        assert results == [200]
        assert breaker.state(API) == "closed"
        assert client.get("/").status_code == 200


def test_a_trial_without_a_verdict_lets_the_next_request_try(host: Host, clock: Clock) -> None:
    breaker = breaker_with(clock, failures=1)
    host.status = 503
    with client_for(host, breaker) as client:
        client.get("/")
        clock.advance(31)
        host.fail = nextreq.LocalProtocolError("says nothing about the host")
        with pytest.raises(nextreq.LocalProtocolError):
            client.get("/")
        assert breaker.state(API) == "half-open"
        host.fail = None
        host.status = 200
        assert client.get("/").status_code == 200  # not refused: the trial was given back
        assert breaker.state(API) == "closed"


def test_a_late_success_does_not_close_an_open_circuit(clock: Clock) -> None:
    breaker = breaker_with(clock, failures=1)
    request = Request("GET", f"{API}/")
    early = breaker._enter(request)  # sent while the circuit was closed
    breaker._settle(request, breaker._enter(request), True)
    assert breaker.state(API) == "open"
    breaker._settle(request, early, False)
    assert breaker.state(API) == "open"  # only the trial decides
    breaker._settle(request, early, True)
    assert breaker.state(API) == "open"


# -- scope ------------------------------------------------------------------------


def test_every_origin_has_its_own_circuit(clock: Clock) -> None:
    breaker = breaker_with(clock, failures=1)

    def handler(request: Request) -> Response:
        return Response(503 if request.url.host == "down.example.com" else 200)

    with nextreq.Client(transport=MockTransport(handler), circuit_breaker=breaker) as client:
        client.get("https://down.example.com/")
        with pytest.raises(CircuitOpen) as info:
            client.get("https://down.example.com/other?x=1")
        assert info.value.origin == "https://down.example.com"
        assert client.get("https://up.example.com/").status_code == 200
        # Another scheme or port is another origin.
        assert breaker.state("http://down.example.com/") == "closed"
        assert breaker.state("https://down.example.com:8443/") == "closed"
        assert breaker.state("https://down.example.com:443/any/path") == "open"
        client.get("https://down.example.com:8443/")
        with pytest.raises(CircuitOpen) as info:
            client.get("https://down.example.com:8443/")
        assert info.value.origin == "https://down.example.com:8443"


def test_clients_share_a_breaker(host: Host, clock: Clock) -> None:
    breaker = breaker_with(clock, failures=2)
    host.status = 503
    with client_for(host, breaker) as first, client_for(host, breaker) as second:
        first.get("/")
        second.get("/")
        with pytest.raises(CircuitOpen):
            first.get("/")
        with pytest.raises(CircuitOpen):
            second.get("/")


def test_reset_closes_circuits(host: Host, clock: Clock) -> None:
    changes: list[tuple[str, str]] = []
    breaker = breaker_with(
        clock, failures=1, on_change=lambda origin, state: changes.append((origin, state))
    )
    host.status = 503
    with client_for(host, breaker) as client:
        client.get("https://a.example.com/")
        client.get("https://b.example.com/")
        breaker.reset("https://a.example.com/some/path")
        assert breaker.state("https://a.example.com") == "closed"
        assert breaker.state("https://b.example.com") == "open"
        assert client.get("https://a.example.com/").status_code == 503  # sent again
        breaker.reset()
        assert breaker.state("https://a.example.com") == "closed"
        assert breaker.state("https://b.example.com") == "closed"
        breaker.reset()  # nothing left to close
    assert changes == [
        ("https://a.example.com", "open"),
        ("https://b.example.com", "open"),
        ("https://a.example.com", "closed"),
        ("https://a.example.com", "open"),
        ("https://b.example.com", "closed"),  # in the order in which they opened
        ("https://a.example.com", "closed"),
    ]


# -- with the rest of the client ----------------------------------------------------


def test_every_retry_counts_and_an_open_circuit_ends_them(host: Host, clock: Clock) -> None:
    breaker = breaker_with(clock)
    host.status = 503
    policy = nextreq.RetryPolicy(max_attempts=8, backoff_factor=0.001, jitter=False)
    with client_for(host, breaker, retries=policy) as client:
        with pytest.raises(CircuitOpen) as info:
            client.get("/")
    assert host.calls == 3
    assert info.value.retry_count == 3  # type: ignore[attr-defined]


@pytest.mark.parametrize("options", [{}, {"rate_limit": 100}, {"cache": True}])
def test_hooks_see_a_refused_request(host: Host, clock: Clock, options: dict[str, Any]) -> None:
    seen: list[str] = []
    errors: list[BaseException] = []
    breaker = breaker_with(clock, failures=1)
    host.status = 503
    with client_for(
        host,
        breaker,
        on_request=lambda request: seen.append(request.url.path),
        on_error=lambda _, exc: errors.append(exc),
        **options,
    ) as client:
        client.get("/a")
        with pytest.raises(CircuitOpen):
            client.get("/b")
    assert seen == ["/a", "/b"]
    assert len(errors) == 1 and isinstance(errors[0], CircuitOpen)


@pytest.mark.parametrize("options", [{}, {"cache": True}], ids=["plain", "cached"])
def test_a_refused_request_takes_no_rate_limit_slot(
    host: Host, clock: Clock, options: dict[str, Any]
) -> None:
    breaker = breaker_with(clock, failures=1)
    request = Request("GET", f"{API}/")
    breaker._settle(request, breaker._enter(request), True)  # the circuit is open
    limit = RateLimit(1, per=3600)
    limit.reserve()  # the only slot of the hour is gone
    slot = limit._slot
    with (
        client_for(host, breaker, rate_limit=limit, timeout=Timeout(total=1), **options) as client,
        pytest.raises(CircuitOpen),  # not TotalTimeout: the breaker is asked first
    ):
        client.get("/")
    assert limit._slot == slot
    assert host.calls == 0


def test_stale_response_stands_in_for_an_open_circuit(host: Host, clock: Clock) -> None:
    breaker = breaker_with(clock, failures=1)

    def handler(request: Request) -> Response:
        host.calls += 1
        if host.status != 200:
            return Response(host.status)
        headers = {"cache-control": "max-age=0", "etag": '"v1"'}
        return Response(200, headers=headers, text="last good answer")

    with nextreq.Client(
        base_url=API,
        transport=MockTransport(handler),
        circuit_breaker=breaker,
        cache=Cache(stale_if_error=3600),
    ) as client:
        assert client.get("/doc").text == "last good answer"
        host.status = 503
        first = client.get("/doc")  # the 503 opens the circuit; the stored response stands in
        assert first.from_cache and first.text == "last good answer"
        assert breaker.state(API) == "open"
        second = client.get("/doc")  # refused by the breaker, and answered all the same
        assert second.from_cache and second.text == "last good answer"
        assert host.calls == 2
        with pytest.raises(CircuitOpen):
            client.get("/never-stored")


def test_fresh_cache_answer_passes_an_open_circuit(clock: Clock) -> None:
    breaker = breaker_with(clock, failures=1)

    def handler(request: Request) -> Response:
        if request.url.path == "/fresh":
            return Response(200, headers={"cache-control": "max-age=600"}, text="fresh")
        return Response(503)

    with nextreq.Client(
        base_url=API, transport=MockTransport(handler), circuit_breaker=breaker, cache=True
    ) as client:
        client.get("/fresh")
        client.get("/down")
        assert breaker.state(API) == "open"
        assert client.get("/fresh").from_cache  # no request, so nothing to refuse


def test_cassette_replay_passes_the_breaker(server: LiveServer, tmp_path: Any) -> None:
    path = tmp_path / "status.json"
    with nextreq.Client(base_url=server.url, cassette=path) as client:
        client.get("/status/503")
        client.get("/status/503")
    breaker = CircuitBreaker(1)
    with nextreq.Client(base_url=server.url, cassette=path, circuit_breaker=breaker) as client:
        assert client.get("/status/503").from_cassette
        assert client.get("/status/503").from_cassette  # replays are not counted
        assert breaker.state(server.url) == "closed"


# -- against a real server ----------------------------------------------------------


def test_refused_connections_open_the_circuit(unused_port: int) -> None:
    breaker = CircuitBreaker(2, reset_after=60)
    url = f"http://127.0.0.1:{unused_port}/"
    with nextreq.Client(circuit_breaker=breaker) as client:
        for _ in range(2):
            with pytest.raises(nextreq.ConnectError):
                client.get(url)
        with pytest.raises(CircuitOpen) as info:
            client.get(url)
        assert info.value.origin == f"http://127.0.0.1:{unused_port}"
        assert 0 < info.value.retry_after <= 60


def test_server_errors_and_timeouts_open_the_circuit(server: LiveServer) -> None:
    breaker = CircuitBreaker(2, reset_after=1)
    with nextreq.Client(base_url=server.url, circuit_breaker=breaker) as client:
        assert client.get("/status/503").status_code == 503
        with pytest.raises(nextreq.TotalTimeout):
            client.get("/delay/3", timeout=Timeout(total=0.2))
        with pytest.raises(CircuitOpen):
            client.get("/json")
        assert server.request_count == 2
        threading.Event().wait(1.1)
        assert breaker.state(server.url) == "half-open"
        assert client.get("/json").status_code == 200
        assert breaker.state(server.url) == "closed"


# -- async --------------------------------------------------------------------------


def async_client_for(host: Host, breaker: CircuitBreaker, **options: Any) -> nextreq.AsyncClient:
    return nextreq.AsyncClient(
        base_url=API, transport=MockTransport(host), circuit_breaker=breaker, **options
    )


async def test_async_opens_and_closes(host: Host, clock: Clock) -> None:
    changes: list[str] = []
    breaker = breaker_with(clock, on_change=lambda _, state: changes.append(state))
    host.status = 503
    async with async_client_for(host, breaker) as client:
        assert client.circuit_breaker is breaker
        for _ in range(3):
            assert (await client.get("/")).status_code == 503
        with pytest.raises(CircuitOpen) as info:
            await client.get("/")
        assert info.value.request is not None and info.value.retry_after == pytest.approx(30)
        clock.advance(31)
        host.status = 200
        assert (await client.get("/")).status_code == 200
    assert host.calls == 4
    assert changes == ["open", "half-open", "closed"]


async def test_async_errors_count_and_others_do_not(host: Host, clock: Clock) -> None:
    breaker = breaker_with(clock, failures=2)
    async with async_client_for(host, breaker) as client:
        host.fail = nextreq.LocalProtocolError("bad header")
        for _ in range(3):
            with pytest.raises(nextreq.LocalProtocolError):
                await client.get("/")
        assert breaker.state(API) == "closed"
        host.fail = nextreq.ConnectError("refused")
        for _ in range(2):
            with pytest.raises(nextreq.ConnectError):
                await client.get("/")
        with pytest.raises(CircuitOpen):
            await client.get("/")


async def test_async_cancelled_trial_lets_the_next_request_try(clock: Clock) -> None:
    breaker = breaker_with(clock, failures=1)
    started = asyncio.Event()
    mode = ["down"]

    async def handler(request: Request) -> Response:
        if mode[0] == "down":
            return Response(503)
        if mode[0] == "hang":
            started.set()
            await asyncio.sleep(30)
        return Response(200)

    async with nextreq.AsyncClient(
        base_url=API, transport=MockTransport(handler), circuit_breaker=breaker
    ) as client:
        await client.get("/")
        clock.advance(31)
        mode[0] = "hang"
        trial = asyncio.ensure_future(client.get("/"))
        await started.wait()
        with pytest.raises(CircuitOpen):
            await client.get("/")  # the trial is in flight
        trial.cancel()
        with pytest.raises(asyncio.CancelledError):
            await trial
        assert breaker.state(API) == "half-open"
        mode[0] = "up"
        assert (await client.get("/")).status_code == 200  # the trial was given back
        assert breaker.state(API) == "closed"


async def test_async_gather_reports_refused_requests(host: Host, clock: Clock) -> None:
    breaker = breaker_with(clock, failures=2)
    host.status = 503
    async with async_client_for(host, breaker) as client:
        results = await client.gather(
            ["/1", "/2", "/3", "/4"], max_concurrency=1, return_exceptions=True
        )
    assert [getattr(result, "status_code", None) for result in results[:2]] == [503, 503]
    assert all(isinstance(result, CircuitOpen) for result in results[2:])
    assert host.calls == 2


async def test_async_real_server(server: LiveServer, unused_port: int) -> None:
    breaker = CircuitBreaker(2, reset_after=60)
    async with nextreq.AsyncClient(circuit_breaker=breaker) as client:
        dead = f"http://127.0.0.1:{unused_port}/"
        for _ in range(2):
            with pytest.raises(nextreq.ConnectError):
                await client.get(dead)
        with pytest.raises(CircuitOpen):
            await client.get(dead)
        # The live server has a circuit of its own.
        assert (await client.get(f"{server.url}/json")).status_code == 200
        assert (await client.get(f"{server.url}/status/503")).status_code == 503
        assert (await client.get(f"{server.url}/status/503")).status_code == 503
        with pytest.raises(CircuitOpen):
            await client.get(f"{server.url}/json")


def test_threads_share_a_breaker_safely(clock: Clock) -> None:
    breaker = breaker_with(clock, failures=10_000)
    lock = threading.Lock()
    calls = [0]

    def handler(request: Request) -> Response:
        with lock:
            calls[0] += 1
            n = calls[0]
        return Response(503 if n % 2 else 200)

    with nextreq.Client(
        base_url=API, transport=MockTransport(handler), circuit_breaker=breaker
    ) as client:

        def work() -> None:
            for _ in range(200):
                client.get("/")

        threads = [threading.Thread(target=work) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
    assert calls[0] == 1600
    assert breaker.state(API) == "closed"


# -- failure rate ---------------------------------------------------------------


def rated(clock: Clock, **options: Any) -> CircuitBreaker:
    """A breaker that opens at half the requests of a minute, once ten have ended."""
    settings: dict[str, Any] = {"failure_rate": 0.5, "window": 60, "min_requests": 10}
    settings.update(options)
    return breaker_with(clock, failures=100, **settings)


def send(client: nextreq.Client, host: Host, pattern: str) -> None:
    """One request per letter: ``f`` is answered 503, anything else 200."""
    for letter in pattern:
        host.status = 503 if letter == "f" else 200
        client.get("/")


def test_failure_rate_defaults_and_repr() -> None:
    plain = CircuitBreaker()
    assert (plain.failure_rate, plain.window, plain.min_requests) == (None, 60.0, 20)
    watched = CircuitBreaker(failure_rate=0.25, window=30, min_requests=4)
    assert (watched.failure_rate, watched.window, watched.min_requests) == (0.25, 30.0, 4)
    assert repr(watched) == "CircuitBreaker(failures=5, reset_after=30, failure_rate=0.25)"


@pytest.mark.parametrize(
    "options",
    [
        {"failure_rate": 0},
        {"failure_rate": 1.5},
        {"failure_rate": -0.1},
        {"failure_rate": True},
        {"failure_rate": float("nan")},
        {"window": 0},
        {"window": float("inf")},
        {"min_requests": 0},
        {"min_requests": 2.5},
    ],
)
def test_failure_rate_rejects_bad_numbers(options: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        CircuitBreaker(**options)


def test_a_host_that_fails_every_other_time_opens_its_circuit(host: Host, clock: Clock) -> None:
    changes: list[tuple[str, str]] = []
    breaker = rated(clock, on_change=lambda origin, state: changes.append((origin, state)))
    with client_for(host, breaker) as client:
        # Never two failures in a row, so the count alone would not notice.
        send(client, host, "sfsfsfsfs")
        assert breaker.state(API) == "closed"  # nine requests: too few to judge
        send(client, host, "f")  # the tenth: five of ten failed
        assert breaker.state(API) == "open"
        with pytest.raises(CircuitOpen) as info:
            client.get("/")
        assert "5 of 10 requests failed in the last 60s" in str(info.value)
        assert info.value.retry_after == pytest.approx(30)
    assert host.calls == 10
    assert changes == [(API, "open")]


def test_below_the_rate_the_circuit_stays_closed(host: Host, clock: Clock) -> None:
    breaker = rated(clock)
    with client_for(host, breaker) as client:
        send(client, host, "sssfsssfsssfsssfsssf")  # a quarter fails
        assert breaker.state(API) == "closed"
    assert host.calls == 20


def test_the_rate_is_not_judged_on_a_few_requests(host: Host, clock: Clock) -> None:
    breaker = rated(clock)
    with client_for(host, breaker) as client:
        send(client, host, "fffffffff")  # nine failures, nothing else
        assert breaker.state(API) == "closed"
        send(client, host, "f")
        assert breaker.state(API) == "open"


def test_a_success_does_not_open_a_circuit(host: Host, clock: Clock) -> None:
    breaker = rated(clock)
    with client_for(host, breaker) as client:
        send(client, host, "fffffssss")  # 5 of 9
        send(client, host, "s")  # the tenth ends well: the rate is judged on a failure
        assert breaker.state(API) == "closed"
        send(client, host, "f")  # 6 of 11
        assert breaker.state(API) == "open"


def test_old_requests_leave_the_window(host: Host, clock: Clock) -> None:
    breaker = rated(clock)
    with client_for(host, breaker) as client:
        send(client, host, "fffffffff")  # nine failures ...
        clock.advance(61)  # ... that are older than the window by now
        send(client, host, "sssssssssf")
        assert breaker.state(API) == "closed"  # 1 of 10, not 10 of 19
        clock.advance(30)  # half a window later the ten are still counted
        send(client, host, "ffffffff")  # 9 of 18
        assert breaker.state(API) == "open"


def test_the_count_in_a_row_still_applies(host: Host, clock: Clock) -> None:
    breaker = breaker_with(clock, failures=3, failure_rate=0.9, min_requests=50)
    with client_for(host, breaker) as client:
        send(client, host, "sssfff")
        with pytest.raises(CircuitOpen, match="3 failures in a row"):
            client.get("/")


def test_a_circuit_opened_by_the_rate_closes_like_any_other(host: Host, clock: Clock) -> None:
    breaker = rated(clock)
    with client_for(host, breaker) as client:
        send(client, host, "ffffffffff")
        assert breaker.state(API) == "open"
        clock.advance(30)
        assert breaker.state(API) == "half-open"
        send(client, host, "s")  # the trial
        assert breaker.state(API) == "closed"
        # The failures from before are forgotten: it takes ten new requests.
        send(client, host, "fffffffff")
        assert breaker.state(API) == "closed"
        send(client, host, "f")
        assert breaker.state(API) == "open"
        # A trial that fails opens it again for another `reset_after`.
        clock.advance(30)
        send(client, host, "f")
        with pytest.raises(CircuitOpen):
            client.get("/")


def test_each_host_has_its_own_rate(clock: Clock) -> None:
    def handler(request: Request) -> Response:
        return Response(503 if request.url.host == "bad.example.com" else 200)

    breaker = rated(clock)
    with nextreq.Client(transport=MockTransport(handler), circuit_breaker=breaker) as client:
        for _ in range(10):
            client.get("https://bad.example.com/")
            client.get("https://good.example.com/")
    assert breaker.state("https://bad.example.com") == "open"
    assert breaker.state("https://good.example.com") == "closed"


def test_hosts_that_are_doing_well_are_not_kept_for_ever(clock: Clock) -> None:
    breaker = rated(clock)
    with nextreq.Client(
        transport=MockTransport(lambda request: Response(200)), circuit_breaker=breaker
    ) as client:
        for number in range(1500):
            client.get(f"https://host-{number}.example.com/")
            if number % 100 == 0:
                clock.advance(61)
        assert len(breaker._circuits) <= 1024 + 100


def test_without_a_rate_nothing_is_kept_for_hosts_that_work(host: Host, clock: Clock) -> None:
    breaker = breaker_with(clock)
    with client_for(host, breaker) as client:
        send(client, host, "ssfss")
    assert breaker._circuits == {}


def test_failure_rate_is_shared_between_threads(host: Host) -> None:
    breaker = CircuitBreaker(failures=10_000, failure_rate=0.5, window=60, min_requests=50)
    host.status = 503
    refused = []
    with client_for(host, breaker) as client:

        def work() -> None:
            for _ in range(50):
                try:
                    client.get("/")
                except CircuitOpen:
                    refused.append(1)

        threads = [threading.Thread(target=work) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
    assert breaker.state(API) == "open"
    # It opened at the fiftieth failure; a few requests were already past the gate.
    assert 50 <= host.calls <= 58
    assert len(refused) == 400 - host.calls


async def test_async_failure_rate(clock: Clock) -> None:
    calls = 0

    async def handler(request: Request) -> Response:
        nonlocal calls
        calls += 1
        return Response(503 if calls % 2 else 200)

    breaker = rated(clock)
    async with nextreq.AsyncClient(
        base_url=API, transport=MockTransport(handler), circuit_breaker=breaker
    ) as client:
        for _ in range(10):
            await client.get("/")
        assert breaker.state(API) == "closed"  # 5 of 10, and the tenth ended well
        await client.get("/")  # a failure: 6 of 11
        assert breaker.state(API) == "open"
        with pytest.raises(CircuitOpen, match="6 of 11 requests failed"):
            await client.get("/")
    assert calls == 11
