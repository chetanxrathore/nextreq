"""The HTTP cache: ``Cache`` and the ``cache=`` client option."""

from __future__ import annotations

import os
import socket
import sqlite3
import stat
import sys
import threading
import time
from collections.abc import Iterator
from email.utils import formatdate
from pathlib import Path
from typing import Any

import pytest

import nextreq
from nextreq import Cache, MockTransport, RateLimit, Request, Response
from nextreq.cache import _directives, _http_date

from .conftest import LiveServer

DOC = "https://api.example.com/doc"


class Clock:
    """The time the cache and the fake server see."""

    def __init__(self) -> None:
        self.now = 1_800_000_000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class Origin:
    """A fake server: one document, with the caching headers a test sets."""

    def __init__(self, clock: Clock) -> None:
        self.clock = clock
        self.seen: list[dict[str, str]] = []
        self.methods: list[str] = []
        self.status = 200
        self.headers: dict[str, str] = {"cache-control": "max-age=60"}
        self.body = "one"
        self.fail: BaseException | None = None
        self.unsafe = Response(200)

    def __call__(self, request: Request) -> Response:
        self.seen.append(dict(request.headers))
        self.methods.append(request.method)
        if self.fail is not None:
            raise type(self.fail)(*self.fail.args)
        if request.method not in ("GET", "HEAD"):
            return self.unsafe
        headers = {"date": formatdate(self.clock.now, usegmt=True), **self.headers}
        etag = headers.get("etag")
        modified = headers.get("last-modified")
        if (etag and request.headers.get("if-none-match") == etag) or (
            modified and request.headers.get("if-modified-since") == modified
        ):
            return Response(304, headers=headers)
        body = "" if request.method == "HEAD" else self.body
        return Response(self.status, headers=headers, text=body)

    @property
    def calls(self) -> int:
        return len(self.seen)


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def origin(clock: Clock) -> Origin:
    return Origin(clock)


@pytest.fixture(params=["memory", "file"])
def cache(request: pytest.FixtureRequest, tmp_path: Path, clock: Clock) -> Iterator[Cache]:
    """A cache of each kind, running on the test's clock."""
    made = Cache(tmp_path / "http.db") if request.param == "file" else Cache()
    made._clock = clock
    yield made
    made.close()


def client_for(origin: Origin, cache: Cache | bool | None, **options: Any) -> nextreq.Client:
    return nextreq.Client(transport=MockTransport(origin), cache=cache, **options)


def timed(clock: Clock, **options: Any) -> Cache:
    made = Cache(**options)
    made._clock = clock
    return made


# -- freshness ----------------------------------------------------------------


def test_fresh_response_is_reused(origin: Origin, cache: Cache, clock: Clock) -> None:
    with client_for(origin, cache) as client:
        first = client.get(DOC)
        clock.advance(30)
        second = client.get(DOC)
    assert origin.calls == 1
    assert (first.from_cache, second.from_cache) == (False, True)
    assert second.status_code == 200
    assert second.text == "one"
    assert second.headers["age"] == "30"
    assert second.headers["content-type"] == first.headers["content-type"]
    assert second.request is not None and str(second.request.url) == DOC
    assert (cache.hits, cache.misses, cache.revalidations) == (1, 1, 0)
    assert len(cache) == 1 and cache.size > 0


def test_without_a_cache_nothing_is_reused(origin: Origin) -> None:
    with client_for(origin, None) as client:
        assert client.cache is None
        assert [client.get(DOC).from_cache for _ in range(2)] == [False, False]
    assert origin.calls == 2


def test_stale_response_is_checked_and_confirmed(
    origin: Origin, cache: Cache, clock: Clock
) -> None:
    origin.headers["etag"] = '"v1"'
    with client_for(origin, cache) as client:
        client.get(DOC)
        clock.advance(61)
        origin.headers["x-revision"] = "2"
        confirmed = client.get(DOC)
        # The 304 renewed the lifetime, so the next request needs no check.
        clock.advance(30)
        reused = client.get(DOC)
    assert origin.calls == 2
    assert origin.seen[1]["if-none-match"] == '"v1"'
    assert confirmed.from_cache and confirmed.status_code == 200
    assert confirmed.text == "one"
    # Headers of the 304 replace the stored ones.
    assert confirmed.headers["x-revision"] == "2"
    assert confirmed.headers["age"] == "0"
    # The validator was the cache's, and is gone from the caller's request.
    assert confirmed.request is not None
    assert "if-none-match" not in confirmed.request.headers
    assert reused.from_cache and reused.headers["x-revision"] == "2"
    assert (cache.hits, cache.misses, cache.revalidations) == (1, 1, 1)


def test_stale_response_is_replaced_when_it_changed(
    origin: Origin, cache: Cache, clock: Clock
) -> None:
    origin.headers["etag"] = '"v1"'
    with client_for(origin, cache) as client:
        client.get(DOC)
        clock.advance(61)
        origin.headers["etag"] = '"v2"'
        origin.body = "two"
        changed = client.get(DOC)
        again = client.get(DOC)
    assert not changed.from_cache and changed.text == "two"
    assert again.from_cache and again.text == "two"
    assert origin.calls == 2
    assert len(cache) == 1


def test_last_modified_is_used_as_validator(origin: Origin, cache: Cache, clock: Clock) -> None:
    modified = formatdate(clock.now - 86400, usegmt=True)
    origin.headers = {"cache-control": "max-age=10", "last-modified": modified}
    with client_for(origin, cache) as client:
        client.get(DOC)
        clock.advance(11)
        response = client.get(DOC)
    assert response.from_cache
    assert origin.seen[1]["if-modified-since"] == modified
    assert "if-none-match" not in origin.seen[1]


def test_stale_response_without_validator_is_fetched_again(
    origin: Origin, cache: Cache, clock: Clock
) -> None:
    with client_for(origin, cache) as client:
        client.get(DOC)
        clock.advance(61)
        response = client.get(DOC)
    assert not response.from_cache
    assert "if-none-match" not in origin.seen[1]
    assert origin.calls == 2


def test_expires_header_sets_the_lifetime(origin: Origin, cache: Cache, clock: Clock) -> None:
    origin.headers = {"expires": formatdate(clock.now + 100, usegmt=True)}
    with client_for(origin, cache) as client:
        client.get(DOC)
        clock.advance(99)
        assert client.get(DOC).from_cache
        clock.advance(2)
        origin.headers = {"expires": "0"}  # not a date: already expired
        assert not client.get(DOC).from_cache
        assert not client.get(DOC).from_cache
    assert origin.calls == 3


def test_max_age_wins_over_expires(origin: Origin, cache: Cache, clock: Clock) -> None:
    origin.headers = {
        "cache-control": "max-age=10",
        "expires": formatdate(clock.now + 1000, usegmt=True),
    }
    with client_for(origin, cache) as client:
        client.get(DOC)
        clock.advance(11)
        assert not client.get(DOC).from_cache


def test_age_header_counts_towards_the_lifetime(origin: Origin, cache: Cache, clock: Clock) -> None:
    origin.headers = {"cache-control": "max-age=60", "age": "50"}
    with client_for(origin, cache) as client:
        client.get(DOC)
        clock.advance(5)
        assert client.get(DOC).headers["age"] == "55"
        clock.advance(6)
        assert not client.get(DOC).from_cache


def test_heuristic_lifetime_from_last_modified(origin: Origin, clock: Clock) -> None:
    origin.headers = {"last-modified": formatdate(clock.now - 1000, usegmt=True)}
    cache = timed(clock, heuristic=True)
    with client_for(origin, cache) as client:
        client.get(DOC)
        clock.advance(99)  # a tenth of the 1000 seconds since it changed
        assert client.get(DOC).from_cache
        assert origin.calls == 1
        clock.advance(2)
        assert client.get(DOC).from_cache  # confirmed with a 304
        assert origin.calls == 2

    strict = timed(clock)  # the default: only what the server states
    with client_for(origin, strict) as client:
        client.get(DOC)
        client.get(DOC)
    assert strict.hits == 0 and strict.revalidations == 1


def test_heuristic_lifetime_is_at_most_a_day(origin: Origin, clock: Clock) -> None:
    origin.headers = {"last-modified": formatdate(clock.now - 86400 * 365, usegmt=True)}
    cache = timed(clock, heuristic=True)
    with client_for(origin, cache) as client:
        client.get(DOC)
        clock.advance(86399)
        client.get(DOC)
        assert cache.hits == 1
        clock.advance(2)
        client.get(DOC)
        assert cache.revalidations == 1


def test_default_ttl_applies_when_the_response_is_silent(origin: Origin, clock: Clock) -> None:
    origin.headers = {}
    cache = timed(clock, default_ttl=300)
    with client_for(origin, cache) as client:
        client.get(DOC)
        clock.advance(299)
        assert client.get(DOC).from_cache
        clock.advance(2)
        assert not client.get(DOC).from_cache
        # What the response says about itself still wins.
        origin.headers = {"cache-control": "max-age=0"}
        clock.advance(400)
        client.get(DOC)
        assert not client.get(DOC).from_cache
        origin.headers = {"cache-control": "no-store"}
        client.get(DOC)
        assert not client.get(DOC).from_cache


def test_silent_response_is_not_stored_by_default(origin: Origin, cache: Cache) -> None:
    origin.headers = {}
    with client_for(origin, cache) as client:
        client.get(DOC)
        client.get(DOC)
    assert origin.calls == 2
    assert len(cache) == 0


# -- what the response forbids ------------------------------------------------


def test_no_store_response_is_not_stored(origin: Origin, cache: Cache) -> None:
    origin.headers = {"cache-control": "no-store, max-age=60", "etag": '"v1"'}
    with client_for(origin, cache) as client:
        client.get(DOC)
        assert not client.get(DOC).from_cache
    assert len(cache) == 0


def test_no_store_response_removes_the_stored_one(
    origin: Origin, cache: Cache, clock: Clock
) -> None:
    with client_for(origin, cache) as client:
        client.get(DOC)
        clock.advance(61)
        origin.headers = {"cache-control": "no-store"}
        client.get(DOC)
    assert len(cache) == 0


def test_no_cache_response_is_checked_every_time(origin: Origin, cache: Cache) -> None:
    origin.headers = {"cache-control": "no-cache, max-age=60", "etag": '"v1"'}
    with client_for(origin, cache) as client:
        client.get(DOC)
        responses = [client.get(DOC) for _ in range(2)]
    assert all(response.from_cache for response in responses)
    assert origin.calls == 3
    assert cache.revalidations == 2 and cache.hits == 0


def test_vary_star_is_not_stored(origin: Origin, cache: Cache) -> None:
    origin.headers["vary"] = "*"
    with client_for(origin, cache) as client:
        client.get(DOC)
        client.get(DOC)
    assert origin.calls == 2


@pytest.mark.parametrize(
    ("status", "headers", "stored"),
    [
        (200, {"cache-control": "max-age=60"}, True),
        (404, {"cache-control": "max-age=60"}, True),
        (410, {"cache-control": "max-age=60"}, True),
        (301, {"cache-control": "max-age=60"}, True),
        (500, {"cache-control": "max-age=60"}, False),
        (403, {"cache-control": "max-age=60"}, False),
        (206, {"cache-control": "max-age=60"}, False),
        # A temporary redirect is stored only if it states its own lifetime.
        (302, {"cache-control": "max-age=60"}, True),
        (307, {"expires": "Fri, 01 Jan 2100 00:00:00 GMT"}, True),
        (302, {"etag": '"v1"'}, False),
    ],
)
def test_which_statuses_are_stored(
    status: int, headers: dict[str, str], stored: bool, origin: Origin, clock: Clock
) -> None:
    origin.status = status
    origin.headers = headers
    cache = timed(clock)
    with client_for(origin, cache, follow_redirects=False) as client:
        client.get(DOC)
        assert client.get(DOC).from_cache is stored
        assert client.get(DOC).status_code == status
    assert len(cache) == (1 if stored else 0)


def test_cached_redirect_is_followed_without_asking(clock: Clock) -> None:
    calls: list[str] = []

    def handler(request: Request) -> Response:
        calls.append(request.url.path)
        date = formatdate(clock.now, usegmt=True)
        if request.url.path == "/old":
            return Response(301, headers={"location": "/new", "date": date})
        return Response(headers={"cache-control": "max-age=60", "date": date}, text="moved")

    cache = timed(clock, default_ttl=3600)
    with nextreq.Client(transport=MockTransport(handler), cache=cache) as client:
        first = client.get("https://api.example.com/old")
        second = client.get("https://api.example.com/old")
    assert calls == ["/old", "/new"]
    assert second.text == first.text == "moved"
    assert second.from_cache and second.history[0].from_cache
    assert second.url.path == "/new"


# -- what the request asks for ------------------------------------------------


def test_request_no_cache_checks_a_fresh_response(origin: Origin, cache: Cache) -> None:
    origin.headers["etag"] = '"v1"'
    with client_for(origin, cache) as client:
        client.get(DOC)
        checked = client.get(DOC, headers={"Cache-Control": "no-cache"})
        legacy = client.get(DOC, headers={"Pragma": "no-cache"})
    assert origin.calls == 3
    assert origin.seen[1]["if-none-match"] == '"v1"'
    assert checked.from_cache and legacy.from_cache
    assert cache.revalidations == 2


def test_request_no_store_leaves_the_cache_out(origin: Origin, cache: Cache) -> None:
    with client_for(origin, cache) as client:
        client.get(DOC, headers={"Cache-Control": "no-store"})
        assert len(cache) == 0
        client.get(DOC)
        bypass = client.get(DOC, headers={"Cache-Control": "no-store"})
    assert not bypass.from_cache
    assert origin.calls == 3
    assert len(cache) == 1  # the stored response is left alone


def test_request_max_age_min_fresh_and_max_stale(
    origin: Origin, cache: Cache, clock: Clock
) -> None:
    def asked(value: str) -> bool:
        before = origin.calls
        response = client.get(DOC, headers={"Cache-Control": value})
        return response.from_cache and origin.calls == before

    origin.headers = {"cache-control": "max-age=60", "etag": '"v1"'}
    with client_for(origin, cache) as client:
        client.get(DOC)
        clock.advance(30)
        assert asked("max-age=40")
        assert not asked("max-age=10")  # checked with the server: lifetime renewed
        clock.advance(40)
        assert asked("min-fresh=10")
        assert not asked("min-fresh=30")
        clock.advance(70)  # ten seconds past its lifetime
        assert asked("max-stale=30")
        assert asked("max-stale")
        assert not asked("max-stale=5")


def test_max_stale_does_not_override_must_revalidate(
    origin: Origin, cache: Cache, clock: Clock
) -> None:
    origin.headers = {"cache-control": "max-age=60, must-revalidate", "etag": '"v1"'}
    with client_for(origin, cache) as client:
        client.get(DOC)
        clock.advance(70)
        client.get(DOC, headers={"Cache-Control": "max-stale"})
    assert origin.calls == 2


def test_only_if_cached(origin: Origin, cache: Cache, clock: Clock) -> None:
    only = {"Cache-Control": "only-if-cached"}
    with client_for(origin, cache) as client:
        missing = client.get(DOC, headers=only)
        assert missing.status_code == 504 and not missing.from_cache
        assert origin.calls == 0
        client.get(DOC)
        assert client.get(DOC, headers=only).text == "one"
        clock.advance(61)
        assert client.get(DOC, headers=only).status_code == 504
    assert origin.calls == 1


@pytest.mark.parametrize(
    "headers",
    [
        {"Range": "bytes=0-9"},
        {"If-None-Match": '"mine"'},
        {"If-Modified-Since": "Fri, 01 Jan 2100 00:00:00 GMT"},
        {"If-Range": '"mine"'},
    ],
)
def test_requests_that_validate_themselves_bypass_the_cache(
    headers: dict[str, str], origin: Origin, cache: Cache
) -> None:
    with client_for(origin, cache) as client:
        client.get(DOC)
        assert not client.get(DOC, headers=headers).from_cache
        assert client.get(DOC).from_cache
    assert origin.calls == 2


def test_only_get_and_head_are_stored(origin: Origin, cache: Cache) -> None:
    origin.unsafe = Response(200, headers={"cache-control": "max-age=60"}, text="posted")
    with client_for(origin, cache) as client:
        for _ in range(2):
            assert not client.post(DOC, json={"a": 1}).from_cache
        assert len(cache) == 0
        # HEAD and GET are stored separately.
        assert [client.head(DOC).from_cache for _ in range(2)] == [False, True]
        assert [client.get(DOC).from_cache for _ in range(2)] == [False, True]
        # A GET with a body is not something a URL alone identifies.
        assert not client.request("GET", DOC, content=b"query").from_cache
    assert origin.methods == ["POST", "POST", "HEAD", "GET", "GET"]
    assert len(cache) == 2


# -- Vary and credentials -----------------------------------------------------


def test_vary_keeps_one_response_per_variation(origin: Origin, cache: Cache) -> None:
    origin.headers["vary"] = "Accept-Language, Accept-Encoding"

    def language(value: str | None) -> Response:
        origin.body = f"in {value}"
        return client.get(DOC, headers={"Accept-Language": value} if value else None)

    with client_for(origin, cache) as client:
        assert not language("de").from_cache
        assert not language("fr").from_cache
        assert not language(None).from_cache
        assert language("de").text == "in de"
        assert language("fr").text == "in fr"
        assert language(None).text == "in None"
    assert origin.calls == 3
    assert len(cache) == 3


def test_variations_per_url_are_limited(origin: Origin, cache: Cache) -> None:
    origin.headers["vary"] = "X-Tenant"
    with client_for(origin, cache) as client:
        for tenant in range(12):
            client.get(DOC, headers={"X-Tenant": str(tenant)})
        assert len(cache) == 8
        assert client.get(DOC, headers={"X-Tenant": "11"}).from_cache
        assert not client.get(DOC, headers={"X-Tenant": "0"}).from_cache


def test_responses_are_kept_apart_by_authorization(origin: Origin, cache: Cache) -> None:
    def as_user(token: str | None) -> Response:
        origin.body = f"for {token}"
        return client.get(DOC, auth=nextreq.BearerAuth(token) if token else None)

    with client_for(origin, cache) as client:
        assert as_user("alice-token").text == "for alice-token"
        assert as_user("bob-token").text == "for bob-token"
        assert as_user(None).text == "for None"
        origin.body = "changed"
        assert as_user("alice-token").text == "for alice-token"
        assert as_user("bob-token").text == "for bob-token"
        assert as_user(None).text == "for None"
    assert origin.calls == 3


def test_credentials_and_cookies_are_not_written_to_the_file(
    origin: Origin, tmp_path: Path
) -> None:
    origin.headers = {
        "cache-control": "max-age=60",
        "vary": "Cookie",
        "set-cookie": "session=server-secret; Path=/",
    }
    with client_for(origin, tmp_path / "http.db") as client:
        client.get(DOC, auth=("user", "pass-secret"), cookies={"sid": "cookie-secret"})
        # The cookie the server set is sent from here on: another variation.
        client.get(DOC, auth=("user", "pass-secret"), cookies={"sid": "cookie-secret"})
        cached = client.get(DOC, auth=("user", "pass-secret"), cookies={"sid": "cookie-secret"})
        assert cached.from_cache
        # Cookies are taken from the server's answer, never from a stored one.
        assert "set-cookie" not in cached.headers
        assert client.cookies.get("session") == "server-secret"
    assert origin.calls == 2
    written = b"".join(path.read_bytes() for path in tmp_path.iterdir())
    assert b"one" in written  # the body is there
    for secret in (b"pass-secret", b"dXNlcjpwYXNzLXNlY3JldA", b"cookie-secret", b"server-secret"):
        assert secret not in written


# -- invalidation -------------------------------------------------------------


@pytest.mark.parametrize("method", ["POST", "PUT", "PATCH", "DELETE"])
def test_a_change_removes_what_is_stored_for_the_url(
    method: str, origin: Origin, cache: Cache
) -> None:
    with client_for(origin, cache) as client:
        client.get(DOC)
        client.head(DOC)
        assert len(cache) == 2
        client.request(method, DOC)
        assert len(cache) == 0
        assert not client.get(DOC).from_cache


def test_a_failed_change_removes_nothing(origin: Origin, cache: Cache) -> None:
    origin.unsafe = Response(422)
    with client_for(origin, cache) as client:
        client.get(DOC)
        client.post(DOC)
        assert client.get(DOC).from_cache


def test_a_change_also_removes_the_location_it_names(origin: Origin, cache: Cache) -> None:
    other = "https://api.example.com/items/7"
    elsewhere = "https://other.example.com/items/7"
    with client_for(origin, cache) as client:
        for url in (DOC, other, elsewhere):
            client.get(url)
        origin.unsafe = Response(201, headers={"location": "/items/7"})
        client.post("https://api.example.com/items")
        assert client.get(DOC).from_cache
        assert not client.get(other).from_cache
        # Only the same origin: another server's response says nothing here.
        origin.unsafe = Response(201, headers={"content-location": elsewhere})
        client.post("https://api.example.com/items")
        assert client.get(elsewhere).from_cache


def test_delete_and_clear(origin: Origin, cache: Cache) -> None:
    other = "https://api.example.com/other"
    with client_for(origin, cache) as client:
        client.get(DOC)
        client.get(other)
        cache.delete(nextreq.URL(DOC))
        assert not client.get(DOC).from_cache
        assert client.get(other).from_cache
        cache.clear()
        assert len(cache) == 0 and cache.size == 0
        assert not client.get(other).from_cache


# -- when the server fails ----------------------------------------------------


def test_stale_response_stands_in_for_a_failing_server(origin: Origin, clock: Clock) -> None:
    errors: list[BaseException] = []
    answers: list[Response] = []
    cache = timed(clock, stale_if_error=300)
    origin.headers["etag"] = '"v1"'
    with client_for(
        origin, cache, on_error=lambda _, exc: errors.append(exc), on_response=answers.append
    ) as client:
        client.get(DOC)
        clock.advance(100)
        origin.fail = nextreq.ConnectError("connection refused")
        down = client.get(DOC)
        assert down.from_cache and down.text == "one" and down.headers["age"] == "100"
        assert down.request is not None and "if-none-match" not in down.request.headers
        origin.fail = None
        origin.status = 503
        origin.headers = {}
        unavailable = client.get(DOC)
        assert unavailable.from_cache and unavailable.status_code == 200
        # Past the window the failure is reported as it is.
        clock.advance(300)
        assert client.get(DOC).status_code == 503
        origin.fail = nextreq.ConnectError("connection refused")
        with pytest.raises(nextreq.ConnectError):
            client.get(DOC)
    # Hooks see what happened on the wire, not the response that stood in.
    assert len(errors) == 2
    assert [answer.status_code for answer in answers] == [200, 503, 503]
    assert origin.calls == 5


def test_failures_are_reported_unless_stale_use_is_allowed(origin: Origin, clock: Clock) -> None:
    cache = timed(clock)
    with client_for(origin, cache) as client:
        client.get(DOC)
        clock.advance(61)
        origin.fail = nextreq.ReadTimeout("too slow")
        with pytest.raises(nextreq.ReadTimeout):
            client.get(DOC)
        # The request can ask for it ...
        assert client.get(DOC, headers={"Cache-Control": "stale-if-error=60"}).from_cache
        with pytest.raises(nextreq.ReadTimeout):
            client.get(DOC, headers={"Cache-Control": "stale-if-error=0"})


def test_response_directives_decide_about_stale_use(origin: Origin, clock: Clock) -> None:
    cache = timed(clock, stale_if_error=3600)
    with client_for(origin, cache) as client:
        # ... and so can the response, which also can forbid it.
        origin.headers = {"cache-control": "max-age=60, stale-if-error=30"}
        client.get(DOC)
        clock.advance(80)
        origin.fail = nextreq.ConnectError("down")
        assert client.get(DOC).from_cache
        clock.advance(20)
        with pytest.raises(nextreq.ConnectError):
            client.get(DOC)

        other = "https://api.example.com/strict"
        origin.fail = None
        origin.headers = {"cache-control": "max-age=60, must-revalidate"}
        client.get(other)
        clock.advance(61)
        origin.fail = nextreq.ConnectError("down")
        with pytest.raises(nextreq.ConnectError):
            client.get(other)


def test_retries_come_before_the_stale_response(origin: Origin, clock: Clock) -> None:
    cache = timed(clock, stale_if_error=300)
    policy = nextreq.RetryPolicy(2, backoff_factor=0)
    with client_for(origin, cache, retries=policy) as client:
        client.get(DOC)
        clock.advance(61)
        origin.fail = nextreq.ConnectError("down")
        down = client.get(DOC)
        assert down.from_cache and origin.calls == 4  # three attempts, then the stored one
        origin.fail = None
        origin.status = 503
        unavailable = client.get(DOC)
        assert unavailable.from_cache and unavailable.status_code == 200
        assert unavailable.retry_count == 2 and origin.calls == 7

        # A server that recovers during the retries gives a current answer.
        attempts = iter([nextreq.ConnectError("down"), None])

        def recover(request: Request) -> None:
            origin.fail = next(attempts, None)

        client.add_request_hook(recover)
        origin.status, origin.body = 200, "two"
        recovered = client.get(DOC)
        assert not recovered.from_cache and recovered.text == "two"


def test_stale_response_stands_in_after_a_redirect(clock: Clock) -> None:
    down = [False]

    def handler(request: Request) -> Response:
        date = formatdate(clock.now, usegmt=True)
        if request.url.path == "/start":
            return Response(302, headers={"location": "/target", "date": date})
        if down[0]:
            raise nextreq.ReadError("connection reset")
        return Response(headers={"cache-control": "max-age=60", "date": date}, text="target")

    cache = timed(clock, stale_if_error=300)
    with nextreq.Client(transport=MockTransport(handler), cache=cache) as client:
        client.get("https://api.example.com/start")
        clock.advance(61)
        down[0] = True
        response = client.get("https://api.example.com/start")
    # The stored response of the hop that failed, not of the URL that was asked for.
    assert response.from_cache and response.text == "target"
    assert response.url.path == "/target"


def test_a_bug_in_the_caller_is_never_hidden_by_a_stale_response(
    origin: Origin, clock: Clock
) -> None:
    cache = timed(clock, stale_if_error=3600)
    with client_for(origin, cache) as client:
        client.get(DOC)
        clock.advance(61)
        origin.fail = RuntimeError("not a transport failure")
        with pytest.raises(RuntimeError):
            client.get(DOC)


# -- size limits --------------------------------------------------------------


def test_bodies_over_max_entry_size_are_not_stored(origin: Origin, clock: Clock) -> None:
    cache = timed(clock, max_entry_size=100)
    with client_for(origin, cache) as client:
        origin.body = "x" * 101
        client.get(DOC)
        assert len(cache) == 0
        origin.body = "x" * 100
        client.get(DOC)
        assert len(cache) == 1


@pytest.mark.parametrize("kind", ["memory", "file"])
def test_least_recently_used_responses_are_evicted(
    kind: str, origin: Origin, clock: Clock, tmp_path: Path
) -> None:
    # Room for two of these responses, not for three.
    cache = Cache(tmp_path / "http.db" if kind == "file" else None, max_size=3000)
    cache._clock = clock
    if kind == "file":
        store: Any = cache._store
        store._touch_interval = 0.0  # record every use, not one a minute
    origin.body = "x" * 1000
    urls = [f"https://api.example.com/{name}" for name in "abc"]
    with client_for(origin, cache) as client:
        client.get(urls[0])
        client.get(urls[1])
        assert client.get(urls[0]).from_cache  # "a" is now the more recently used
        client.get(urls[2])
        assert len(cache) == 2
        assert cache.size <= 3000
        assert client.get(urls[0]).from_cache
        assert client.get(urls[2]).from_cache
        assert not client.get(urls[1]).from_cache


# -- the cache file -----------------------------------------------------------


def test_cache_file_outlives_the_client(origin: Origin, clock: Clock, tmp_path: Path) -> None:
    path = tmp_path / "nested" / "dir" / "http.db"
    for expected in (False, True, True):
        cache = timed(clock, path=path)
        with client_for(origin, cache) as client:
            assert client.get(DOC).from_cache is expected
        cache.close()
    assert origin.calls == 1
    if sys.platform != "win32":
        assert stat.S_IMODE(os.stat(path).st_mode) == 0o600


def test_two_caches_share_one_file(origin: Origin, clock: Clock, tmp_path: Path) -> None:
    path = tmp_path / "http.db"
    with timed(clock, path=path) as first, timed(clock, path=path) as second:
        with client_for(origin, first) as writer, client_for(origin, second) as reader:
            writer.get(DOC)
            assert reader.get(DOC).from_cache
            reader.post(DOC)
            assert not writer.get(DOC).from_cache


def test_cache_file_of_another_version_is_started_again(
    origin: Origin, clock: Clock, tmp_path: Path
) -> None:
    path = tmp_path / "http.db"
    with timed(clock, path=path) as cache, client_for(origin, cache) as client:
        client.get(DOC)
    db = sqlite3.connect(path)
    db.execute("PRAGMA user_version=999")
    db.close()
    with timed(clock, path=path) as cache, client_for(origin, cache) as client:
        assert len(cache) == 0
        assert not client.get(DOC).from_cache
        assert client.get(DOC).from_cache


def test_a_file_that_is_not_a_cache_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "notes.txt"
    path.write_bytes(b"these are my notes, not a cache\n" * 100)
    with pytest.raises(sqlite3.DatabaseError):
        Cache(path)
    assert path.read_bytes().startswith(b"these are my notes")


def test_a_failing_cache_file_never_fails_the_request(
    origin: Origin, clock: Clock, tmp_path: Path
) -> None:
    with timed(clock, path=tmp_path / "http.db") as cache, client_for(origin, cache) as client:
        client.get(DOC)
        # Pull the table out from under the open cache.
        db = sqlite3.connect(tmp_path / "http.db")
        db.execute("DROP TABLE entries")
        db.close()
        assert client.get(DOC).text == "one"
        assert client.post(DOC).status_code == 200
        assert len(cache) == 0
        cache.clear()
        cache.delete(DOC)
    assert origin.calls == 3


def test_cache_file_is_reopened_in_another_process(
    origin: Origin, clock: Clock, tmp_path: Path
) -> None:
    with timed(clock, path=tmp_path / "http.db") as cache, client_for(origin, cache) as client:
        client.get(DOC)
        store: Any = cache._store
        before = store._db
        store._pid = -1  # as after os.fork(): the connection belongs to the parent
        assert client.get(DOC).from_cache
        assert store._db is not before
        assert store._inherited == [before]
        before.close()


def test_one_cache_file_used_from_many_threads(origin: Origin, tmp_path: Path) -> None:
    cache = Cache(tmp_path / "http.db")
    origin.headers = {"cache-control": "max-age=3600"}
    failures: list[BaseException] = []

    def work(worker: int) -> None:
        try:
            for n in range(40):
                response = client.get(f"https://api.example.com/{(worker + n) % 10}")
                assert response.text == "one"
        except BaseException as exc:
            failures.append(exc)

    with client_for(origin, cache) as client:
        threads = [threading.Thread(target=work, args=(n,)) for n in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
    assert failures == []
    assert cache.hits + cache.misses == 320
    assert len(cache) == 10
    cache.close()


# -- the client option --------------------------------------------------------


def test_cache_option_forms(origin: Origin, tmp_path: Path) -> None:
    with client_for(origin, True) as client:
        assert isinstance(client.cache, Cache) and client.cache.path is None
        client.get(DOC)
        assert client.get(DOC).from_cache
    with client_for(origin, False) as client:
        assert client.cache is None
    with client_for(origin, str(tmp_path / "a.db")) as client:
        assert client.cache is not None and client.cache.path == str(tmp_path / "a.db")
        owned: Any = client.cache._store
    assert owned._db is None  # the client opened the file, so it closed it

    shared = Cache(tmp_path / "b.db")
    with client_for(origin, shared) as client:
        assert client.cache is shared
    kept: Any = shared._store
    assert kept._db is not None  # the caller's cache is the caller's to close
    shared.close()

    with pytest.raises(TypeError, match="cache must be"):
        nextreq.Client(cache=5)  # type: ignore[arg-type]


def test_cache_arguments_are_checked(tmp_path: Path) -> None:
    for options in (
        {"max_size": 0},
        {"max_size": True},
        {"max_entry_size": 0},
        {"default_ttl": -1},
        {"stale_if_error": -1},
        {"default_ttl": float("nan")},
    ):
        with pytest.raises(ValueError):
            Cache(**options)  # type: ignore[arg-type]
    assert Cache(max_size=1000).max_entry_size == 1000
    assert "memory" in repr(Cache())
    assert "http.db" in repr(Cache(tmp_path / "http.db"))


def test_hooks_run_for_cached_responses(origin: Origin, cache: Cache) -> None:
    sent: list[Request] = []
    received: list[Response] = []
    with client_for(origin, cache, on_request=sent.append, on_response=received.append) as client:
        client.get(DOC)
        client.get(DOC)
    assert len(sent) == 2
    assert [response.from_cache for response in received] == [False, True]


def test_headers_added_by_a_hook_take_part_in_vary(origin: Origin, cache: Cache) -> None:
    tenant = ["a"]

    def stamp(request: Request) -> None:
        request.headers["X-Tenant"] = tenant[0]

    origin.headers["vary"] = "X-Tenant"
    with client_for(origin, cache, on_request=stamp) as client:
        client.get(DOC)
        assert client.get(DOC).from_cache
        tenant[0] = "b"
        assert not client.get(DOC).from_cache


def test_cached_responses_do_not_use_up_the_rate_limit(origin: Origin, cache: Cache) -> None:
    with client_for(origin, cache, rate_limit=RateLimit(1, per=30)) as client:
        started = time.perf_counter()
        client.get(DOC)
        for _ in range(5):
            assert client.get(DOC).from_cache
        assert time.perf_counter() - started < 5


def test_typed_and_paginated_requests_use_the_cache(clock: Clock) -> None:
    calls: list[str] = []

    def handler(request: Request) -> Response:
        page = int(request.url.query.removeprefix("page=") or 1)
        calls.append(str(request.url))
        headers = {"cache-control": "max-age=60", "date": formatdate(clock.now, usegmt=True)}
        if page < 3:
            headers["link"] = f'<https://api.example.com/items?page={page + 1}>; rel="next"'
        return Response(headers=headers, json={"page": page})

    cache = timed(clock)
    with nextreq.Client(transport=MockTransport(handler), cache=cache) as client:
        for _ in range(2):
            pages = list(client.paginate("https://api.example.com/items"))
            assert [page.json()["page"] for page in pages] == [1, 2, 3]
            assert client.get("https://api.example.com/items", model=dict[str, int]) == {"page": 1}
    assert len(calls) == 3
    assert cache.hits == 5


# -- AsyncClient --------------------------------------------------------------


async def test_async_client_uses_the_cache(origin: Origin, cache: Cache, clock: Clock) -> None:
    received: list[bool] = []

    async def on_response(response: Response) -> None:
        received.append(response.from_cache)

    origin.headers["etag"] = '"v1"'
    transport = MockTransport(origin)
    async with nextreq.AsyncClient(
        transport=transport, cache=cache, on_response=on_response
    ) as client:
        first = await client.get(DOC)
        second = await client.get(DOC)
        clock.advance(61)
        third = await client.get(DOC)
        await client.post(DOC)
        fourth = await client.get(DOC)
        batch = await client.gather([DOC] * 5)
    assert [r.from_cache for r in (first, second, third, fourth)] == [False, True, True, False]
    assert origin.seen[1]["if-none-match"] == '"v1"'
    assert all(response.from_cache for response in batch)
    assert received == [False, True, True, False, False, True, True, True, True, True]
    assert origin.calls == 4


async def test_async_stale_response_stands_in_for_a_failing_server(
    origin: Origin, clock: Clock
) -> None:
    errors: list[BaseException] = []

    async def on_error(request: Request, exc: BaseException) -> None:
        errors.append(exc)

    cache = timed(clock, stale_if_error=60)
    async with nextreq.AsyncClient(
        transport=MockTransport(origin), cache=cache, on_error=on_error
    ) as client:
        await client.get(DOC)
        clock.advance(61)
        origin.fail = nextreq.ConnectError("down")
        assert (await client.get(DOC)).from_cache
        origin.fail = None
        origin.status = 502
        assert (await client.get(DOC)).status_code == 200
        clock.advance(120)
        assert (await client.get(DOC)).status_code == 502
        origin.fail = nextreq.ConnectError("down")
        with pytest.raises(nextreq.ConnectError):
            await client.get(DOC)
    assert len(errors) == 2


async def test_async_client_owns_the_cache_it_opened(tmp_path: Path, origin: Origin) -> None:
    async with nextreq.AsyncClient(
        transport=MockTransport(origin), cache=tmp_path / "http.db"
    ) as client:
        await client.get(DOC)
        assert (await client.get(DOC)).from_cache
        assert client.cache is not None
        store: Any = client.cache._store
    assert store._db is None


async def test_cancelled_check_leaves_the_request_as_it_was(
    origin: Origin, cache: Cache, clock: Clock
) -> None:
    import asyncio

    reached = asyncio.Event()

    async def hang(request: Request) -> Response:
        if "if-none-match" in request.headers:
            reached.set()
            await asyncio.sleep(60)
        return origin(request)

    origin.headers["etag"] = '"v1"'
    async with nextreq.AsyncClient(transport=MockTransport(hang), cache=cache) as client:
        request = client.build_request("GET", DOC)
        await client.send(request)
        clock.advance(61)
        task = asyncio.ensure_future(client.send(request))
        await reached.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert "if-none-match" not in request.headers


# -- over the network ---------------------------------------------------------


def test_live_reuse_and_revalidation(server: LiveServer) -> None:
    with nextreq.Client(base_url=server.url, trust_env=False, cache=True) as client:
        first = client.get("/document", params={"max_age": 60})
        second = client.get("/document", params={"max_age": 60})
        assert second.from_cache and second.json() == first.json() == {
            "version": 1,
            "language": None,
        }
        assert second.headers["etag"] == '"v1"'
        assert len(server.document_requests) == 1

        # Without a lifetime the response is kept for its ETag and checked.
        plain = client.get("/document")
        checked = client.get("/document")
        assert checked.from_cache and checked.status_code == 200
        assert checked.json() == plain.json()
        assert checked.elapsed.total_seconds() > 0
        assert server.document_requests[-1]["if-none-match"] == '"v1"'

        server.document_version = 2
        changed = client.get("/document")
        assert not changed.from_cache and changed.json()["version"] == 2
        # The first URL is still within its lifetime, and unaware.
        assert client.get("/document", params={"max_age": 60}).json()["version"] == 1
        assert len(server.document_requests) == 4


def test_live_change_invalidates(server: LiveServer) -> None:
    with nextreq.Client(base_url=server.url, trust_env=False, cache=True) as client:
        target = "/document?max_age=60"
        assert client.get(target).json()["version"] == 1
        assert client.get(target).from_cache
        assert client.put(target, json={}).json() == {"version": 2}
        assert client.get(target).json()["version"] == 2


def test_live_vary(server: LiveServer) -> None:
    params = {"max_age": 60, "vary": "Accept-Language"}
    with nextreq.Client(base_url=server.url, trust_env=False, cache=True) as client:
        german = client.get("/document", params=params, headers={"Accept-Language": "de"})
        french = client.get("/document", params=params, headers={"Accept-Language": "fr"})
        again = client.get("/document", params=params, headers={"Accept-Language": "de"})
    assert (german.from_cache, french.from_cache, again.from_cache) == (False, False, True)
    assert again.json()["language"] == "de" and french.json()["language"] == "fr"


def test_live_streamed_responses(server: LiveServer) -> None:
    target = "/document?max_age=60"
    with nextreq.Client(base_url=server.url, trust_env=False, cache=True) as client:
        # A body that is streamed to the caller is not kept ...
        for _ in range(2):
            with client.stream("GET", target) as response:
                assert not response.from_cache
                body = response.read()
        assert len(server.document_requests) == 2
        # ... but a stored one can be read as a stream.
        client.get(target)
        with client.stream("GET", target) as response:
            assert response.from_cache
            assert b"".join(response.iter_bytes()) == body
        assert len(server.document_requests) == 3
        # A streamed request is still answered from a 304.
        client.get("/document")
        with client.stream("GET", "/document") as response:
            assert response.from_cache and response.status_code == 200
            assert response.read() == body
        assert server.document_requests[-1]["if-none-match"] == '"v1"'


def test_live_stale_response_when_the_server_is_gone(server: LiveServer) -> None:
    with socket.socket() as placeholder:
        placeholder.bind(("127.0.0.1", 0))
        dead = f"http://127.0.0.1:{placeholder.getsockname()[1]}/status"
    cache = Cache(stale_if_error=60)
    seed = MockTransport(lambda request: Response(headers={"etag": '"v1"'}, text="last known"))
    with nextreq.Client(transport=seed, cache=cache) as client:
        client.get(dead)
    with nextreq.Client(trust_env=False, cache=cache) as client:
        response = client.get(dead)
        assert response.from_cache and response.text == "last known"
        cache.clear()
        with pytest.raises(nextreq.ConnectError):
            client.get(dead)


def test_live_unavailable_server_with_stale_if_error(server: LiveServer) -> None:
    cache = Cache(stale_if_error=60)
    seed = MockTransport(lambda request: Response(headers={"etag": '"v0"'}, text="last known"))
    target = f"{server.url}/document?fail=1"
    with nextreq.Client(transport=seed, cache=cache) as client:
        client.get(target)
    with nextreq.Client(trust_env=False, cache=cache) as client:
        assert client.get(target).text == "last known"
        with client.stream("GET", target) as response:
            assert response.from_cache and response.read() == b"last known"
    assert len(server.document_requests) == 2


async def test_live_async_reuse_and_revalidation(server: LiveServer) -> None:
    cache = Cache()
    async with nextreq.AsyncClient(base_url=server.url, trust_env=False, cache=cache) as client:
        first = await client.get("/document", params={"max_age": 60})
        batch = await client.gather(["/document?max_age=60"] * 10)
        assert all(response.from_cache for response in batch)
        assert batch[0].json() == first.json()
        assert len(server.document_requests) == 1

        await client.get("/document")
        checked = await client.get("/document")
        assert checked.from_cache and checked.json()["version"] == 1
        async with client.stream("GET", "/document") as response:
            assert response.from_cache
            assert (await response.aread()) == checked.content
        assert server.document_requests[-1]["if-none-match"] == '"v1"'

        await client.delete("/document")
        assert (await client.get("/document")).json()["version"] == 2
    # A sync client given the same cache finds what the async one stored.
    with nextreq.Client(base_url=server.url, trust_env=False, cache=cache) as client:
        assert client.get("/document", params={"max_age": 60}).from_cache
    assert cache.hits == 11


# -- parsing ------------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, {}),
        ("", {}),
        ("max-age=60", {"max-age": "60"}),
        ("Max-Age=60, PUBLIC", {"max-age": "60", "public": ""}),
        (
            "no-cache,no-store ,  must-revalidate",
            {"no-cache": "", "no-store": "", "must-revalidate": ""},
        ),
        (
            'private="set-cookie, x-id", max-age="30"',
            {"private": "set-cookie, x-id", "max-age": "30"},
        ),
        ("max-age=60, max-age=10", {"max-age": "60"}),
        (",, max-stale ,", {"max-stale": ""}),
    ],
)
def test_cache_control_parsing(value: str | None, expected: dict[str, str]) -> None:
    assert _directives(value) == expected


def test_http_date_parsing() -> None:
    assert _http_date("Thu, 01 Jan 1970 00:01:40 GMT") == 100.0
    assert _http_date("Thursday, 01-Jan-70 00:01:40 GMT") == 100.0
    # Without a zone the date is taken as GMT, which is what HTTP means.
    assert _http_date("Thu, 01 Jan 1970 00:01:40 -0000") == 100.0
    for junk in (None, "", "0", "-1", "tomorrow"):
        assert _http_date(junk) is None


@pytest.mark.parametrize("max_age", ["soon", "-5", ""])
def test_a_malformed_lifetime_means_no_lifetime(max_age: str, origin: Origin, cache: Cache) -> None:
    origin.headers = {"cache-control": f"max-age={max_age}", "etag": '"v1"'}
    with client_for(origin, cache) as client:
        client.get(DOC)
        assert client.get(DOC).from_cache
    assert cache.revalidations == 1 and cache.hits == 0
