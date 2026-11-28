"""Record and replay: ``Cassette`` and the ``cassette=`` client option."""

from __future__ import annotations

import base64
import json
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

import nextreq
from nextreq import Cassette, CassetteMiss, MockTransport, RateLimit, Request, Response
from nextreq import recording as recording_module
from nextreq import testing as nextreq_testing

from .conftest import LiveServer


@pytest.fixture
def tape(tmp_path: Path) -> Path:
    """Where the test's cassette file goes."""
    return tmp_path / "cassettes" / "tape.json"


def client_for(server: LiveServer, cassette: Any, **options: Any) -> nextreq.Client:
    return nextreq.Client(base_url=server.url, trust_env=False, cassette=cassette, **options)


def stored(path: Path) -> list[dict[str, Any]]:
    document = json.loads(path.read_text(encoding="utf-8"))
    assert document["version"] == 1
    interactions: list[dict[str, Any]] = document["interactions"]
    return interactions


# -- record, then replay ------------------------------------------------------


def test_first_run_records_and_later_runs_replay(server: LiveServer, tape: Path) -> None:
    with client_for(server, tape) as client:
        assert client.cassette is not None and client.cassette.mode == "once"
        first = client.get("/echo", params={"q": "1"}, headers={"X-Test": "yes"})
        other = client.post("/echo", json={"a": 1})
        assert not tape.exists()  # written when the client is closed
        assert (client.cassette.recorded, client.cassette.played) == (2, 0)
    assert server.request_count == 2
    assert len(stored(tape)) == 2

    for _ in range(2):
        with client_for(server, tape) as client:
            again = client.get("/echo", params={"q": "1"})
            assert again.status_code == 200
            assert again.json() == first.json()
            assert again.headers["content-type"] == first.headers["content-type"]
            assert again.http_version == first.http_version
            assert again.request is not None and again.url.path == "/echo"
            assert (first.from_cassette, again.from_cassette) == (False, True)
            assert client.post("/echo", json={"a": 1}).json() == other.json()
            assert client.cassette is not None
            assert (client.cassette.recorded, client.cassette.played) == (0, 2)
            client.cassette.assert_all_played()
    assert server.request_count == 2  # nothing reached the server again


def test_file_format(server: LiveServer, tape: Path) -> None:
    with client_for(server, tape) as client:
        client.post("/echo?x=1#fragment", content=b"hello", headers={"X-Test": "yes"})
        client.get("/file?size=64")
        client.get("/status/204")
    text, binary, empty = stored(tape)
    assert text["request"]["method"] == "POST"
    assert text["request"]["url"] == f"{server.url}/echo?x=1"
    assert ["x-test", "yes"] in text["request"]["headers"]
    assert text["request"]["body"] == {"text": "hello"}
    assert text["response"]["status"] == 200
    assert text["response"]["http_version"] == "HTTP/1.1"
    assert json.loads(text["response"]["body"]["text"])["body"] == "hello"
    assert ["content-type", "application/json; charset=utf-8"] in text["response"]["headers"]
    # Bytes that are not text are kept as base64; no body is kept as null.
    assert binary["request"]["body"] is None
    assert base64.b64decode(binary["response"]["body"]["base64"]) == server.file_bytes(64)
    assert empty["response"] == {
        "status": 204,
        "http_version": "HTTP/1.1",
        "headers": empty["response"]["headers"],
        "body": None,
    }
    assert tape.read_text(encoding="utf-8").endswith("}\n")
    assert [path.name for path in tape.parent.iterdir()] == ["tape.json"]

    with client_for(server, tape) as client:
        assert client.get("/file?size=64").content == server.file_bytes(64)
        assert client.get("/status/204").content == b""


def test_unrecorded_request_is_a_miss(server: LiveServer, tape: Path) -> None:
    errors: list[BaseException] = []
    with client_for(server, tape) as client:
        client.get("/json")
    with client_for(server, tape, on_error=lambda _, exc: errors.append(exc)) as client:
        with pytest.raises(
            CassetteMiss, match=r"No recorded response for GET .*/status/418"
        ) as info:
            client.get("/status/418")
        assert "none of its 1 recorded exchanges matches" in str(info.value)
        assert info.value.request is not None and info.value.request.url.path == "/status/418"
        # It fails the test like an assertion, and is not retried as a network error.
        assert isinstance(info.value, AssertionError)
        assert isinstance(info.value, nextreq.NextReqError)
        assert not isinstance(info.value, nextreq.TransportError)
        with pytest.raises(CassetteMiss):
            client.get("/status/418", retries=3)
        with pytest.raises(CassetteMiss):
            client.post("/json")  # the method is part of the match
    assert len(errors) == 3
    assert server.request_count == 1
    assert len(stored(tape)) == 1  # a miss changes nothing in the file


def test_each_recording_is_replayed_once_and_in_order(server: LiveServer, tape: Path) -> None:
    with client_for(server, tape) as client:
        assert [client.get("/flaky/k").status_code for _ in range(3)] == [503, 503, 200]
    with client_for(server, tape) as client:
        assert [client.get("/flaky/k").json()["attempt"] for _ in range(3)] == [1, 2, 3]
        with pytest.raises(CassetteMiss, match="recorded 3 times, and every recording has been"):
            client.get("/flaky/k")
    with client_for(server, Cassette(tape, allow_repeats=True)) as client:
        assert [client.get("/flaky/k").json()["attempt"] for _ in range(5)] == [1, 2, 3, 3, 3]
        assert client.cassette is not None and client.cassette.played == 5
    assert server.request_count == 3


def test_assert_all_played(server: LiveServer, tape: Path) -> None:
    with client_for(server, tape) as client:
        client.get("/json")
        client.get("/status/201")
    cassette = Cassette(tape)
    assert len(cassette) == 2 and len(cassette.interactions) == 2
    with client_for(server, cassette) as client:
        client.get("/json")
    with pytest.raises(AssertionError, match=r"1 recorded response\(s\).*GET .*/status/201"):
        cassette.assert_all_played()
    assert "played=1 recorded=0" in repr(cassette)


# -- modes --------------------------------------------------------------------


def test_replay_mode_needs_the_file(server: LiveServer, tape: Path) -> None:
    with pytest.raises(FileNotFoundError, match="Record it first"):
        Cassette(tape, mode="replay")
    with client_for(server, tape) as client:
        client.get("/json")
    with client_for(server, Cassette(tape, mode="replay")) as client:
        assert client.get("/json").json() == {"hello": "world"}
        with pytest.raises(CassetteMiss):
            client.get("/echo")
    assert server.request_count == 1


def test_record_mode_starts_the_file_again(server: LiveServer, tape: Path) -> None:
    with client_for(server, tape) as client:
        client.get("/json")
        client.get("/echo")
    with client_for(server, Cassette(tape, mode="record")) as client:
        assert client.get("/status/201").status_code == 201
        assert client.get("/status/201").status_code == 201
    assert server.request_count == 4
    assert [item["request"]["url"] for item in stored(tape)] == [f"{server.url}/status/201"] * 2
    # Without a request, the old recording is left alone.
    with client_for(server, Cassette(tape, mode="record")):
        pass
    assert len(stored(tape)) == 2


def test_append_mode_records_what_is_missing(server: LiveServer, tape: Path) -> None:
    with client_for(server, tape) as client:
        client.get("/json")
    with client_for(server, Cassette(tape, mode="append")) as client:
        client.get("/json")
        client.get("/echo")
        client.get("/json")  # recorded once, replayed once: this one is new
        assert client.cassette is not None
        assert (client.cassette.played, client.cassette.recorded) == (1, 2)
        assert len(client.cassette) == 3
    assert server.request_count == 3
    assert [item["request"]["url"].rsplit("/", 1)[1] for item in stored(tape)] == [
        "json",
        "echo",
        "json",
    ]
    with client_for(server, tape) as client:
        assert [client.get(path).status_code for path in ("/json", "/json", "/echo")] == [200] * 3
    assert server.request_count == 3


def test_nothing_recorded_writes_no_file(server: LiveServer, tape: Path) -> None:
    with client_for(server, tape):
        pass
    cassette = Cassette(tape)
    cassette.save()
    cassette.close()
    assert not tape.exists() and not tape.parent.exists()


def test_arguments_are_checked(tape: Path) -> None:
    with pytest.raises(ValueError, match="mode must be one of"):
        Cassette(tape, mode="rewrite")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="match takes one or more of"):
        Cassette(tape, match=("method", "host"))
    with pytest.raises(ValueError, match="match takes one or more of"):
        Cassette(tape, match=())
    with pytest.raises(TypeError, match="a list of names"):
        Cassette(tape, redact_headers="authorization")
    with pytest.raises(TypeError, match="cassette must be"):
        nextreq.Client(cassette=5)  # type: ignore[arg-type]
    assert Cassette(tape, match="url").match == ("url",)
    assert nextreq_testing.Cassette is Cassette
    assert nextreq_testing.CassetteMiss is CassetteMiss


@pytest.mark.parametrize(
    "content",
    [
        "not json",
        "[]",
        '{"version": 2, "interactions": []}',
        '{"version": 1}',
        '{"version": 1, "interactions": [{}]}',
    ],
)
def test_a_file_that_is_not_a_cassette_is_refused(content: str, tape: Path) -> None:
    tape.parent.mkdir(parents=True)
    tape.write_text(content, encoding="utf-8")
    with pytest.raises(ValueError, match="is not a nextreq cassette"):
        Cassette(tape)
    assert tape.read_text(encoding="utf-8") == content


def test_a_cassette_written_by_hand_is_replayed(tape: Path) -> None:
    tape.parent.mkdir(parents=True)
    document = {
        "version": 1,
        "interactions": [
            {
                "request": {"method": "GET", "url": "https://api.example.com/users/1"},
                "response": {
                    "status": "200",
                    "headers": [["Content-Type", "application/json"], ["X-Rate", "9"]],
                    "body": {"text": '{"id": 1}'},
                },
            },
            {
                "request": {"method": "DELETE", "url": "https://api.example.com/users/1"},
                "response": {"status": 204},
            },
        ],
    }
    tape.write_text(json.dumps(document), encoding="utf-8")
    with nextreq.Client(base_url="https://api.example.com", cassette=tape) as client:
        user = client.get("/users/1")
        assert user.json() == {"id": 1} and user.headers["x-rate"] == "9"
        assert user.http_version == "HTTP/1.1"
        gone = client.delete("/users/1")
        assert gone.status_code == 204 and gone.content == b""


# -- matching -----------------------------------------------------------------


def test_matching_on_the_body(server: LiveServer, tape: Path) -> None:
    def cassette() -> Cassette:
        return Cassette(tape, match=("method", "url", "body"))

    with client_for(server, cassette()) as client:
        client.post("/echo", json={"query": "users"})
        client.post("/echo", json={"query": "orders"})
    with client_for(server, cassette()) as client:
        # In another order than recorded: the body tells them apart.
        assert client.post("/echo", json={"query": "orders"}).json()["json"] == {"query": "orders"}
        assert client.post("/echo", json={"query": "users"}).json()["json"] == {"query": "users"}
        with pytest.raises(CassetteMiss):
            client.post("/echo", json={"query": "invoices"})
    # Without it, recordings for one URL are replayed in the order they were made.
    with client_for(server, tape) as client:
        assert client.post("/echo", json={"query": "orders"}).json()["json"] == {"query": "users"}


def test_matching_on_path_and_on_query(server: LiveServer, tape: Path) -> None:
    with client_for(server, tape) as client:
        client.get("/echo", params={"a": "1", "b": "2", "ts": "100"})
    with client_for(server, Cassette(tape, match=("method", "path"))) as client:
        assert client.get("/echo", params={"ts": "999"}).json()["query"]["ts"] == ["100"]
    with client_for(server, Cassette(tape, match=("method", "path", "query"))) as client:
        with pytest.raises(CassetteMiss):
            client.get("/echo", params={"a": "1", "b": "2", "ts": "999"})
        # The same parameters in another order are the same query.
        assert client.get("/echo?ts=100&b=2&a=1").status_code == 200
    with client_for(server, tape) as client:
        with pytest.raises(CassetteMiss):
            client.get("/echo?ts=100&b=2&a=1")  # the default compares the URL as written


# -- keeping secrets out of the file -------------------------------------------


def test_credentials_and_cookies_are_redacted(server: LiveServer, tape: Path) -> None:
    with client_for(server, tape, auth=nextreq.BearerAuth("token-secret")) as client:
        client.get("/cookies/set", params={"sid": "one-secret", "theme": "two-secret"})
        client.get("/status/200", headers={"X-API-Key": "key-secret", "X-Trace": "visible"})
    written = tape.read_text(encoding="utf-8")
    assert "token-secret" not in written and "key-secret" not in written
    redirect, cookies, status = stored(tape)
    assert ["authorization", "REDACTED"] in redirect["request"]["headers"]
    # Cookies keep their names and attributes, and lose their values.
    assert ["set-cookie", "sid=REDACTED; Path=/"] in redirect["response"]["headers"]
    assert ["set-cookie", "theme=REDACTED; Path=/"] in redirect["response"]["headers"]
    assert ["cookie", "sid=REDACTED; theme=REDACTED"] in cookies["request"]["headers"]
    assert ["x-api-key", "REDACTED"] in status["request"]["headers"]
    assert ["x-trace", "visible"] in status["request"]["headers"]
    # Headers are redacted; a body is written as the server sent it.
    assert "one-secret" in cookies["response"]["body"]["text"]
    # A replay still runs: nothing is matched on what was redacted.
    with client_for(server, tape, auth=nextreq.BearerAuth("another-token")) as client:
        client.get("/cookies/set", params={"sid": "one-secret", "theme": "two-secret"})
        assert client.get("/status/200").status_code == 200
        assert client.cookies.get("sid") == "REDACTED"


def test_chosen_headers_and_query_parameters_are_redacted(server: LiveServer, tape: Path) -> None:
    def cassette() -> Cassette:
        return Cassette(tape, redact_headers=["X-Tenant"], redact_query=["api_key"])

    with client_for(server, cassette()) as client:
        client.get(
            "/echo", params={"api_key": "key-secret", "page": "2"}, headers={"X-Tenant": "t1"}
        )
        client.get("/echo", params={"page": "3"}, auth=("user", "pass-visible"))
    first, second = stored(tape)
    assert first["request"]["url"] == f"{server.url}/echo?api_key=REDACTED&page=2"
    assert ["x-tenant", "REDACTED"] in first["request"]["headers"]
    # Only the names that were given: the defaults are replaced, not extended.
    assert second["request"]["url"] == f"{server.url}/echo?page=3"
    assert any(
        name == "authorization" and value != "REDACTED"
        for name, value in second["request"]["headers"]
    )
    with client_for(server, cassette()) as client:
        # Whatever key is sent on replay matches the redacted one.
        assert client.get("/echo", params={"api_key": "other", "page": "2"}).status_code == 200
        with pytest.raises(CassetteMiss):
            client.get("/echo", params={"api_key": "other", "page": "9"})
    # A name redacted only later is ignored for matching as well.
    with client_for(server, Cassette(tape, redact_query=["api_key", "page"])) as client:
        assert client.get("/echo", params={"api_key": "x", "page": "anything"}).status_code == 200


def test_before_record_edits_or_drops_an_interaction(server: LiveServer, tape: Path) -> None:
    def scrub(interaction: dict[str, Any]) -> dict[str, Any] | None:
        if interaction["request"]["url"].endswith("/json"):
            return None
        body = interaction["response"]["body"]
        body["text"] = body["text"].replace("body-secret", "***")
        return interaction

    with client_for(server, Cassette(tape, before_record=scrub)) as client:
        live = client.post("/echo", content=b"body-secret")
        client.get("/json")
        assert "body-secret" in live.text  # the caller still gets the real response
        assert client.cassette is not None and client.cassette.recorded == 1
    (only,) = stored(tape)
    assert "body-secret" not in only["response"]["body"]["text"]
    assert json.loads(only["response"]["body"]["text"])["body"] == "***"


# -- the client's pipeline runs on a replay -----------------------------------


def test_redirects_and_cookies_are_replayed_hop_by_hop(server: LiveServer, tape: Path) -> None:
    def run(client: nextreq.Client) -> None:
        response = client.get("/redirect/3")
        assert response.url.path == "/echo"
        assert [hop.status_code for hop in response.history] == [302, 302, 302]
        assert client.get("/cookies/set", params={"theme": "dark"}).json() == {
            "cookies": {"theme": "dark"}
        }

    with client_for(server, tape) as client:
        run(client)
    assert len(stored(tape)) == 6
    with client_for(server, tape) as client:
        run(client)
        # The jar was filled by the replayed Set-Cookie, with its redacted value.
        assert client.cookies.get("theme") == "REDACTED"
    assert server.request_count == 6


def test_retries_and_digest_auth_are_replayed(server: LiveServer, tape: Path) -> None:
    policy = nextreq.RetryPolicy(3, backoff_factor=0)

    def run(client: nextreq.Client) -> None:
        flaky = client.get("/flaky/r", retries=policy, params={"retry_after": "0"})
        assert flaky.status_code == 200 and flaky.retry_count == 2
        secret = client.get("/digest-auth/ada/pw", auth=nextreq.DigestAuth("ada", "pw"))
        assert secret.status_code == 200 and secret.json()["nc"] == "00000001"

    with client_for(server, tape) as client:
        run(client)
    assert [item["response"]["status"] for item in stored(tape)] == [503, 503, 200, 401, 200]
    with client_for(server, tape) as client:
        run(client)
    assert server.request_count == 5


def test_replayed_retries_do_not_wait(server: LiveServer, tape: Path) -> None:
    # Recorded with a server that asks for a second between attempts ...
    policy = nextreq.RetryPolicy(2, backoff_factor=0)
    with client_for(server, tape) as client:
        started = time.perf_counter()
        live = client.get("/flaky/w", params={"fail": 1, "retry_after": "1"}, retries=policy)
        assert time.perf_counter() - started >= 0.9
        assert (live.retry_count, live.from_cassette) == (1, False)
    # ... and replayed with a policy that would back off for a long time.
    patient = nextreq.RetryPolicy(2, backoff_factor=30, jitter=False)
    with client_for(server, tape) as client:
        started = time.perf_counter()
        replayed = client.get("/flaky/w", params={"fail": 1, "retry_after": "1"}, retries=patient)
        assert time.perf_counter() - started < 0.5
        assert (replayed.retry_count, replayed.from_cassette) == (1, True)
        assert replayed.history == [] and replayed.json()["ok"] is True


def test_pagination_is_replayed(server: LiveServer, tape: Path) -> None:
    for _ in range(2):
        with client_for(server, tape) as client:
            pages = list(client.paginate("/pages", params={"total": 3}))
            assert [page.json()["page"] for page in pages] == [1, 2, 3]
    assert server.request_count == 3


def test_streamed_responses(server: LiveServer, tape: Path) -> None:
    def run(client: nextreq.Client) -> None:
        with client.stream("GET", "/stream/5") as response:
            assert b"".join(response.iter_bytes()) == b"".join(b"chunk-%d;" % n for n in range(5))
        with client.stream("GET", "/lines") as response:
            assert list(response.iter_lines()) == ["alpha", "beta", "gamma", "delta é", "last"]

    for _ in range(2):
        with client_for(server, tape) as client:
            run(client)
    assert server.request_count == 2


def test_streamed_upload_is_recorded_without_its_body(server: LiveServer, tape: Path) -> None:
    def chunks() -> Iterator[bytes]:
        yield b"first,"
        yield b"second"

    with client_for(server, tape) as client:
        assert client.post("/echo", content=chunks()).json()["body"] == "first,second"
    (only,) = stored(tape)
    assert only["request"]["body"] is None
    with client_for(server, tape) as client:
        assert client.post("/echo", content=chunks()).json()["body"] == "first,second"
    assert server.request_count == 1


def test_replays_do_not_use_up_the_rate_limit(server: LiveServer, tape: Path) -> None:
    with client_for(server, Cassette(tape, allow_repeats=True)) as client:
        client.get("/json")
    with client_for(
        server, Cassette(tape, allow_repeats=True), rate_limit=RateLimit(1, per=30)
    ) as client:
        started = time.perf_counter()
        for _ in range(5):
            client.get("/json")
        assert time.perf_counter() - started < 5


def test_cache_and_cassette_together(server: LiveServer, tape: Path) -> None:
    for _ in range(2):
        with client_for(server, tape, cache=True) as client:
            first = client.get("/document?max_age=60")
            second = client.get("/document?max_age=60")
            assert (first.from_cache, second.from_cache) == (False, True)
    # The cache answered the second request, so it never reached the cassette.
    assert len(stored(tape)) == 1
    assert server.request_count == 1


def test_cassette_with_a_mock_transport(tape: Path) -> None:
    calls: list[str] = []

    def handler(request: Request) -> Response:
        calls.append(request.method)
        return Response(201, json={"n": len(calls)}, headers={"set-cookie": "sid=1"})

    for _ in range(2):
        with nextreq.Client(transport=MockTransport(handler), cassette=tape) as client:
            assert client.post("https://api.example.com/items").json() == {"n": 1}
    assert calls == ["POST"]


def test_one_cassette_for_several_clients_and_threads(server: LiveServer, tape: Path) -> None:
    recording = Cassette(tape)
    with client_for(server, recording) as one, client_for(server, recording) as two:
        one.get("/json")
        two.get("/echo")
        assert not tape.exists()
    # Closing a client saves the cassette it was given, without closing it.
    assert len(stored(tape)) == 2

    replaying = Cassette(tape, allow_repeats=True)
    failures: list[BaseException] = []

    def work() -> None:
        try:
            for _ in range(50):
                assert client.get("/json").json() == {"hello": "world"}
        except BaseException as exc:
            failures.append(exc)

    with client_for(server, replaying) as client:
        threads = [threading.Thread(target=work) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
    assert failures == []
    assert replaying.played == 400
    assert server.request_count == 2


# -- switched on for every client ---------------------------------------------


def test_with_block_covers_every_client_on_the_network(server: LiveServer, tape: Path) -> None:
    def code_under_test() -> list[int]:
        """Code that builds its own clients and knows nothing about cassettes."""
        statuses = [nextreq.get(f"{server.url}/json").status_code]
        with nextreq.Client(base_url=server.url, trust_env=False) as client:
            statuses.append(client.get("/status/201").status_code)
        return statuses

    assert recording_module.active is None
    with Cassette(tape) as cassette:
        assert recording_module.active is cassette
        assert code_under_test() == [200, 201]
        assert cassette.recorded == 2
    assert recording_module.active is None
    assert len(stored(tape)) == 2  # saved when the block ended

    with Cassette(tape) as cassette:
        assert code_under_test() == [200, 201]
        cassette.assert_all_played()
        with pytest.raises(CassetteMiss):
            nextreq.get(f"{server.url}/echo")
    assert server.request_count == 2
    # Outside the block the network is used again.
    assert nextreq.get(f"{server.url}/json").status_code == 200
    assert server.request_count == 3


def test_with_block_leaves_other_transports_and_own_cassettes_alone(
    server: LiveServer, tape: Path, tmp_path: Path
) -> None:
    own = tmp_path / "own.json"
    with Cassette(tape) as outer:
        mock = MockTransport(lambda request: Response(json={"mock": True}))
        with nextreq.Client(transport=mock) as client:
            assert client.get("https://api.example.com/x").json() == {"mock": True}
        with client_for(server, own) as client:
            client.get("/json")
        assert outer.recorded == 0
        # Blocks nest: the innermost one is in charge.
        with Cassette(tmp_path / "inner.json") as inner:
            nextreq.get(f"{server.url}/json")
            assert (inner.recorded, outer.recorded) == (1, 0)
        assert recording_module.active is outer
        nextreq.get(f"{server.url}/echo")
        assert outer.recorded == 1
    assert recording_module.active is None
    assert len(stored(own)) == 1


def test_with_block_saves_when_the_test_fails(server: LiveServer, tape: Path) -> None:
    with pytest.raises(RuntimeError):
        with Cassette(tape):
            nextreq.get(f"{server.url}/json")
            raise RuntimeError("the test failed")
    assert recording_module.active is None
    assert len(stored(tape)) == 1


# -- AsyncClient --------------------------------------------------------------


async def test_async_client_records_and_replays(server: LiveServer, tape: Path) -> None:
    async def run(client: nextreq.AsyncClient) -> None:
        response = await client.get("/redirect/2")
        assert response.url.path == "/echo" and len(response.history) == 2
        flaky = await client.get("/flaky/a", retries=nextreq.RetryPolicy(3, backoff_factor=0))
        assert flaky.retry_count == 2
        batch = await client.gather([f"/echo?n={n}" for n in range(10)])
        assert [item.json()["query"]["n"] for item in batch] == [[str(n)] for n in range(10)]
        async with client.stream("GET", "/stream/3") as stream:
            assert b"".join([chunk async for chunk in stream.aiter_bytes()]) == (
                b"chunk-0;chunk-1;chunk-2;"
            )

    for expected in ((17, 0), (0, 17)):
        async with nextreq.AsyncClient(
            base_url=server.url, trust_env=False, cassette=tape
        ) as client:
            await run(client)
            assert client.cassette is not None
            assert (client.cassette.recorded, client.cassette.played) == expected
    assert server.request_count == 17

    async with nextreq.AsyncClient(base_url=server.url, trust_env=False, cassette=tape) as client:
        with pytest.raises(CassetteMiss):
            await client.get("/json")


async def test_async_with_block(server: LiveServer, tape: Path) -> None:
    for _ in range(2):
        with Cassette(tape):
            async with nextreq.AsyncClient(base_url=server.url, trust_env=False) as client:
                assert (await client.post("/echo", json={"a": 1})).json()["json"] == {"a": 1}
    assert server.request_count == 1
