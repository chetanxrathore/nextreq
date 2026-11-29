"""Cookies kept in a file between runs (``Cookies.save`` / ``load``, ``cookie_file=``),
and ``Request.to_curl()``."""

from __future__ import annotations

import json
import os
import shlex
import stat
import sys
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

import nextreq
from nextreq import URL, Cookies, MockTransport, Request, Response

from .conftest import LiveServer

SITE = URL("https://shop.example.com/account/orders")


def jar_with_everything() -> Cookies:
    """A jar with a cookie of each kind a server can set, and one set by hand."""
    jar = Cookies()
    later = int(time.time()) + 3600
    jar.extract(
        SITE,
        [
            "session=abc123; Path=/; Secure; HttpOnly",  # ends with the session, this host only
            f"prefs=dark; Domain=example.com; Path=/account; Max-Age={3600}",
            "gone=1; Max-Age=0",  # expired on arrival: never stored
        ],
    )
    jar.set("api", "k v", domain="", path="/")  # no domain: sent to every host
    jar.set("old", "x", domain="example.com", expires=later)
    return jar


def facts(jar: Cookies) -> list[tuple[str, str, str, str, bool, bool, bool]]:
    return sorted(
        (c.name, c.value, c.domain, c.path, c.host_only, c.secure, c.expires is None)
        for c in jar._jar.values()
    )


# -- the JSON format -----------------------------------------------------------


def test_json_round_trip_keeps_everything(tmp_path: Path) -> None:
    jar = jar_with_everything()
    target = tmp_path / "state" / "cookies.json"  # the directory is created
    jar.save(target)
    restored = Cookies()
    restored.load(target)
    assert facts(restored) == facts(jar)
    assert len(facts(restored)) == 4
    # It behaves the same: host-only and secure are honoured after a reload.
    assert restored.header_for(SITE) == jar.header_for(SITE)
    # `session` belongs to shop.example.com alone and needs https.
    other = URL("https://other.example.com/account/x")
    assert restored.header_for(other) == "prefs=dark; api=k v; old=x"
    assert restored.header_for(URL("http://shop.example.com/")) == "api=k v; old=x"
    document = json.loads(target.read_text())
    assert document["nextreq_cookies"] == 1
    assert [c["name"] for c in document["cookies"]] == ["session", "prefs", "api", "old"]


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX file modes")
def test_the_file_is_private_and_replaced_in_one_step(tmp_path: Path) -> None:
    target = tmp_path / "cookies.json"
    target.write_text("old content")
    os.chmod(target, 0o644)
    jar_with_everything().save(target)
    assert stat.S_IMODE(target.stat().st_mode) == 0o600
    assert sorted(p.name for p in tmp_path.iterdir()) == ["cookies.json"]  # no temporary file left


def test_expired_cookies_are_neither_written_nor_read(tmp_path: Path) -> None:
    target = tmp_path / "cookies.json"
    jar = Cookies()
    jar.set("fresh", "1", domain="example.com", expires=time.time() + 60)
    jar.set("stale", "1", domain="example.com", expires=time.time() - 60)
    jar.save(target)
    assert [c["name"] for c in json.loads(target.read_text())["cookies"]] == ["fresh"]
    # A cookie that expires between the two runs is dropped on the way in.
    document = json.loads(target.read_text())
    document["cookies"][0]["expires"] = time.time() - 1
    target.write_text(json.dumps(document))
    restored = Cookies()
    restored.load(target)
    assert len(restored._jar) == 0


def test_load_adds_to_what_is_there(tmp_path: Path) -> None:
    target = tmp_path / "cookies.json"
    saved = Cookies()
    saved.set("a", "from-file", domain="example.com")
    saved.set("b", "from-file", domain="example.com")
    saved.save(target)
    jar = Cookies()
    jar.set("a", "in-memory", domain="example.com")
    jar.set("c", "in-memory", domain="example.com")
    jar.load(target)
    assert {c.name: c.value for c in jar._jar.values()} == {
        "a": "from-file",  # the same cookie: the file wins
        "b": "from-file",
        "c": "in-memory",
    }


def test_a_missing_file(tmp_path: Path) -> None:
    jar = Cookies()
    with pytest.raises(FileNotFoundError):
        jar.load(tmp_path / "nothing.json")
    jar.load(tmp_path / "nothing.json", missing_ok=True)
    assert not jar


@pytest.mark.parametrize(
    "content",
    [
        '{"cookies": []}',  # not written by nextreq
        '{"nextreq_cookies": 99, "cookies": []}',  # a later version
        '{"nextreq_cookies": 1}',
        '{"nextreq_cookies": 1, "cookies": [{"value": "no name"}]}',
        '{"nextreq_cookies": 1, "cookies": [{"name": "a", "value": "b", "expires": "soon"}]}',
        "{ this is not json",
        "one line of text",
        "a\tb\tc",
        "example.com\tTRUE\t/\tFALSE\tnever\tname\tvalue",
    ],
)
def test_a_file_that_is_not_a_cookie_file(content: str, tmp_path: Path) -> None:
    target = tmp_path / "cookies"
    target.write_text(content)
    jar = Cookies()
    jar.set("kept", "1")
    with pytest.raises(ValueError, match="not a cookie file that nextreq can read"):
        jar.load(target)
    assert list(jar) == ["kept"]  # nothing was taken from a file that is refused


def test_the_format_must_be_known(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="format must be"):
        Cookies().save(tmp_path / "c", format="yaml")  # type: ignore[arg-type]
    assert list(tmp_path.iterdir()) == []


# -- the cookies.txt format ----------------------------------------------------


def test_netscape_round_trip(tmp_path: Path) -> None:
    jar = jar_with_everything()
    target = tmp_path / "cookies.txt"  # the extension picks the format
    jar.save(target)
    lines = target.read_text().splitlines()
    assert lines[0] == "# Netscape HTTP Cookie File"
    rows = [line.split("\t") for line in lines if line and not line.startswith("#")]
    assert [row[5] for row in rows] == ["session", "prefs", "old"]  # `api` has no domain
    by_name = {row[5]: row for row in rows}
    assert by_name["session"][:5] == ["shop.example.com", "FALSE", "/", "TRUE", "0"]
    assert by_name["prefs"][:4] == [".example.com", "TRUE", "/account", "FALSE"]
    assert int(by_name["prefs"][4]) > time.time()
    restored = Cookies()
    restored.load(target)
    assert facts(restored) == [fact for fact in facts(jar) if fact[0] != "api"]


def test_a_cookies_txt_written_by_curl(tmp_path: Path) -> None:
    later = int(time.time()) + 3600
    target = tmp_path / "jar"
    target.write_text(
        "# Netscape HTTP Cookie File\n"
        "# https://curl.se/docs/http-cookies.html\n"
        "\n"
        f"#HttpOnly_shop.example.com\tFALSE\t/\tTRUE\t{later}\tsid\tabc\n"
        f".example.com\tTRUE\t/\tFALSE\t0\tlang\tde\n"
        f"example.com\tFALSE\t/\tFALSE\t0\tempty\t\n"
        f"example.com\tFALSE\t/\tFALSE\t0\tnovalue\n"
        f"old.example.com\tFALSE\t/\tFALSE\t1\texpired\tx\n"
    )
    jar = Cookies()
    jar.load(target)
    assert facts(jar) == [
        ("empty", "", "example.com", "/", True, False, True),
        ("lang", "de", "example.com", "/", False, False, True),
        ("novalue", "", "example.com", "/", True, False, True),
        ("sid", "abc", "shop.example.com", "/", True, True, False),
    ]
    assert jar.header_for(URL("https://shop.example.com/")) == "sid=abc; lang=de"


def test_format_can_be_chosen(tmp_path: Path) -> None:
    jar = jar_with_everything()
    jar.save(tmp_path / "a.txt", format="json")
    jar.save(tmp_path / "b.json", format="netscape")
    assert (tmp_path / "a.txt").read_text().startswith("{")
    assert (tmp_path / "b.json").read_text().startswith("# Netscape")
    for name in ("a.txt", "b.json"):  # reading goes by the content, not the name
        restored = Cookies()
        restored.load(tmp_path / name)
        assert "session" in restored


# -- the client option ---------------------------------------------------------


def login_site(request: Request) -> Response:
    if request.url.path == "/login":
        return Response(200, headers={"set-cookie": "session=abc; Path=/"})
    return Response(200, json={"cookie": request.headers.get("cookie")})


def test_a_client_keeps_its_cookies_between_runs(tmp_path: Path) -> None:
    target = tmp_path / "session.json"
    site = "https://shop.example.com"
    with nextreq.Client(
        base_url=site, transport=MockTransport(login_site), cookie_file=target
    ) as c:
        assert not target.exists()  # the first run: nothing to read yet
        c.get("/login")
    assert target.exists()
    # The next run of the program is logged in already.
    with nextreq.Client(
        base_url=site, transport=MockTransport(login_site), cookie_file=target
    ) as c:
        assert c.get("/me").json() == {"cookie": "session=abc"}
        del c.cookies["session"]
    # Logging out is kept as well.
    with nextreq.Client(
        base_url=site, transport=MockTransport(login_site), cookie_file=target
    ) as c:
        assert c.get("/me").json() == {"cookie": None}


def test_cookies_given_to_the_client_come_on_top(tmp_path: Path) -> None:
    target = tmp_path / "session.json"
    saved = Cookies()
    saved.set("theme", "from-file")
    saved.set("only-in-file", "1")
    saved.save(target)
    with nextreq.Client(
        transport=MockTransport(login_site), cookie_file=target, cookies={"theme": "given"}
    ) as client:
        assert dict(client.cookies) == {"theme": "given", "only-in-file": "1"}


def test_a_client_without_the_option_writes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    with nextreq.Client(
        base_url="https://shop.example.com", transport=MockTransport(login_site)
    ) as c:
        c.get("/login")
    assert list(tmp_path.iterdir()) == []


async def test_async_client_keeps_its_cookies_between_runs(tmp_path: Path) -> None:
    target = tmp_path / "cookies.txt"
    site = "https://shop.example.com"

    async def handler(request: Request) -> Response:
        return login_site(request)

    async with nextreq.AsyncClient(
        base_url=site, transport=MockTransport(handler), cookie_file=target
    ) as client:
        await client.get("/login")
    assert target.read_text().startswith("# Netscape")
    async with nextreq.AsyncClient(
        base_url=site, transport=MockTransport(handler), cookie_file=target
    ) as client:
        assert (await client.get("/me")).json() == {"cookie": "session=abc"}


def test_live_cookies_survive_a_new_client(server: LiveServer, tmp_path: Path) -> None:
    target = tmp_path / "session.json"
    with nextreq.Client(base_url=server.url, trust_env=False, cookie_file=target) as client:
        client.get("/cookies/set?session=abc")
    with nextreq.Client(base_url=server.url, trust_env=False, cookie_file=target) as client:
        assert client.get("/cookies").json() == {"cookies": {"session": "abc"}}
    with nextreq.Client(base_url=server.url, trust_env=False) as client:
        assert client.get("/cookies").json() == {"cookies": {}}


# -- Request.to_curl -----------------------------------------------------------


def curl(request: Request, **options: bool) -> list[str]:
    """The command split the way a shell would split it (comments dropped)."""
    return shlex.split(request.to_curl(**options), comments=True)


def test_a_plain_get() -> None:
    request = Request("GET", "https://api.example.com/items", params={"q": "a b", "n": "1"})
    assert request.to_curl() == "curl 'https://api.example.com/items?q=a+b&n=1'"


def test_headers_and_a_json_body() -> None:
    request = Request(
        "POST",
        "https://api.example.com/items",
        headers={"X-Trace": "it's 1"},
        json={"name": "O'Brien"},
    )
    assert curl(request) == [
        "curl",
        "-X",
        "POST",
        "https://api.example.com/items",
        "-H",
        "x-trace: it's 1",
        "-H",
        "content-type: application/json",
        "--data-raw",
        '{"name":"O\'Brien"}',
    ]


def test_secrets_are_left_out_unless_asked_for() -> None:
    request = Request(
        "GET",
        "https://api.example.com/me",
        headers={"Authorization": "Bearer s3cret", "X-API-Key": "k3y", "Accept": "text/plain"},
        cookies={"session": "abc"},
    )
    request.headers["cookie"] = "session=abc"  # as the client sets it when it sends
    shared = request.to_curl()
    assert "s3cret" not in shared and "k3y" not in shared and "abc" not in shared
    assert curl(request)[2:] == [
        "-H",
        "authorization: REDACTED",
        "-H",
        "x-api-key: REDACTED",
        "-H",
        "accept: text/plain",
        "-H",
        "cookie: REDACTED",
    ]
    runnable = curl(request, redact=False)
    assert "authorization: Bearer s3cret" in runnable
    assert "x-api-key: k3y" in runnable and "cookie: session=abc" in runnable


@pytest.mark.parametrize(
    ("method", "flags"),
    [("HEAD", ["--head"]), ("DELETE", ["-X", "DELETE"]), ("PUT", ["-X", "PUT"]), ("GET", [])],
)
def test_the_method(method: str, flags: list[str]) -> None:
    request = Request(method, "https://api.example.com/x")
    assert curl(request) == ["curl", *flags, "https://api.example.com/x"]


def test_form_data_and_what_curl_does_itself() -> None:
    request = Request(
        "POST",
        "https://api.example.com/login",
        headers={"Accept-Encoding": "gzip, br"},
        data={"user": "ann", "note": "a&b"},
    )
    command = curl(request)
    assert "--compressed" in command  # in place of the Accept-Encoding header
    assert not any(part.startswith(("accept-encoding", "content-length")) for part in command)
    assert command[-2:] == ["--data-raw", "user=ann&note=a%26b"]


def test_bodies_that_are_not_shown() -> None:
    binary = Request("POST", "https://api.example.com/upload", content=b"\x89PNG\x00\xff")
    text = binary.to_curl()
    assert text.endswith("# the body is 6 bytes of binary data and is not shown")
    assert "--data" not in text and curl(binary)[:3] == ["curl", "-X", "POST"]

    def pieces() -> Iterator[bytes]:
        yield b"a"

    streamed = Request("PUT", "https://api.example.com/upload", content=pieces())
    assert streamed.to_curl().endswith("# the body is streamed and is not shown")
    assert curl(streamed)[:3] == ["curl", "-X", "PUT"]


def test_a_header_without_a_value() -> None:
    request = Request("GET", "https://api.example.com/", headers={"X-Empty": ""})
    assert curl(request) == ["curl", "https://api.example.com/", "-H", "x-empty;"]


def test_the_request_of_a_response_shows_what_was_sent(server: LiveServer) -> None:
    with nextreq.Client(base_url=server.url, trust_env=False, auth=("ann", "pw")) as client:
        client.get("/cookies/set?session=abc")
        response = client.post("/echo", json={"a": 1})
    assert response.request is not None
    command = curl(response.request, redact=False)
    assert command[:3] == ["curl", "-X", "POST"]
    assert command[3] == f"{server.url}/echo"
    assert "cookie: session=abc" in command
    assert any(part.startswith("authorization: Basic ") for part in command)
    assert command[-2:] == ["--data-raw", '{"a":1}']
    assert "REDACTED" in response.request.to_curl()
