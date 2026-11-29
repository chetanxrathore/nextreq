# Changelog

## 0.9.1 - 2026-11-29

### Fixed

- **The cookie jar is safe to share between threads.** With one client used from
  several threads, a response that set a cookie while another thread was building a
  `Cookie` header could fail the request with `RuntimeError: dictionary changed size
  during iteration`. `Cookies` now guards the jar with a lock. Found by running the
  whole suite on free-threaded Python 3.14, where it showed up at once.

### Changed

- The benchmarks were run again for 0.9.0 (the published numbers were from 0.2.0).
  Throughput is within 1 to 4% of 0.2.0 in every scenario, and peak memory is about
  5 MB higher. `benches/RESULTS.md` and the tables in the README are refreshed.
- Every public method and property now has a docstring (58 were missing one).

### Tests

- The whole suite passes on free-threaded CPython 3.14 with the GIL off, and CI has
  a job for it (not required yet).
- `tests/test_api_surface.py` checks what is written twice and has to stay in step:
  the public methods and options of `Client` and `AsyncClient`, the pipeline steps of
  the two, the type stubs against the compiled extension, and the export lists.

## 0.9.0 - 2026-11-29

This is the first release on PyPI that contains the changes listed under 0.8.0.

### Added

- **Cookies in a file between runs.** `Client(cookie_file="session.json")`, on either
  client, reads the cookies when the client is created and writes them when it is
  closed, so a program stays logged in from one run to the next.
  - `Cookies.save(path)` and `Cookies.load(path)` do the same by hand.
    `load(path, missing_ok=True)` accepts a file that is not there yet.
  - Two formats: JSON, which keeps everything, and the `cookies.txt` format of curl
    and browser export extensions (`format="netscape"`, or a path ending in `.txt`).
    `load()` recognises the format from the content.
  - The file is created readable by its owner only, replaces an older file in one
    step, and holds no expired cookies.
- **A failure rate for the circuit breaker.**
  `CircuitBreaker(failure_rate=0.5, window=60, min_requests=20)` also opens a circuit
  when that share of a host's requests failed within the window, once enough requests
  have ended in it. This catches a host that fails often but never several times in
  a row. Off unless `failure_rate` is given; `failures` in a row still applies.
- **OAuth 2.0 client credentials.**
  `auth=OAuth2ClientCredentials(token_url, client_id, client_secret, scope=...)`, on
  either client, fetches an access token from the authorization server and sends it
  as a Bearer token.
  - The token is fetched when the first request needs it and again shortly before it
    expires (`leeway`, 30 seconds by default). A `401` from the API fetches a new
    token and sends the request once more.
  - Requests that need a token at the same moment fetch one between them, in threads
    and in tasks. The wait counts against `Timeout(total=...)`.
  - `client_auth="body"` sends the credentials as form fields; `extra=` adds form
    fields such as `audience`. `auth.token`, `auth.fetches` and `auth.invalidate()`.
  - The token request gets none of the client's default headers or parameters. It
    does go through the client's retries, rate limit, circuit breaker and hooks, and
    it works for WebSocket handshakes.
  - A token endpoint that refuses raises `OAuth2Error`, with `.error`,
    `.description` and `.response`.
- **Auth flows that can wait.** `Auth.sync_auth_flow()` and `Auth.async_auth_flow()`
  are what `Client` and `AsyncClient` run. By default both run `auth_flow()`, so
  existing schemes are unchanged. A scheme that needs to block or `await` inside its
  flow, for a lock or a call of its own, overrides the two.
- **`Request.to_curl()`**: the request as a `curl` command, for a shell or a bug
  report. Credentials, cookies and API-key headers are written as `REDACTED` unless
  `redact=False` is passed.
- `CircuitBreaker.failure_rate`, `.window` and `.min_requests`.

### Fixed

- The Wheels workflow now fails when the tag does not match the version in
  `Cargo.toml`, or when `CHANGELOG.md` has no heading for that version. Before, such a
  tag built the previous version again, skipped every upload as already existing, and
  reported success.

## 0.8.0 - 2026-11-29

Tagged, but not published: the tag was made while `Cargo.toml` still said 0.7.0, so
no 0.8.0 was uploaded to PyPI. These changes are part of 0.9.0.

### Added

- **The total timeout covers streamed bodies and downloads.** With `stream()` and
  `stream=True`, `Timeout(total=...)` keeps running while the body is read:
  `iter_bytes()`, `iter_lines()`, `iter_sse()`, `read()` and their async forms raise
  `TotalTimeout` when the time is up. `download()` counts as one call, so the limit
  covers the whole file, including every time a broken connection is picked up
  again; a pause that does not fit into the time left is not started.
- **Identical requests share one fetch.** With a cache, requests for the same
  response that are made at the same moment (by threads, by tasks, by `gather()`, or
  by several clients that use one `Cache`) send one request; the others wait for its
  answer and get it with `from_cache` set.
  - Requests share only if their credentials, their cookies and the headers named
    by `Vary` are the same. A request that sends its own `Cache-Control` does not
    wait, and a streamed request is not waited for.
  - A response that may not be stored, an error status of 500 or above and a failed
    request are not shared: the requests that waited then ask for themselves. URLs
    that answer with responses that cannot be stored are remembered, so later
    requests for them do not wait.
  - The wait counts against `Timeout(total=...)` and takes no rate-limit slot.
  - `cache.shared` counts the requests answered this way; `Cache(coalesce=False)`
    turns it off.
- **`stale-while-revalidate`** (RFC 5861). A stored response that carries the
  directive is returned at once while it is within that window past its lifetime,
  and is checked with the server in the background.
  - `Cache(stale_while_revalidate=300)` sets a window for responses without the
    directive; `stale_while_revalidate=False` switches the behaviour off.
  - One check runs per response at a time, in a daemon thread (`Client`) or a task
    (`AsyncClient`, cancelled by `aclose()`). A check that fails changes nothing.
  - Not applied to a response marked `must-revalidate` or `no-cache`, to a request
    that sends its own `Cache-Control`, or while a cassette is recording or
    replaying.

### Changed

- A streamed body that is still being read when the total timeout runs out now
  raises `TotalTimeout`. Until now the total ended when the headers arrived. A
  stream that is meant to stay open should not have a total: leave it off, or pass
  `timeout=Timeout(total=None)` for that request.
- A cache file that has been closed is not opened again: after `Cache.close()` the
  cache stores and finds nothing.

## 0.7.0 - 2026-11-29

### Added

- **A time limit for a whole call.** `Timeout(total=20)` bounds everything one call
  does: waiting for a rate-limit slot and for a free connection, every attempt,
  redirect and authentication round trip, the pauses between retries, and reading
  the body. When the time runs out the call raises `TotalTimeout`, a
  `TimeoutException`.
  - A retry whose pause does not fit into the time left is not started; the call
    returns the last response or raises the last error at once.
  - A request that would have to wait for its rate-limit slot longer than the time
    left fails at once and does not use the slot.
  - With `Cache(stale_if_error=...)` a stored response stands in when the time runs
    out.
  - `total` is off unless it is given; `Timeout(10)` still sets the four phases only.
    For a streamed response it covers the time until the headers arrive.
- **Circuit breaker.** `Client(circuit_breaker=CircuitBreaker(failures=5, reset_after=30))`,
  or `circuit_breaker=True`, on either client. After that many failures in a row,
  requests to the host raise `CircuitOpen` at once instead of being sent. After
  `reset_after` seconds one request tries the host and closes the circuit if it
  succeeds.
  - Connection errors, timeouts and responses with status 500, 502, 503 or 504
    count as failures (`statuses=` changes the list). Every host has its own circuit.
  - `breaker.state(url)`, `breaker.reset()`, and `on_change=` for logging or metrics.
  - One breaker can be shared by several clients, sync or async, and by threads.
  - A refused request takes no rate-limit slot, is not retried, and is answered from
    the cache when `stale_if_error` allows it.
- `Timeout.total`, and `CircuitOpen.origin` and `CircuitOpen.retry_after`.

## 0.6.0 - 2026-11-28

### Added

- **Record and replay for tests.** `Cassette("tests/cassettes/x.json")` records real
  exchanges to a JSON file on the first run and answers from it afterwards.
  - `with Cassette(path):` covers every client that uses the network inside the
    block, including `nextreq.get()`, so the code under test needs no change.
    `Client(cassette=path)` and `AsyncClient(cassette=path)` cover one client.
  - Modes `"once"` (default), `"replay"`, `"record"` and `"append"`. A request that
    is not recorded raises `CassetteMiss`, an `AssertionError`.
  - Matching on any of `"method"`, `"url"`, `"path"`, `"query"` and `"body"`. Each
    recording is replayed once, in order, unless `allow_repeats=True`.
  - `Authorization`, cookies and API-key headers are written as `REDACTED`.
    `redact_headers`, `redact_query` and `before_record` control what is kept.
  - A replay runs the whole client pipeline (redirects, cookies, auth, retries, the
    cache) and does not wait for a rate limit or between replayed retries.
  - `cassette.played`, `cassette.recorded`, `cassette.interactions` and
    `cassette.assert_all_played()`.
- **`Response.from_cassette`**: `True` when a cassette replayed the response.

## 0.5.0 - 2026-11-28

### Added

- **HTTP caching.** `cache=True` on either client keeps responses in memory and reuses
  them as the HTTP caching rules (RFC 9111) allow; `cache="http.db"` keeps them in a
  file between runs; `cache=Cache(...)` sets the options.
  - A response is reused while its `Cache-Control: max-age` or `Expires` lasts, and
    then checked with `If-None-Match` / `If-Modified-Since`; a `304` renews it.
  - `Vary`, `no-store`, `no-cache`, `must-revalidate`, `Age` and the request
    directives `no-cache`, `no-store`, `max-age`, `min-fresh`, `max-stale` and
    `only-if-cached` are honoured.
  - `POST`, `PUT`, `PATCH` and `DELETE` remove what is stored for their URL.
  - Responses are kept apart by `Authorization`. Request credentials, cookies and
    `Set-Cookie` are not written to the cache.
  - `Cache(default_ttl=...)` covers APIs that send no caching headers,
    `Cache(stale_if_error=...)` returns the last good answer when the server is down
    or answers 500, 502, 503 or 504 (after the request's retries), and
    `Cache(heuristic=True)` adds the browsers' `Last-Modified` rule.
  - `cache.hits`, `cache.revalidations`, `cache.misses`, `cache.delete(url)` and
    `cache.clear()`.
- **`Response.from_cache`**: `True` when the body came from the cache.

### Changed

- With a cache and a rate limit on the same client, request hooks run before the
  rate-limit wait, because the cache has to see the request the hooks produce. A
  response served from the cache does not use up the rate limit.

## 0.4.0 - 2026-11-28

This release adds what a program needs around the request itself when it works with a
real API: rate limits, pagination, JSON Lines and downloads.

### Added

- **Client-side rate limiting.** `rate_limit=10` (requests per second) or
  `rate_limit=RateLimit(600, per=60, burst=5)` on either client. Requests beyond the
  limit wait for their turn, evenly spaced. One `RateLimit` can be shared between
  clients and threads.
- **`paginate()`** on both clients: follows `Link: rel="next"` by default, or a
  `next_page` function that returns a URL, query parameters, or a `Request`.
- **`Response.links`**: the parsed `Link` header, keyed by relation, with absolute
  URLs.
- **JSON Lines:** `Response.iter_json_lines()` and `aiter_json_lines()`, with an
  optional `model=` for typed items.
- **`download()`** on both clients and as `nextreq.download()`. The body is streamed to
  a `.part` file and renamed when complete. With `retries`, a connection that breaks
  mid-body is continued with `Range`; with `resume=True`, a `.part` file from an
  earlier run is continued. `If-Range` guards against a file that changed.
- **Unix domain sockets:** `Client(uds="/var/run/docker.sock")`, for HTTP requests and
  WebSockets (not on Windows).

### Fixed

- The 0.3.0 heading in this file had a doubled `##`.

## 0.3.0 - 2026-11-25

This release closes the gaps that were left in the test transports, in WebSockets and
in Digest authentication.

### Added

- **Streamed request bodies reach in-process applications as a stream.** With
  `ASGITransport` the application receives one `http.request` message per chunk, and
  with `WSGITransport` it reads them from `wsgi.input`, both only as fast as it asks.
- **WSGI applications are streamed through `AsyncClient`.** The application runs in a
  worker thread of its own for as long as the response is open, instead of being
  buffered.
- **WebSockets through `https://` proxies**: TLS to the proxy, `CONNECT` inside it,
  and for `wss://` a second TLS session to the server inside the tunnel.
- **Authentication flows on the WebSocket handshake.** `DigestAuth` and custom
  `auth_flow` classes now answer a challenge on `client.websocket(...)`.
- **`WebSocketError.response`**: the server's answer (status, headers, body) when it
  refuses a handshake.
- **Digest `qop=auth-int`**, which also signs the request body.
- Custom transports can set `streams_requests = True` to receive streamed request
  bodies as a stream.

### Changed

- `AsyncClient` reads upload files in a worker thread, so a slow disk no longer
  stalls the event loop.
- A one-shot streamed body (a generator) sent to an ASGI or WSGI application is no
  longer retried and cannot follow a `307`/`308` redirect, exactly as on the network.
  Before, the test transports read the body into memory first, which hid this.
- With `ASGITransport` and `WSGITransport`, `request.content` is empty for a streamed
  body; read `request.stream` instead. `MockTransport` still reads the body into
  `request.content`.
- A WebSocket handshake that is refused while a `DigestAuth` (or another flow-based
  auth) is configured used to be sent without credentials; it is now authenticated.
- CI: the Windows job is required, and the workflows use Node 24 versions of the
  GitHub actions.

### Still not supported

See "Limitations" in the README: HTTP/3 needs a custom build, there is no
NTLM/Negotiate auth, and `max_connections` counts connections in use.

## 0.2.0 - 2026-11-20

This release removes most of the limitations listed for 0.1.

### Added

- **Streamed uploads.** `content=` accepts generators, async generators and open
  files, and `files=` streams open files. Chunks are pulled as the connection takes
  them, so memory use no longer grows with the size of the upload. Seekable files
  and re-iterable bodies are replayed for retries and `307`/`308` redirects.
- **Blocking WebSockets:** `Client.websocket()` returns a `SyncWebSocket`.
- **WebSocket compression:** `compression=True` offers permessage-deflate (RFC 7692).
- **WebSockets through proxies:** `http://` (CONNECT) and `socks5://` proxies, the
  proxy environment variables and `NO_PROXY`.
- **`DigestAuth`** (RFC 7616) and response-aware auth flows: subclass `Auth` and
  implement `auth_flow`.
- **In-process transports stream.** `ASGITransport` and `WSGITransport` deliver the
  application's response as it is produced, and `ASGITransport` runs lifespan events
  (`lifespan="auto" | True | False`).
- **Fork safety.** After `os.fork()` the child starts its own I/O runtime and
  connection pools, so clients created before the fork keep working.
- **Public Suffix List** in the cookie jar: a site can no longer set a cookie for a
  whole suffix such as `co.uk` or `github.io`.
- `Request.stream`, `Request.read()` / `aread()` and the `RequestStream` type.

### Changed

- A generator passed as `content=` is now sent with chunked transfer encoding
  instead of being joined in memory. Pass `bytes` (or a `list` of chunks) to keep a
  `Content-Length`, or set the header yourself.
- A request with a one-shot streamed body is not retried, and a redirect that would
  need the body again raises `StreamConsumed`.
- `ASGITransport` runs the application's lifespan by default; pass `lifespan=False`
  for the old behaviour. A bare ASGI application is offered a `lifespan` scope
  before its first request, as a real server would do.
- The default limit for a received WebSocket message is 64 MiB.
- The WebSocket implementation moved from `tokio-tungstenite` to `yawc`, and the
  extension no longer depends on `pyo3-async-runtimes`: every awaitable is resolved
  through the batching loop bridge.

### Still not supported

See "Limitations" in the README: HTTP/3 needs a custom build, there is no
NTLM/Negotiate auth, and `max_connections` counts connections in use.

## 0.1.1

- Package metadata: author, licence expression, provenance attestations on PyPI.

## 0.1.0

- First release.
