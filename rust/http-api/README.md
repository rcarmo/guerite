# Guerite HTTP API component

`guerite-http-api` is a bounded native replacement for the HTTP boundary currently implemented by
`HttpServer` in `guerite/monitor.py`. It is intentionally not the monitor, scheduler, Docker client,
or complete service.

## Contract

- `HttpApiConfig` carries the already-parsed bind, enablement, bearer-token, and metrics settings.
  An empty bearer token is treated as disabled, matching Python's falsy-token check.
- `HttpApi::route` is the direct, testable request router. `HttpApi::router` adapts it to Axum and
  `HttpApi::start` binds only when `enabled` is true.
- `UpdateSink` is the neutral application boundary. `CallbackUpdateSink` adapts a non-blocking
  callback; `CoalescedUpdateSignal` provides an Event-like pending bit and one observable wake-up
  until `take_pending` or `wait` consumes it.
- `MetricsSource` supplies live values. `MetricsStore` is a thread-safe mutable implementation for
  monitor assembly, while a `MetricsSnapshot` can be used directly.
- `RunningServer::local_addr` exposes the bound address. `shutdown` allows five seconds for Axum
  graceful shutdown; `shutdown_with_timeout` accepts a caller deadline. At the deadline, accepted
  streams are explicitly closed and the serving task is aborted. Dropping the handle requests
  shutdown and closes accepted streams but cannot await task completion.

The accepted update sequence is: method dispatch, exact Bearer authentication, trigger callback,
then `202 scheduled`. Metrics checks the method first, metrics enablement second, and Bearer
authentication third. That ordering preserves Python's route and handler behavior.

## Behavioral surface

| Request | Result |
| --- | --- |
| `POST /v1/update` after exact auth | `202`, `scheduled`, one coalesced trigger |
| Any other method at `/v1/update` | `405`, `405: Method Not Allowed`, `Allow: POST` |
| `GET /v1/metrics` with metrics enabled | `200`, five live counters in Python order |
| `HEAD /v1/metrics` | Same headers/status as `GET`, empty wire body |
| Disabled metrics at `GET`/`HEAD /v1/metrics` | `404`, `metrics disabled`, before auth |
| Failed auth | `401`, `unauthorized` |
| Unknown path or trailing slash variant | `404`, `404: Not Found` |

All text bodies use `text/plain; charset=utf-8`. The path is exact; query strings do not change it.
Allowed-method ordering is `POST` and `GET,HEAD`, respectively.

## Verification

Use an external target directory to keep migration builds off the repository disk:

```bash
export CARGO_TARGET_DIR=/tmp/guerite-http-api-target
cargo fmt -- --check
cargo check --locked --all-targets
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
cargo oil test --locked
```

`tests/python_oracle.py` imports and runs the real `guerite.monitor.HttpServer` with mocked
settings, `metrics_snapshot`, wake, and trigger events. The Rust oracle test starts that fixture and
the native server on separate explicit loopback high ports. It compares 1,976 combinations covering
enablement/auth/metrics settings, ASCII and UTF-8 bearer bytes, encoded endpoint letters,
preserved encoded slashes, Unicode paths, query/trailing-slash forms, all standard non-CONNECT route
verbs, status, body, content type, content length, and `Allow`. It also checks that the real Python
server observed an accepted update through both mocked events. No Docker process, socket, or
notification destination is used. Set `GUERITE_PYTHON` to override the repository virtualenv.

## Intentional boundaries and transport differences

- This library receives parsed Rust settings; it does not read `GUERITE_*` environment variables.
  The future native settings layer remains responsible for environment fallback and `u16` port
  conversion.
- It exposes monitor effects through a trait rather than owning the two Python `threading.Event`
  objects. Service assembly must connect the accepted update to both scheduling-wake semantics and
  trigger ownership as its runtime requires.
- Axum/Hyper does not add Aiohttp's `Server: Python/...` header or its dynamic `Date` header. These
  implementation headers are outside the required Guerite wire contract. Status, body, content
  type, content length, `Allow`, route matching, and auth/method ordering are covered by the oracle.
- Bearer comparison operates on raw `HeaderValue` bytes. This matches Aiohttp's exact UTF-8 header
  string comparison without rejecting opaque bytes while parsing headers. Percent decoding is
  limited to path bytes; encoded `/` remains encoded so routing cannot gain a segment boundary.
- Direct router tests also cover `CONNECT`. The loopback client cannot express the authority-form
  request target consistently across Aiohttp and Hyper, so `CONNECT` is verified at the component
  boundary rather than in the transport oracle. Extension methods rejected by Aiohttp's parser may
  still reach the Axum route and receive the expected route-level `405`; malformed HTTP/parser-level
  behavior is not part of Guerite's handler contract.
- No TLS, reverse-proxy headers, CORS, or extra endpoints are added.

The production Rust binary is unchanged; this crate is ready for independent review and later
service assembly, not yet a cut-over.
