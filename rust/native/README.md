# Guerite native settings slice

This crate is the first runtime-ready Rust slice of Guerite. It ports `guerite/config.py`'s `Settings` data model and environment-loading behavior without replacing the Python application, contacting Docker, opening sockets, or sending telemetry.

## Use

Production code should call `load_settings()`, which returns `Result<Settings, InvalidEnvironment>`. It snapshots only known Guerite settings from the process environment and fails closed if any known value is not valid Unicode. In particular, an invalid `DOCKER_HOST` cannot silently become the default Docker socket.

Tests and embedders should prefer the infallible `load_settings_from()` with an `Environment` implementation. Closures implementing `Fn(&str) -> Option<String>` work directly, so tests do not mutate the process-global environment. `Settings` has a custom `Debug` implementation that redacts token, user, and webhook values.

The dumper in `examples/dump_settings.rs` deliberately refuses normal invocation. The parity harness opts in with `GUERITE_NATIVE_PARITY_DUMP=1` and supplies isolated synthetic values through the `GUERITE_NATIVE_PARITY_` prefix. It never reads live `DOCKER_HOST`, `GUERITE_*`, or similarly named secret-bearing variables.

## Verification

From this directory:

```sh
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --locked
cargo oil test
python3 tools/check_parity.py
```

A custom target directory is supported directly:

```sh
CARGO_TARGET_DIR=/tmp/guerite-native-target python3 tools/check_parity.py
```

The parity tools ask `rustc` for the host triple, perform locked Cargo builds for that target, and take executable paths from Cargo JSON rather than assuming a `target/...` layout. `check_parity.py` loads the same isolated cases through the repository's real Python `guerite.config.load_settings()` and compares all 51 `Settings` fields. It covers defaults, explicit overrides for every environment-backed setting, Python C0 whitespace, duplicates, `all` notifications, malformed integers, empty optional strings, and negative optional timeouts.

`check_monitor_parity.py` drives `examples/policy_probe.rs` with effect-free JSON fixtures and compares each decision with the real `guerite.monitor` / `guerite.__main__` functions. Dependency readiness is exercised through real `run_once()` with Docker effects mocked, so the oracle observes whether the action branch is reached rather than mirroring the Rust calculation. Event cases are additionally checked against the existing `rust/is-monitored-event-rs` pilot when its ignored PyO3 binary has been built; a fresh checkout skips that optional cross-check without failing and reports why.

The harness re-executes into `.venv/bin/python` at most once when Python dependencies are missing, with actionable setup errors if the environment is absent or still incomplete. It covers mode and subsecond action/backoff gates, image inspection distinctions, empty values, cron cleaning, Compose/dependency behavior, health/grace, recovery-name nesting, event filtering, cycles, malformed signed timestamps, and null Docker links. Acyclic topological order is compared by validity rather than an arbitrary set-iteration order; cycle fallback remains exact.

```sh
python3 tools/check_monitor_parity.py
```

## Monitor policy interface

`guerite_native::monitor` contains reusable pure functions over `ContainerView`, `Labels`, `DockerEvent`, and `ContainerModes`; it does not depend on the Docker Python/Rust SDK. The main entry points are:

- `label_bool`, `resolve_container_modes`, `action_allowed`, and `backoff_allowed` for gates;
- `short_id`, `needs_update`, `inspect_needs_update`, `get_image_reference`, and `image_display_name` for image identity;
- `clean_cron_expression`, `strip_guerite_suffix`, and `base_name` for normalized policy inputs;
- `link_dependencies`, `label_dependencies`, `dependencies_ready`, `topological_order`, and `order_by_compose` for dependency policy;
- `health_class`, `is_unhealthy`, and `started_recently` for health decisions;
- `is_monitored_event` for Docker event filtering.

These functions return decisions or normalized values only. Future runtime code remains responsible for Docker calls, timestamps/state persistence, and notifications.

## Compatibility and deliberate boundaries

- The minimum supported Rust version is 1.85, matching the 2024 edition. The checked toolchain was Rust 1.100.1.
- String operations follow Python's `str.strip()`/`str.split()` whitespace behavior, including U+001C through U+001F, rather than assuming `char::is_whitespace()` is identical to Python.
- Rust numeric fields use `i64`; Python `int` is arbitrary precision. Values outside `i64` fall back like malformed integers. Python Unicode decimal digits and non-ASCII whitespace accepted by `int()` are documented edge limits until a complete Unicode decimal implementation is justified. U+001C through U+001F are intentionally **not** accepted as integer whitespace, matching Python's integer parser rather than `str.strip()`.
- Unicode case conversion and classification use the Rust standard library's toolchain-defined Unicode tables. The real-oracle parity checks currently ran with Python 3.14.4 and Unicode 16.0.0; characters newly classified by a different Python or Rust Unicode version can require refreshed fixtures. No fabricated version-independent claim is made.
- Python may represent non-UTF-8 Unix environment bytes with surrogate escapes. The native process path explicitly rejects any such value in a known setting instead of replacing it or falling back. Lossless byte-host policies remain outside this slice.
- Action/backoff gates use integer Unix **microseconds** with names that state the unit, matching Python's datetime precision. There is one gate calculation rather than parallel second/microsecond APIs. Started-at parsing uses Docker-style ISO-8601 strings and truncates nanoseconds to Python's six fractional digits. It intentionally rejects malformed signed date components and does not implement every extension accepted by `datetime.fromisoformat()` (for example subsecond timezone offsets).
- `dependencies_ready` unions link and label dependencies, ignores names absent from the monitored input, and checks running/health state only for known monitored containers. This matches `run_once()` rather than treating dependencies as a completion set.
- `needs_update` compares known image-ID values. `inspect_needs_update` retains `Ok(None)` versus `Err(ImageInspectionError)`, because Python returns false on a Docker inspect exception while a future native adapter may also need to log or propagate it. A caller must not silently convert an inspect failure to a genuine unchanged ID.
- Compose groups are derived only from the canonical `com.docker.compose.project` label, matching `_compose_project()`. Nullable Docker `HostConfig.Links` decodes as an empty list; other malformed probe/container payloads fail with an explicit decode error rather than becoming a default object.
- Topological results for acyclic graphs are valid dependency-first orders, but independent-node ordering is deterministic in Rust and not guaranteed to match Python's hash-randomized set pop order.
- Event filtering uses typed valid mapping views. The Python pilot's exception behavior for malformed container settings (for example `Actor: null`) is left at the JSON/SDK adapter boundary rather than hidden by coercion.
- Container names and labels are copied as values. Docker and network integrations remain outside this slice.
