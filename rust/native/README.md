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

The parity tool asks `rustc` for the host triple, performs a locked Cargo build for that target, and takes the executable path from Cargo JSON rather than assuming a `target/...` layout. It loads the same isolated cases through the repository's real Python `guerite.config.load_settings()` and compares all 51 `Settings` fields. Cases cover defaults, explicit overrides for every environment-backed setting, Python C0 whitespace, duplicates, `all` notifications, malformed integers, empty optional strings, and negative optional timeouts.

## Compatibility and deliberate boundaries

- The minimum supported Rust version is 1.85, matching the 2024 edition. The checked toolchain was Rust 1.100.1.
- String operations follow Python's `str.strip()`/`str.split()` whitespace behavior, including U+001C through U+001F, rather than assuming `char::is_whitespace()` is identical to Python.
- Rust numeric fields use `i64`; Python `int` is arbitrary precision. Values outside `i64` fall back like malformed integers. Python Unicode decimal digits and non-ASCII whitespace accepted by `int()` are documented edge limits until a complete Unicode decimal implementation is justified. U+001C through U+001F are intentionally **not** accepted as integer whitespace, matching Python's integer parser rather than `str.strip()`.
- Unicode case conversion and classification use the Rust standard library's toolchain-defined Unicode tables. The real-oracle parity checks currently ran with Python 3.14.4 and Unicode 16.0.0; characters newly classified by a different Python or Rust Unicode version can require refreshed fixtures. No fabricated version-independent claim is made.
- Python may represent non-UTF-8 Unix environment bytes with surrogate escapes. The native process path explicitly rejects any such value in a known setting instead of replacing it or falling back. Lossless byte-host policies remain outside this slice.
- Container names and labels are copied as values. Docker and network integrations remain outside this slice.
