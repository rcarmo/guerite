# `guerite-state`

Standalone Rust state slice for the Guerite monitor. It ports the monitor's persisted files and pure state decisions without Docker, notifications, environment mutation, or implicit clocks.

## Runtime API

- `StatePaths::from_primary` reproduces Python's exact `str.replace(".json", ...)` derivation for the primary health, `_known`, and `_upgrade` files.
- `StateStore::load` returns a `LoadReport` containing usable state plus structured read, JSON, schema, or ignored-entry evidence. Missing files are normal and produce an empty state with no issue.
- `StateStore::save_health`, `save_known_containers`, and `save_upgrades` atomically replace one Python-compatible JSON file. Ordinary `save_all` uses `HealthFileCreation::PreserveAbsent`: an empty, absent primary is skipped, but an existing primary is atomically replaced with `{}` to clear stale state. `save_all_with_health_policy(..., AlwaysCreate)` retains the explicit old/debug behavior. Both reject alias paths and attempt the applicable slices best-effort, reporting every failure. This makes a primary path without `.json` fail closed before any read or write.
- `FileOperations` is an injectable I/O boundary. `OsFileOperations` uses an unpredictable same-directory private temporary file with Unix mode `0600`, writes and `fsync`s its contents, atomically renames it, then `fsync`s the parent directory on Unix.
- `MonitorState` owns the health, known-container, restart/backoff, action, and upgrade state. No module or process globals are used.
- `health_gate`, `restart_gate`, `action_gate`, `register_restart_failure`, and `pending_retry_action` take all time/configuration explicitly and return decision/effect evidence.
- `observe_known_containers`, `stalled_upgrades`, `complete_stalled_recovery`, `manual_upgrade_resolved`, `resolve_recovery_base_name`, and the recovery-name functions cover the pure recovery logic needed by the eventual monitor. Signed limits and timestamp additions are checked/clamped deterministically; recovery completion clears state using the supplied live-or-fallback resolved name rather than a stale persisted base.

## Python compatibility

The persisted schemas are:

- primary file: `{container_id: ISO_datetime}`
- `_known.json`: `{container_ids: [...], container_names: [...]}`
- `_upgrade.json`: `{container_id: {status, original_image_id?, target_image_id?, base_name?, started_at?}}`

Load and save are checked in both directions against the repository's real Python `guerite.monitor` in isolated temporary directories. Valid entries survive alongside malformed entries. Python writes accepted by the crate include UTC and offset-aware RFC 3339 datetime values; writes use the Python-generated `T...+00:00` form with zero or six fractional digits.

Python only persists health, known-container, and upgrade state. Restart failure/backoff, pending actions, cooldowns, in-flight actions, notification suppression, and pending detections remain process-local in this crate, matching the current Python design. Durable upgrade journals continue calling `save_upgrades` directly, so the ordinary primary-health omission cannot weaken journal writes. Assembly shutdown and scan-cycle flushes can share `save_all` safely.

## Deliberate limits

- The persistence API does not create parent directories, contact Docker, or execute monitor recovery; those remain integration responsibilities. File data and the Unix parent directory are synchronized. If the post-rename directory `fsync` fails, the error is reported even though the replacement may already be visible, making the durability uncertainty explicit.
- Naive datetimes, leap seconds, and malformed persisted field types are ignored and reported as invalid entries. This avoids later aware/naive comparison failures and is stricter than Python's dataclass construction, which does not enforce field types.
- JSON object/array ordering and whitespace are normalized rather than byte-for-byte stable; schemas and parsed values are the compatibility contract.
- Recovery numeric captures stay lexical, matching Python's regex and arbitrary-size integer recognition without a Rust integer-conversion limit.

## Verification

```sh
cargo fmt --check
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo test --locked
cargo oil test --locked
```
