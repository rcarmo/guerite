# `guerite-lifecycle`

Fake-first asynchronous lifecycle protocol for the native Guerite migration. This standalone crate owns the operation sequence only; it does not contain or depend on a production Docker transport.

## Public interface

- `Lifecycle::recreate` follows Python `restart_container`: durable `in-progress` journaling, preflight and pre-check, pre-update hook, old rename, neutral create request, old stop, MAC-network attachment, new start, injected health wait, promotion, old removal, post-update/post-check hooks, and terminal persistence. A stop failure remains non-fatal only when no writable shared mount is identified.
- `Lifecycle::restart_in_place` models the Python scheduled `container.restart()` path with pre/post check hooks.
- `Engine` is an `async_trait` mutation boundary for inspect/create/rename/stop/start/restart/remove/network/exec/image operations. A later reviewed adapter can implement it without changing the state machine.
- `Clock` splits monotonic `now` from real-wall `wall_now`. `TokioClock` and `PollingHealthWaiter` are provided; the latter's `Default` interval is nonzero.
- `Lifecycle::with_journal_factory` injects `UpgradeJournalFactory`, which binds an `UpgradeJournal` to one immutable upgrade. Upgrades fail closed if `in-progress` cannot be durably saved before any hook or Engine effect. `StateUpgradeJournalFactory` atomically saves one caller-owned `MonitorState` through `StateStore` and restores memory if disk persistence fails.
- `CreateContainerRequest`, `ContainerInspection`, `NetworkAttachment`, hook requests, and inspections are neutral serde payloads. Complete config and host-config JSON survive for adapter reconstruction. `Mount::writable`/`mode` carry inspect evidence, and `ContainerInspection::has_writable_shared_mount` conservatively also reads `HostConfig.Binds`/`Mounts` when inspect mount metadata is incomplete.
- `LifecycleOutcome` reports success, rollback, or rollback failure; the failure point; hook observations; warnings; wall-clocked journal transitions; protected image IDs; and only genuinely obsolete old image IDs that became safe to release.

Rollback attempts to remove/rename the new container before restoring the old production name while the old can still be restored. It retries removal after moving a stuck new container to a failed name and starts a restored old container even when the earlier stop failed. After old removal and healthy promotion, a late hook failure retains the replacement and reports it as a survivor rather than destroying it. No image removal is performed here.

## Python behavior retained

- Hook API failures and non-zero exits are warnings. Exit `0` is completed; sysexits-compatible `75` is also accepted.
- Failure to stop the old container continues only when no writable shared bind/volume is identified. With a writable or ambiguous shared bind/volume, the already-created replacement is removed without volume deletion, rollback restores/starts the old container, and the new container is never started.
- Failure to remove the old container after promotion is non-fatal; it remains for stale rollback cleanup.
- Health is checked before the new container receives the production name.
- Post-update adapter incompatibility occurs after promotion/removal. The Rust protocol intentionally closes the old-Python hazard by retaining the healthy promoted replacement when the old is gone.
- Network cleanup disconnects already attached MAC networks before general new-container rollback.
- Upgrades durably emit real-wall-clocked `in-progress` before any effect and terminal `completed`/`failed` afterward. Journal failures are fail-closed and visible in the outcome.
- Empty MAC values are ignored, ordinary names containing `-guerite-` remain unchanged unless they are exact shared recovery suffixes, and hook warnings never include hook command text.

## Docker SDK compatibility boundary

This crate deliberately records two incompatibilities in the current Python source instead of pretending they work:

1. Python `_run_lifecycle_hook` passes `timeout=timeout_seconds` to `client.api.exec_start`. The current installed docker SDK rejects that keyword. `HookStartRequest` retains the timeout and documented Python call shape. A reviewed adapter must return `EngineErrorKind::AdapterIncompatible` if it cannot implement it exactly. Ordinary Engine API errors remain non-fatal hook warnings, while adapter incompatibility propagates like Python's uncaught `TypeError`.
2. Python `_build_create_kwargs` passes `shell=config.get("Shell")` to `client.api.create_container` when a source container has `Shell`. The current SDK rejects the keyword. `CreateContainerRequest::source_has_shell_config` makes this risk explicit. A reviewed adapter must fail with `AdapterIncompatible` unless it can establish a real compatible behavior; the crate does not silently drop `Shell` or invent an accepted native call.

The native neutral Engine trait is capable of avoiding docker-py keyword constraints later, but changing those behaviors requires a reviewed adapter parity decision rather than an undocumented library fix.

## Scope not implemented

There is no real Docker connection, registry pull, image removal/prune, action cooldown/backoff, dry-run/no-restart policy, secret/config recovery for swarm containers, endpoint priority fallback, or orchestration/reconnect code. Durable upgrade storage is injected; lifecycle never assumes an ambient state path. Pre-check/post-check placement relative to pull/due checks remains caller-owned. The trait includes `inspect_image` for a later adapter, but this crate intentionally never mutates an image: failed or surviving containers protect their old/target image IDs.

## Verification

All tests use a recording in-memory `Engine`; they do not open a Docker socket or contact a daemon:

- exact successful swap, hook, MAC attachment, health, promotion, and removal order;
- each primary rename/create/connect/start/health/promotion failure path;
- pre-check/pre-update/post-update failures and adapter-incompatibility classification;
- stop failure continuing for no/shared-read-only mounts, but fail-safe rollback with no new start for writable or ambiguous shared mounts;
- remove-new retry after a failed-name rename;
- rollback survivor reporting and old/target image protection;
- old restart after a failed stop;
- partial MAC attachment cleanup;
- injected clock plus polling health waiter;
- in-place restart and post-check hooks.

Run from this directory:

```bash
export CARGO_TARGET_DIR=/tmp/guerite-lifecycle-target
cargo fmt --check
cargo check --locked
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo test --locked
cargo oil build --locked
cargo oil test --locked
```
