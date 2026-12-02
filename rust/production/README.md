# Guerite production effects assembly

`guerite-production` is the first concrete effects adapter for the pure `guerite-scan` coordinator. It intentionally has no production binary and does not provide a daemon loop.

## Assembly interface

```rust
let settings = guerite_native::load_settings()?;
let client = guerite_docker::Client::connect(guerite_docker::ClientOptions {
    host: settings.docker_host.clone(),
    ..Default::default()
}).await?;
let lifecycle: Arc<dyn guerite_production::LifecycleService> =
    Arc::new(guerite_production::UnavailableLifecycle);
let engine = guerite_production::ProductionScanEngine::new(settings, client, lifecycle)?;
```

The engine implements `guerite_scan::ScanEngine` and composes:

- Docker label listing plus full container/image inspection;
- raw Docker container/image IDs, image references/tags, links, health, start state, labels, and healthcheck shape;
- image pulls split exactly like Docker SDK (`repository`, `tag`, digest, registry port, default `latest`), followed by image-ID inspection and old-image removal; failed post-pull inspection returns the same `None` fallback as Python's pull helper;
- `guerite-native` policy-compatible `ScanContainer` values;
- native Pushover/webhook fanout with Python-compatible title/body formatting delegated by `guerite-notify`;
- lifecycle restart/recreate/hook delegation through the injected `LifecycleService` using a `LifecycleInvocation`, full `ContainerInspection`, and the same mutable `MonitorState` owned by `Scan`;
- validated Python-compatible state paths, `load_state_snapshot()`, and explicit `save_state_snapshot(&MonitorState)` using the shared absent-health-preserving state policy; durable lifecycle upgrade writes remain on `save_upgrades`.
- `system_hostname()` for scheduled notification assembly captures the real OS hostname and falls back to `localhost` only when OS lookup fails or is empty; it never depends on the `HOSTNAME` environment variable.
- `ProductionScanEngine::announce_startup(entries, &clock).await` is the stable startup hook for assembly. Call it once after first container discovery and before effects. It returns exact `log_message`, normalized `rows`, optional Pushover-only `notification`, and a redacted `notification_warning`; it never reads wall time or dispatches webhook delivery.

`LifecycleService` is the runtime assembly seam. Its `action` and `recover` methods receive the authoritative state snapshot; action returns `ActionOutcome` so lifecycle event logs and success are captured by scan. A future Docker mutation adapter can implement it around `guerite-lifecycle::Lifecycle` and `guerite_lifecycle::Engine`. The captured `ContainerInspection` is the lifecycle crate's concrete neutral model. `UnavailableLifecycle` intentionally returns a fatal error rather than claiming mutations succeeded.

## Intentional blockers

- `ScanEngine::recover(stage, &mut MonitorState)` and `save(&MonitorState)` now receive the state owned by `Scan`. `ProductionScanEngine` delegates recovery to `LifecycleService` and saves through the Python-compatible state store; it never loads or owns a duplicate monitor database. `load_state_snapshot()` is used once by runtime assembly before the scan is created.
- `prune(request, &mut MonitorState)` is now part of the injected `LifecycleService` seam. The default implementation fails explicitly and `UnavailableLifecycle` is fail-closed; a production prune adapter receives the same authoritative state and may update it.
- `ScanEngine::save(&MonitorState)` is a best-effort background persistence boundary. `ProductionScanEngine` skips byte-identical repeated snapshots and reports disk failures as recoverable, so delivery or end-of-pass persistence failures do not hide scan outcomes. Mandatory upgrade journals remain a lifecycle concern: `StateUpgradeJournalFactory` must fail before Docker mutation and persist through the shared state/store; never downgrade its error to a recoverable background save failure.
- State-path hardening validates an absolute UTF-8 file path with an existing parent and rejects lexically aliased derived paths. `guerite-state::StateStore` additionally checks filesystem aliases before load/save; callers must still keep permissions and parent-directory ownership under deployment control. No symlink target or device-file policy is guessed.
- Docker read and pull/remove operations are wired through the real `ReadEngine` / `MutationEngine` client methods. Swap/create/restart/create-helper execution is still behind `LifecycleService` because `rust/docker` does not yet implement `guerite_lifecycle::Engine`.
- A concrete lifecycle adapter must bind `Lifecycle::with_journal_factory` to a `StateUpgradeJournalFactory` sharing the scan/runtime-owned state and state store, and reject upgrade effects before Docker mutation if journal persistence is unavailable. Do not create another state copy in that adapter; this crate already threads the authoritative state into `LifecycleService::action` / `recover`.
- The crate has no binary, daemon loop, credentials, or live-socket tests. Unit tests use private fake effect seams.

## Verification

```sh
cargo fmt --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked
cargo oil test --locked
```
