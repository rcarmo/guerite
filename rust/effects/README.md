# `guerite-effects`

Assembly-ready concrete effects service for the native Guerite migration. It is the integration point between the production scan, lifecycle state machine, Docker lifecycle transport, create-request materializer, upgrade journal, and recovery/prune policy.

## Stable interface

```rust
use guerite_effects::EffectsService;

# fn assemble(
#   client: guerite_docker::Client,
#   settings: guerite_native::Settings,
#   store: guerite_state::StateStore,
# ) -> Result<EffectsService, guerite_effects::EffectsError> {
let service = EffectsService::new(client, settings, store)?;
# Ok(service)
# }
```

`EffectsService` implements the reviewed `guerite_production::LifecycleService` signature:

- `action(invocation, &mut MonitorState) -> ActionOutcome`
- `prune(request, &mut MonitorState) -> PruneReport`
- `run_hook(request) -> Result<()>`
- `recover(stage, &mut MonitorState) -> Vec<String>`

Constructor injection is intentionally small and stable:

- `from_transport(...)` supplies a private/alternate `MutationEngine` while exercising the same production adapter path;
- `with_clock(...)` and `with_health_waiter(...)` control deadlines and durable wall time;
- `with_create_materializer(...)` replaces the create source;
- `with_options(...)` sets request/recovery/prune defaults.

## Assembly behavior

- **Restart:** uses Docker `POST /containers/{id}/restart?t=10`, not a swap, and clears authoritative restart state on success.
- **Recreate/health restart:** runs `guerite_lifecycle::Lifecycle` with the concrete Docker adapter and injected clock/health waiter.
- **Upgrade:** the caller retains its authoritative `MonitorState` across every await. A journal view is initialized from that state and persists `in-progress` before any hook/Docker mutation. On normal completion, the terminal effect is copied into caller state; on cancellation, caller memory is never emptied and the durable in-progress snapshot remains available to recovery. The service never loads a second deployment database.
- **Create:** `DockerCreateMaterializer` delegates to `guerite-create-config` with the negotiated API version. It reconstructs neutral lifecycle network input and uses the create crate's exact Engine request rather than reimplementing docker-py normalization. Mount and `HostConfig` fields retained by the caller's inspected state flow into the generated body.
- **Images:** successful actions expose normal production removal behavior to the outer scan. Active/failed upgrade state blocks prune and protects both original and target image IDs before any Docker read. Lifecycle rollback outcomes retain old/new protection and never authorize release on failure.
- **Prune:** the caller-owned `MonitorState` is used to protect upgrade images; private recovery policy plans stale rollback cleanup/protected image handling, then the same connected Docker mutation transport applies validated remove/prune operations.
- **Recovery:** stages with no upgrade/recovery state return before Docker list calls. Active recovery runs policy against cloned state and a complete snapshot retaining quarantined `-guerite-failed-` containers. Only a corresponding proved start commits that identity's authoritative transition. A partial failure marks only its unresolved container failed; earlier effects remain visible. A late start failure attempts to rename the container back. A `RecoveryRemove` is rejected before mutation without changing upgrade/backoff state.

## Fail-closed boundaries

Effects uses Docker's detached exec mode rather than pretending ordinary JSON can consume the non-detached connection-upgrade/multiplexed protocol. It creates the exec, starts it with `Detach=true`, and requires `Running=false` plus a numeric exit code under a bounded deadline. A numeric non-zero exit or definite start rejection is a warning. A timeout or transport failure after start is `Uncertain`. Uncertainty stores the exact unresolved exec ID; unrelated hooks cannot clear it. `action` refuses destructive work for a poisoned container, and the lifecycle Engine wrapper enforces the same rule for pre/post update hooks.

Recovery can promote a unique, persisted-identity-matched old/new orphan. Failed recovery names remain visible and are never hidden or promoted. Any `RecoveryRemove` plan is rejected before the first mutation. Prune removals are separate: immediately before deletion the adapter re-inspects the exact ID and requires the original temporary name, expected image ID, and `Running=false`. It then uses `force=false` and `v=false`; running, unknown, or changed candidates are refused.

The adapter does not use a live Docker socket. Proxy, registry credentials, production state paths, and hook execution are not invented by this crate.

## Private verification

The transcript tests use an in-memory `MutationEngine` replacement at the exact reviewed boundary. They cover:

- correct in-place Docker restart and restart-state clearing;
- recreate and health-restart swap paths;
- upgrade in-progress/terminal journal state, tracked new ID, and mount/HostConfig retention;
- detached pre-check/pre-update completion, `Running=false` plus numeric-exit proof, exact exec-ID poison, and action poisoning;
- zero `/containers/json?all=true` calls across three empty recovery stages;
- persisted-identity orphan promotion, quarantined Failed-container visibility, and partial-apply persistence;
- cancellation-safe authoritative state, exact blocked same-swap state retention, and no destructive recovery delete;
- failed-upgrade state protection before prune reads;
- protected rollback images, exact pre-delete reinspection across ID/name/image/running drift, non-force/non-volume remove, and image prune transcripts.

```bash
export CARGO_TARGET_DIR=/tmp/guerite-effects-target
cargo fmt --check
cargo check --locked
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo test --locked

export CARGO_TARGET_DIR=/tmp/guerite-effects-oak-target
cargo oil build --locked
cargo oil test --locked
```

## Remaining work

A production executable still needs to instantiate this service and pass the current `Client`, `Settings`, and `StateStore`. Effects intentionally uses detached hooks; applications requiring an attached byte stream remain out of scope. Recovery destructive removal remains fail-closed pending final recovery-effects approval. Notification and scan policy continue to belong to their existing crates.

The optional `replacement_id`, `old_temp_name`, and `replacement_temp_name` fields are a native-only extension to the Python-compatible upgrade object. Python ignores them on read but its existing `_save_upgrade_state` rewrites only the original five fields, so those proofs are lost if Python resumes ownership before recovery. Such a record is deliberately retained as legacy/manual. Other hold windows include an absent/stopped old canonical container, a running/paused/restarting replacement, inconsistent IDs/images/names, missing strict health evidence, failed old rename/start, or any failed/non-affirmative final replacement delete. The only narrow delete is performed after the old is canonical, running, and healthy and the exact stopped replacement is freshly revalidated.
