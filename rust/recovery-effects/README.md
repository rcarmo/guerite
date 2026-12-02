# guerite-recovery-effects

State-aware, fake-friendly recovery and safe-prune orchestration for Guerite. The crate never
constructs a Docker client, accesses a daemon, reads a clock, runs hooks, or writes files. Assembly
provides every UTC instant, `MonitorState`, engine operation, and state-save hook.

## Production interfaces

- `RecoveryEngine`: list all containers, inspect by tracked ID, remove, rename, and start.
- `PruneEngine`: list all containers, remove stale rollback containers, and prune images with an
  explicit timeout/filter.
- `StateEffects::save_state`: persists the authoritative `MonitorState` after state transitions.
- `recover_upgrade_state`: orphan recovery, stalled rollback, intervention notification, and manual
  resolution reconciliation.
- `run_prune`: stale rollback cleanup and protected-image-safe image prune.

`ContainerValue`, `ContainerJoin`, `EngineFailure`, `PruneResultValue`, and outcome enums are
SDK-neutral structured values. `ContainerJoin` preserves created container IDs/warnings for later
production adapters even though recovery itself does not create containers.

## Behavior retained

- Recovery names and persisted upgrade identities must agree before rename/remove: orphan old/new
  candidates require exactly one persisted upgrade for the base with the matching original/target
  image. A `failed` recovery type is never promoted.
- Stalled rollback requires matching old/new suffix/timestamp/count plus live/persisted original and
  target images before any deletion or rename. Ambiguous, mismatched, or `failed` groups cause no
  destructive calls.
- Start failure is an explicit `RecoveredContainerStartFailed` outcome. Promotion returns failure,
  so stalled upgrade tracking is retained as `failed`; rename-only success is not treated as a
  complete rollback. The rename has already happened and is intentionally not undone by this crate.
- Multiple old/new candidates for the same production name are ambiguous: no deletion or promotion
  occurs and manual-intervention output is returned.
- Failed upgrades are notified once. Missing tracked IDs are cleared only after the intervention
  outcome is captured; upgrade notification evidence remains process state as in Python.
- Manual image resolution honors original/target ambiguity and clears tracked restart/backoff state.
- Prune removes rollback-named containers only when the base exists, state is inspectable, creation
  is not in the future, and age reaches the configured threshold. Remaining rollback images protect
  prune, and a retained rollback with unknown image identity skips the global image prune entirely.
- Explicit prune timeout wins; existing timeout triples; otherwise 180 seconds is used. Filter is
  `dangling=false`. API, timeout, transport, and list failures remain structured.

## Verification

```sh
CARGO_HOME=/tmp/guerite-recovery-cargo CARGO_TARGET_DIR=/tmp/guerite-recovery-target \
  cargo test --locked
CARGO_HOME=/tmp/guerite-recovery-cargo CARGO_TARGET_DIR=/tmp/guerite-recovery-target \
  cargo clippy --locked --all-targets -- -D warnings
```

All tests use in-memory fake engines. No real Docker endpoint, image, hook, or deployment credential
is accessed.

## Recovery-lineage policy limits

The lineage checks are intentionally conservative, not a proof of an exact historical upgrade.
Old persisted records without a base name are joined only when the caller supplies a live tracked
container or a base-name entry in `known_by_name`; otherwise they remain unresolved. Pairing old and
new recovery containers requires one matching group with the shared suffix/timestamp/count; truly
ambiguous pairs are not guessed. `failed`-named containers are quarantined as manual-intervention
records and are never promoted. Nested recovery names are normalized with the shared repeated
suffix stripper for base-name grouping and stale-prune eligibility; that normalization does not
reconstruct provenance that is absent from the record.

## Assembly notes

- A production adapter should map engine-native not-found/timeout/API errors into `EngineFailure`.
- `StateEffects` must make the save contract durable before orchestration continues if the caller
  requires stronger crash guarantees; this crate reports save failures without hiding the in-memory
  transition.
- Inspection joins are conservative: caller-provided `known_by_name` is used only after tracked-ID
  not-found, and ambiguous recovery candidates are never mutated.
- This slice captures outcomes/events but intentionally does not own logging, notification delivery,
  Docker endpoint construction, image/network recreation, or monitor scheduling.
