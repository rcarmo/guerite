# Guerite native assembly

This crate is the production composition and `guerite` binary. It has no Python fallback and does
not replace or modify sibling component crates. Optional expected-container monitoring and safe
start-only recovery are documented in [`../EXPECTED_CONTAINERS.md`](../EXPECTED_CONTAINERS.md).

`NativeRuntimeFactory` validates/connects Docker, builds the real `ProductionScanEngine` and
`EffectsService`, and supplies a scanner implementing `guerite_runtime::Scanner` around
`guerite_scan::Scan`. The sole mutable `ScanState` is an assembly-owned `tokio::sync::Mutex`.
Lifecycle journals, scan saves, and shutdown flushes all use one `StateStore` configured from the
single state-file setting; no second `MonitorState` is loaded by the assembly.

## Composition

- Docker: `guerite_runtime::connect_with_retry` over `DockerConnector`, preserving host/TLS settings.
- Effects: `EffectsService::new(client, settings, store)` for lifecycle, recovery, and prune.
- Scan: `ProductionScanEngine` delegates all reads, actions, recovery, native notifications, and
  state saves; `ComposedScanEngine` supplies only the reviewed effects prune implementation.
- Runtime: `guerite_runtime::Runtime` supplies HTTP, metrics, Docker events, schedules, signals, and
  bounded shutdown.
- Events: `AuthoritativeEventGate` consults the same `MonitorState` action cooldown. If a scan owns
  the state lock, the event reader waits and rechecks instead of discarding the event.
- Cancellation: the runtime waits for an in-flight scanner to reach a terminal outcome after the
  graceful deadline. `Scan` observes cancellation before external work and between containers, so a
  pre-action boundary can stop cooperatively without interrupting an ordinary lifecycle swap.
- Startup state: unreadable, malformed, or partially ignored upgrade evidence and aliased paths fail
  closed before a scan can overwrite them; unrelated load issues are surfaced as warnings.

Lifecycle hooks are now enabled through `EffectsService`'s detached Docker exec adapter. Prune is
wired through the production lifecycle service, and notifications remain the native notifier used
by `ProductionScanEngine`.

State shutdown uses `StateStore::save_all`, whose shared health-file policy preserves an initially
absent empty primary file while writing `{}` to clear a previously existing file. Assembly never
unlinks a state path based on startup presence; externally created state cannot be deleted at
shutdown.

## Run

```bash
CARGO_TARGET_DIR=/tmp/guerite-assembly-target cargo run --locked --bin guerite
```

The process loads native `GUERITE_*`/Docker TLS settings, starts HTTP/events, runs the authoritative
scan, and flushes the same state on shutdown. Run-once exits after one complete cycle and the binary
always performs runtime shutdown afterward.
