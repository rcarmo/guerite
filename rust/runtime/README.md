# `guerite-runtime`

Initial production-composition library for the native Guerite runtime. This directory intentionally does **not** install a `guerite` replacement binary: the available `ReadOnlyDockerScanner` performs only container discovery and schedule extraction. A binary would otherwise look like a replacement while dropping update, recreate, health, restart, pruning, rollback, state, and notification behavior. Runtime startup fails on a missing/erroring scanner; it does not substitute a no-op empty scan.

## Interfaces

- `load_settings()` uses `guerite-native` and fails closed on invalid environment bytes. `Settings` is the complete native configuration object, with no duplicate runtime settings parser.
- `DockerConnector` and `Sleeper` are injectable. `connect_with_retry()` matches Python's `max(0, retries)`, `max(1, backoff)`, exponential backoff, and 300-second cap.
- `Scanner::scan(ScanRequest) -> ScanReport` is the scan integration boundary. `ScanRequest` carries an explicit trigger reason and `Clock`; `ScanReport` carries neutral `ScheduleEntry` values and HTTP metrics.
- `ReadOnlyDockerScanner` adapts `guerite-docker` read-only listing into neutral schedules. It honors scope, include, and exclude filtering. It performs no inspect mutations, state writes, pulls, restarts, recreation, notification, or pruning.
- `RuntimeTriggers` separately coalesces HTTP and Docker wake sources. If both are pending, HTTP preserves Python's precedence.
- `spawn_event_listener` runs/retries the Docker event stream, applies `guerite-native`'s monitored-event policy, and only triggers a coalesced wake. Reconnect backoff starts at 5 seconds and caps at 60 seconds.
- `Runtime::new()` binds `guerite-http-api` only when enabled; shutdown is cancellation-aware and explicitly drains the HTTP server.
- `Runtime::run()` installs one SIGINT/SIGTERM listener that lives across scans, performs one startup scan, preserves run-once's single-scan exit, calculates the next wakeup, and waits on coalesced trigger/cancellation state. Trigger policy is deterministic: HTTP before Docker, both before schedule.
- Runtime signal and Docker event listeners are joined under a bounded five-second shutdown budget. Event-stream cancellation is shared with the event task; HTTP graceful shutdown is bounded with the same budget. Cleanup is attempted after a scan error and at factory/startup failure boundaries.
- `RuntimeState` is the production-state flush boundary; implementations retain the re-exported `NativeMonitorState`, recovery paths, and locks inside the sibling scanner/adapter and receive one bounded shutdown flush request. Runtime never writes state directly. Scanner mutation journaling and this state flush are separate requirements.
- `RuntimeFactory` plus `AssemblyContext` and `ProductionAssembly` are the exact `rust/production` contract. The factory receives parsed `Settings`, shared triggers, native HTTP metrics, and cancellation, then must return a real scanner. It may also return a Docker event client, state implementation, and `EventGate`. The event gate receives the normalized `EventObservation` (ID, display name, recovery-suffix-free base name, action, clock) and must implement Python's action cooldown/current state decision. Absence of a gate currently uses explicit compatibility `AllowAllEvents`; real production assembly is required to replace that before wiring. Absence/error of the scanner itself is fatal; runtime has no fallback scanner.
- `ScanRequest` now carries runtime cancellation and a shared `mutation_journaled` flag. A scanner/production adapter must observe cancellation between externally visible operations. Before any mutation, it must atomically persist enough journal/state to survive abort, then set `mutation_journaled=true`. Runtime waits cooperatively for a bounded grace; it aborts a stuck scan only after that flag is true. An unjournaled stuck scan is not aborted and returns `ScanStopTimeout { journaled: false }` so process-level supervision can decide safe termination.
- `init_logging()` installs level filtering and RFC3339 UTC timestamps through tracing.

The crate has a `http_local_addr()` test/embedding observation handle. It exposes no production endpoint beyond the sibling `guerite-http-api` router.

## Production binary shell

A `guerite` binary and CLI now exist, but it deliberately fails closed before starting HTTP or scans because `rust/production` has no complete `RuntimeFactory` yet. `guerite --check` now validates native environment settings, authoritative Docker host plus retained `DOCKER_CERT_PATH`/`DOCKER_TLS_VERIFY`, HTTP port/host config, timezone, and logging without binding a socket, connecting to Docker, invoking a scanner, or writing state. `guerite` returns a clear production-assembly error. A later binary assembly replaces only the `UnavailableFactory` with the reviewed sibling factory—never the scanner contract with a no-op or read-only fallback.

## Private verification

Tests use only loopback/private fixtures:

- a fake Docker Engine over a fresh loopback TCP socket verifies version negotiation and that the read-only scanner issues only `GET /version` and filtered `GET /containers/json` requests;
- a loopback HTTP API request verifies authorization, accepted update response, and coalesced trigger visibility;
- isolated Docker option maps verify TLS/certificate intent remains enabled while the native authoritative host wins;
- invalid HTTP ports are rejected by `--check`'s local validation path;
- injected failing connector/sleeper verify exactly `retries + 1` attempts and Python retry delays;
- pre-cancelled runs perform zero scans, and pending HTTP clears a same-cycle Docker wake;
- stuck scanner probes distinguish cooperative/journaled abort from bounded rejection of an unjournaled mutation;
- a failing scanner verifies fail-closed runtime behavior.

No test writes deployment state, connects to a real Docker socket, or sends notifications.

## Handoff requirements

Before a `guerite` binary is added, later lifecycle work must supply a scanner implementation that performs all monitor semantics, not merely read-only selection:

1. container inspection and image pull/compare;
2. update/restart/recreate/health actions and rollback;
3. state persistence and crash recovery;
4. pruning, lifecycle hooks, dependency/order policy, cooldown/backoff, and dry-run/no-restart modes;
5. notification/effect routing;
6. production metrics that represent actual actions rather than one read-only scan count;
7. event-listener ownership and process-level shutdown integration;
8. end-to-end parity against fake Docker mutation fixtures and the 335-case Python suite.

The current binary is intentionally unavailable without production assembly, and the read-only scanner/runtime composition are not a replacement or release approval. Their purpose is to provide the supervised loop and integration boundaries for the completed lifecycle scanner. Per-container action cooldown remains owned by the production scan scanner/state (not the trigger queue); runtime's responsibility is deterministic wake coalescing and priority without spawning an extra run-once scan.
