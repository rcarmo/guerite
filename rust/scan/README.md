# `guerite-scan`

Docker-independent orchestration for one Python-equivalent `monitor.run_once` pass. This crate owns selection and decision order; an injected `ScanEngine` owns concrete side effects. It does not implement or duplicate Docker container swap/rollback.

## Contract

### Inputs

- `Settings`: the shared native configuration model.
- `ScanState`: caller-owned `guerite-state::MonitorState`, prune state, and the `_NO_HEALTH_WARNED` replacement. No process globals or wall clocks are used.
- `DateTime<Utc>` plus hostname: explicit for deterministic scheduling, logs, retries, detections, and notices.
- `ScanContainer`: a `guerite-native::ContainerView` plus running and healthcheck-presence facts that the discovery adapter must supply.

### Side-effect boundary

`ScanEngine` exposes high-level operations:

- four `list_by_label` queries;
- image pull;
- update/recreate/restart/health `action`;
- old-image removal;
- pre/post hook execution;
- prune with the authoritative mutable `MonitorState`;
- recovery/intervention stages with mutable authoritative state and captured messages;
- notification delivery;
- `save(&MonitorState)` for the same caller-owned snapshot.

The `action` boundary is intentionally where a reviewed adapter invokes `guerite-lifecycle`. It receives mutable authoritative state and returns `ActionOutcome { succeeded, event_log }`. `ActionRequest` now includes the per-path `notify` gate so lifecycle cannot emit a message under a disabled event. `guerite-scan` never renames, creates, stops, starts, or rolls back a container.

`ScanReport` is an audit transcript: ordered `TraceEvent` values, event log, counters, and neutral schedule entries.

## Ported orchestration

- four monitored-label queries, per-container ID dedupe, continued partial query failures;
- scope/include/exclude filtering and compose dependency ordering;
- known-container detection and 60-second detect notification batching;
- stalled/manual/failed-upgrade high-level calls in Python order;
- dependency running/health gates;
- action cooldown and caller-owned in-flight state;
- update/restart/recreate/health schedule gates and retry actions;
- swarm recreation protection;
- healthcheck/grace and health/restart backoff;
- monitor-only/no-pull/no-restart/dry-run;
- update `pull -> action -> remove old image` order and `continue` behavior;
- recreate before scheduled restart; unhealthy health restart before scheduled restart;
- pre-check, lifecycle pre/post update inputs, post-check calls, and hook timeout labels;
- rolling-restart project gates;
- recovery failure observation, prune request, event notifications, metrics, and save;
- stable neutral schedule extraction for runtime wake calculation.

`tests/orchestration.rs` uses only a recording fake engine. Its transcripts assert Python ordering/short-circuit quirks, including partial discovery failure, dedupe, update action order, no-pull fallthrough, recreate priority, rolling gates, cooldown, and prune/detect/hook calls.

## Unimplemented handoff boundaries

This crate is not a replacement monitor.

- The engine adapter must translate Docker inspections into `ScanContainer`; failures while reading dependency state currently need adapter policy that maps an inspection failure to the explicit `running` field.
- Lifecycle `action` must be wired to `rust/lifecycle` by a separate adapter. The adapter may update the supplied state and must return captured log lines; detailed rollback/image-protection fields still belong in a future outcome once a concrete adapter requires them.
- Upgrade recovery/manual/reconcile stages are three high-level calls, not a port of those internals. Their input/output state model must be broadened before production wiring.
- Detection uses neutral names, while persistence/load remains caller-owned. `save` receives the authoritative monitor state and is also called after recovery stages and successful health state changes; production adapters should deduplicate unchanged snapshots.
- Prune's stale rollback protection and reclaimed/deleted image formatting remain inside the engine adapter; scan supplies due/notification policy and the shared mutable state. A default production implementation must fail closed rather than no-op.
- Notifications are one abstract call rather than separate Pushover/webhook outcomes. Delivery routing belongs to `guerite-notify` integration.
- Pull errors increment failure only when update notifications are enabled, matching the current Python placement quirk, but actual error messages are not copied into event logs yet.
- Post-check does not run on most successful action `continue` branches, matching Python, even though the hook naming may suggest otherwise.
- Direct restart/recreate action effects do not include per-container image/network inspect data; the lifecycle adapter must obtain it without reintroducing globals.
- Seven-field year cron and parser/log text limitations inherit from `guerite-schedule`.

No live Docker, network notifications, production state writes, or commits are used by this crate's tests.
