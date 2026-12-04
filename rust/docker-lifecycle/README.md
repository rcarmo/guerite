# `guerite-docker-lifecycle`

Concrete Docker Engine endpoint adapter for the reviewed `guerite_lifecycle::Engine` mutation protocol. It depends only on `guerite-docker::MutationEngine`; no new Docker client is created per operation.

## Interface

```rust
use std::sync::Arc;
use guerite_docker_lifecycle::DockerLifecycleAdapter;

# async fn wire(client: Arc<dyn guerite_docker::MutationEngine>) {
let engine = DockerLifecycleAdapter::new(client)
    .with_default_request_timeout(std::time::Duration::from_secs(30));
let lifecycle = guerite_lifecycle::Lifecycle::new(
    &engine,
    &guerite_lifecycle::TokioClock,
    &guerite_lifecycle::PollingHealthWaiter::new(),
);
# let _ = lifecycle;
# }
```

The adapter implements every existing lifecycle `Engine` method:

- container inspect/image inspect;
- rename, create, stop, start, restart, remove;
- connect/disconnect network;
- raw health inspection;
- exec inspection and an explicit adapter-incompatible response for unsupported hook execution.

`raw(RawRequest)` exposes the same connected transport to later recovery/prune integration. Docker errors retain practical classes: not found, timeout, protocol/response shape, API, and explicit adapter incompatibility.

Identifiers are RFC 3986 path-segment encoded, including slashes and spaces. Query values are form encoded by the Docker transport. Request transcripts therefore distinguish `/containers/.../exec` IDs from accidental path segments, and retain Docker's API-version prefix.

## Create materialization boundary

`CreateMaterializer` is the integration seam. `NeutralCreateMaterializer` conservatively copies neutral Config and HostConfig JSON, overrides `Image`, and emits initial `NetworkingConfig`. It rejects the reviewed Python `Config.Shell` incompatibility and volume replacements it cannot prove safe. Production uses the create-config bridge to preserve inspected volume identity.
Inspect `Mount` values preserve Docker `RW` and `Mode`, which lets lifecycle mount policy stop before
starting a replacement when a failed old-container stop leaves a writable shared bind/volume active.
Undecodable mount entries or a non-array `Mounts` field now fail inspection as a protocol error;
they are never silently discarded. The neutral materializer rejects anonymous `Volumes` destinations
without an explicit bind mapping, preventing default create from reallocating a described volume.

This is intentionally not a second high-fidelity docker-py builder. `rust/create-config` owns normalization, proxy/default handling, ports, mounts, endpoint creation, and `CreatePlan.engine_request`. Production wiring should implement `CreateMaterializer` from that plan or expose a reviewed equivalent adapter, then install it with `with_create_materializer(...)`.

## Request parity

The adapter emits the current Engine API shapes:

- no body for rename/start/stop/restart, matching docker-py's form/control calls;
- `name=` for rename and create;
- stop `t=` with a request deadline extended by the stop interval;
- restart `t=10` with a request deadline extended by 10 seconds, safely capped to avoid overflow;
- delete queries `v=false`, `link=false`, and `force=<bool>` (volume deletion is never enabled);
- network connect `Container` plus `EndpointConfig` and disconnect `Container`;
- inspect `Links` accepts Docker object or `container:alias` array shapes, and create/connect emits
  the required `Links` string array;
- container healthcheck existence follows Python truthiness, including empty object/array as false;
- health status remains case-sensitive (`healthy`, `starting`, `unhealthy` only) and otherwise
  returns `Unknown`;
- exec creation emits a non-attached command, start is always translated to `Detach: true`, and
  typed `/exec/{id}/json` polling shares one absolute deadline with start; zero timeout uses 60 seconds; output is intentionally unused;
- inspect-based image resolution and exec result decoding for reviewed production adapters.

The private test server verifies exact methods, escaped paths, query strings, decoded bodies, Engine API prefix, and the absence of authorization/proxy headers. It never exposes a real credential store and makes no live Docker or hook execution.

## Current adapter limits

- Hook execution is deliberately detached and fail-closed. Python's attached non-streaming exec
  path requests output from an endpoint whose response can be multiplexed; Guerite does not consume
  that output, so this adapter sends `Detach: true, Tty: false` and polls typed `Running` state.
  Definite start rejection (Docker 404 or 409) is typed non-uncertain. Start/inspect transport,
  timeout, decode failures, or a deadline with `Running=true` remain adapter-incompatible uncertainty.
  Uncertainty is fatal to lifecycle orchestration, preventing rename/create/
  replacement continuation while a command may still be running. Nonzero and successful exit codes
  remain normal typed observations. Command text is not included in timeout/error messages.
- Registry authentication, pull credentials, proxy selection, and real registry operations are transport-orchestration concerns and are not added here.
- The neutral create request cannot represent every high-fidelity docker-py normalization detail; production must use the create-materializer boundary rather than extending this crate ad hoc.
- Recovery listing, pruning policy, persistent upgrade journaling, and lifecycle policy remain later integrations. `raw()` permits those clients to reuse this adapter's authenticated/connected transport when those operations are reviewed.
- Stop/restart request deadlines are client-side policy; a server can still close them independently.

## Verification

The integration tests run only against an in-process private loopback Engine. They exercise exact mutation transcripts, creation materializer replacement, inspect/health conversion, identifier encoding, absent body semantics, not-found/timeout/adaptor-incompatibility mapping, and no authorization or proxy headers.

Run with `/tmp` targets:

```bash
export CARGO_TARGET_DIR=/tmp/guerite-docker-lifecycle-target
cargo fmt --check
cargo check --locked
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo test --locked

export CARGO_TARGET_DIR=/tmp/guerite-docker-lifecycle-oak-target
cargo oil build --locked
cargo oil test --locked
```
