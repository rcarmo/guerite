# `guerite-docker`

Standalone Docker Engine transport for the native Guerite migration. It provides read-only discovery plus reusable low-level mutation requests for a later reviewed lifecycle adapter. It is not yet wired into Python behavior and does not perform a real daemon mutation by itself.

## Interface

```rust
use guerite_docker::{Client, ClientOptions, ListOptions, ReadEngine};

# async fn example() -> Result<(), guerite_docker::DockerError> {
let options = ClientOptions::from_environment()?;
let client = Client::connect(options).await?;
let containers = client
    .list_containers(ListOptions::running().with_label("guerite.update"))
    .await?;
# let _ = containers;
# Ok(())
# }
```

`ReadEngine` keeps the established runtime API:

- API negotiation with Docker Python 7.2's minimum API 1.24;
- filtered/all container listing and container inspection;
- filtered image listing and image inspection;
- newline-delimited event streaming and explicit cancellation.

Inspect uses the crate's raw JSON transport. `ContainerInspect::document()` and `ImageInspect::document()` retain unknown daemon fields instead of losing them through Bollard's generated models. The familiar typed helpers remain available. Event values retain the legacy top-level `id` and unknown object fields.

`MutationEngine` reuses the same connected transport and version for later lifecycle integration:

- generic `RawRequest`/`RawResponse` JSON requests for GET, POST, DELETE, or another explicitly constructed HTTP method;
- typed container creation;
- streamed image pull JSON records;
- image prune;
- per-request timeout override.

No new Docker point client is created per call. Pulls intentionally expose stream records rather than hiding registry/progress failures. A later adapter still owns semantic mapping to `guerite-lifecycle::Engine` and destructive policy.

## Connection selection

Only these process variables participate in Docker connection composition:

- `DOCKER_HOST` (empty or unset uses `unix://var/run/docker.sock`);
- `DOCKER_TLS_VERIFY`;
- `DOCKER_CERT_PATH`;
- `HOME`, only for the Docker-compatible `$HOME/.docker` default certificate directory when TLS needs one.

A used `DOCKER_HOST`, `DOCKER_CERT_PATH`, or `DOCKER_TLS_VERIFY` value that is not Unicode fails closed with `InvalidConfiguration`; it is not treated as unset and never opens the default socket accidentally. `ClientOptions::from_environment_with_host(settings.docker_host)` preserves TLS environment intent while making the native `Settings` value the authoritative host for runtime composition.

Proxy variables, registry credential stores, Docker contexts, and unrelated environment state are ignored. Tests can use `from_environment_map()` without mutating process state.

Supported hosts are Unix sockets, `tcp://`, `http://`, and `https://`. Both implicit and explicit `/` spellings normalize as docker-py does. Explicit TCP hosts need an explicit port, including standard `:80` and `:443`; URL normalization does not erase those requirements.

### TLS intent

TLS uses `ca.pem`, `cert.pem`, and `key.pem`. Certificate-chain, hostname, and client-certificate verification stay enabled. An `https://` host always requires that bundle, including when `DOCKER_TLS_VERIFY=0`; the scheme cannot silently become HTTP.

`DOCKER_TLS_VERIFY=0`, `false`, `no`, `off`, or an empty value explicitly disables TLS selection for an otherwise plain `tcp://` host **when no certificate directory is supplied**. Any other value enables TLS. A certificate path by itself enables verified TLS, matching the upstream `cert_path` intent but deliberately differing from an unverified TLS configuration. An explicit `http://` host combined with a TLS request is rejected rather than rewritten or downgraded. TLS variables combined with a Unix socket are rejected because the socket is already local transport and the repository documents TLS only for remote TCP.

These strict rules intentionally differ from docker-py's permissive truthiness (for example, any present value including `0` enables TLS in `kwargs_from_env`) and from its optional server-verification mode. They prevent a deployment's documented TLS intent from becoming plaintext. The original Guerite call currently passes only `base_url`, so docker-py 7.2 does not itself consume these three TLS environment variables; this crate implements the repository's documented mTLS contract explicitly.

SSH is still unsupported, and local named pipes remain platform-specific rather than silently changing protocol.

## Version and event behavior

The unversioned `/version` probe selects no API newer than both the daemon and client support. A daemon whose `MinAPIVersion` exceeds the selected API is rejected. The selected version is reused by Bollard and the raw transport.

`EventOptions::idle_timeout` defaults to `None`, matching Python's no-application-idle-timeout behavior. A caller can opt into a finite idle timeout. Cancellation wins both while opening and while reading the event body. Dropping the `EventStream` drops the raw response body immediately.

## Private fixtures and verification

Tests use only private in-process loopback or temporary Unix-socket servers. They never access `/var/run/docker.sock`, a remote daemon, inherited proxies, or production certificates. Coverage includes:

- empty host, explicit standard ports, TLS truthiness, Unix conflict, and non-Unicode Docker variables;
- native host composition and daemon minimum API rejection;
- complete unknown-field inspect preservation;
- TCP, Unix, and loopback mutual TLS;
- raw POST/DELETE, create, pull stream, prune, and per-request timeout;
- unbounded default event idle, explicit idle timeout, top-level legacy `id`, cancellation, and prompt response-body drop;
- 404 classification and request timeout classification.

The private keys under `tests/fixtures/` are generated test material for the in-process TLS server, not deployment credentials.

## Pending for later slices

There is no production Bollard/lifecycle adapter yet for stop/start/rename/network/exec/remove policy, registry authentication, reconnect/backoff policy, image removal, state/recovery, or persistent upgrade tracking. `RawRequest` provides the common transport but does not decide mutation semantics. Direct production TLS with platform roots is intentionally unsupported until separately reviewed; use the documented three-file bundle.
