# `guerite-create-config`

Pure Docker container-create planning for Guerite's protected recreation path. It accepts inspect JSON plus requested image/name and reproduces the current Python `_build_create_kwargs` and Docker SDK 7.2.0 `ContainerConfig`/`EndpointConfig` normalization without a daemon or ambient proxy configuration.

## Public interface

- `CreateConfig::default().api_version(...).notify_mount_events(...).build(...) -> Result<CreatePlan, CreateConfigError>`.
- `CreatePlan.engine_request` is the Docker create JSON body after SDK-compatible normalization plus explicit data-safety hardening. `image` and `requested_name` retain the requested image and Docker `name` query parameter, which is not part of the body.
- `deferred_mac_attachments` reproduces the post-create MAC network connections from `_attach_to_networks_safely`, including the SDK-normalized endpoint JSON and original connection arguments.
- `network_attachments` preserves all inspect networks in the neutral shape exported by `guerite-lifecycle`, including actual `GwPriority` with a compatibility fallback to legacy `GatewayPriority`. `lifecycle_payload()` adapts the plan to that crate's `CreateContainerRequest` without modifying it; it returns a typed error rather than erasing a non-object HostConfig that the neutral model cannot represent.
- `preflight_mounts` accepts an explicit `MountVisibility` lookup. It never probes deployment paths itself and returns Python-compatible findings/events rather than blocking state.
- `ignored_fields` records inspect data deliberately omitted at the selected compatibility/API level. For API versions below 1.48 this includes `GwPriority` or its legacy `GatewayPriority` fallback.

## Exact current quirks

- Docker SDK `ContainerConfig` receives the keys returned by Python `_extract_ports` and appends `/tcp`, so `80/tcp` becomes `80/tcp/tcp` and `53/udp` becomes `53/udp/tcp`. The private oracle retains that defect as evidence, while the Rust body deliberately normalizes each exposed port once.
- Non-null `Config.Shell` becomes `source_shell_config`. Current Guerite passes it as `shell=` and Docker SDK 7.2.0 raises `TypeError` before any Engine request. The hypothetical normalized body remains available, but `python_sdk_rejected_shell_keyword()` makes this fail-closed requirement explicit to adapters.
- Actual `GwPriority` is preferred, with `GatewayPriority` accepted as a legacy inspect fallback. The neutral lifecycle attachment always retains integer priority, including zero. API 1.48+ emits `GwPriority` into Engine `EndpointsConfig`; older APIs record it as an ignored-field fallback because the installed Python SDK has no priority endpoint keyword. Malformed priority values are rejected.
- List/tuple link normalization from Python is represented on JSON input as arrays. Unaliased list entries become truthy self-aliases (`container:container`) during SDK endpoint normalization, while falsey object aliases become an unaliased link.
- Known top-level optional create fields that are null (`Entrypoint`, `Env`, `Healthcheck`, `MacAddress`, `NetworkingConfig`, `Runtime`, `StopTimeout`, and `Volumes`) are omitted, as are normalized empty `Env` arrays/maps to match the Engine-facing docker-py request shape observed through the private fixture. Meaningful false, zero, and empty values remain. HostConfig is copied from inspect as raw JSON, retaining unknown fields and false/zero/null/empty distinctions, except for validated volume data-safety reconstruction. Real Docker `-v appdata:/data[:ro,z,nocopy]` inspect data appears in `HostConfig.Binds` with a matching `Mount.Type=volume`, `Mount.Name=appdata`, and an absolute Engine-side `Mount.Source`. A non-absolute Binds source matching that Name is recognized as the same Engine volume, retained byte-for-byte with legitimate `ro/rw/z/Z/nocopy/consistency` options, and not mislabeled as a bind conflict. Missing `Binds` coverage reconstructs a sourced volume `Mount` for supported options; SELinux relabel modes require the original Binds form. Missing sources, duplicate destinations, wrong-name conflicts, bind/volume disagreement, malformed options, and unresolved `Config.Volumes` destinations return a typed error before lifecycle mutation.
- Nullable `Tty`, `OpenStdin`, and `NetworkDisabled` become `false`, matching omitted docker-py defaults. Non-null `0`/false values retain their original JSON type.

## Safety and limits

A `CreatePlan` with `preflight.blocking_error()` must not proceed to a container rename. Volume identity failures return `CreateConfigError::UnsafeVolume` from `build` even earlier. Input shape errors are typed rather than panicking. Mount preflight is non-blocking, matching Python. The builder does not create, start, connect, inspect live Docker state, read Docker proxy configuration, or mutate any sibling crate. A production adapter must inject Docker-config proxy environment values separately if it intentionally enables docker-py's `use_config_proxy=True` behavior.

Private oracle tests call the real `guerite.monitor` helper and installed Docker SDK 7.2.0 using in-memory fixtures. They do not contact a daemon.

## Verification

Set an external target directory; none is created in this crate:

```sh
export CARGO_TARGET_DIR=/tmp/guerite-create-config-target
cargo fmt --check
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo test --locked
cargo oil test --locked
```
