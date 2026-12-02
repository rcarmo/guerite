# Rust image candidate

This directory prepares packaging for a future cut-over. It does not modify the root `Dockerfile`, `.github`, runtime, scan, production, or registry state.

## Candidate image

[`rust/Dockerfile`](../Dockerfile) is a multi-stage Rust-only candidate:

- uses a pinned major/minor Rust toolchain (`1.97-bookworm`) and Cargo `--locked`;
- builds `rust/runtime` by default; the `GUERITE_BUILD_PACKAGE` Docker build arg can select the fully verified `rust/assembly` binary later, and output is normalized through `/out/guerite`;
- installs `ca-certificates` and `tzdata` in the final Debian slim runtime;
- keeps the legacy root image's `USER 0:0` so an explicitly mounted Docker socket remains accessible without unknown host-GID coupling;
- defaults build arg `GUERITE_IMAGE_READY=0`;
- bakes readiness directly into the entrypoint with `sed`; runtime environment variables cannot turn a not-ready image into normal mode;
- fails closed with only `guerite --check` allowed while production scan/effects assembly is absent;
- switches to normal invocation only for an image built with `--build-arg GUERITE_IMAGE_READY=1` after an approved `rust/production` assembly exists.

The wrapper is a cut-over guard, not a scanner. It must never be baked ready based on a `--check` pass alone. For a non-root alternative, build a user with an explicitly injected and tested Docker host GID and grant write access to its mounted state directory; until that onboarding is verified, root preserves the legacy socket-access contract and is the documented default.

## Cache-safe context

`verify.sh` creates a fresh `mktemp` stage and stages an allowlist-only build context from the full runtime/assembly path-dependency graph (`runtime`, `assembly`, `effects`, `production`, `scan`, `docker`, `docker-lifecycle`, `lifecycle`, `create-config`, `recovery-effects`, `notify`, `http-api`, `native`, `schedule`, and `state`). Caller-selected stage paths are not accepted. The script always creates a fresh private `mktemp` directory and removes only that marker-pattern path with cleanup. This avoids traversal, intermediate-symlink, and cleanup-target confusion. It excludes tests, examples, binaries, caches, receipts, Python, Git metadata, secrets, and unrelated Rust directories. `context.dockerignore` records the policy to translate during final Docker cut-over.

The Dockerfile copies lock/manifests before sources and uses BuildKit registry/git caches, so unrelated workflow/test changes do not invalidate Rust dependency layers.

## Verification

```bash
rust/packaging/verify.sh
rust/packaging/verify.sh --context-only
```

Default behavior:

1. stages and validates the minimal context;
2. compiles the native host release binary with `--locked`;
3. runs all runtime tests with the isolated target directory;
4. executes the release binary with `--check`;
5. attempts the planned amd64/arm64 Linux GNU matrix, explicitly recording unsupported targets/toolchains instead of claiming cross compilation;
6. skips Docker by default; an optional smoke requires `GUERITE_PACKAGING_DOCKER_SMOKE=1`, `GUERITE_PACKAGING_DOCKER_SMOKE_CONFIRM=disposable-private`, an explicit non-ambient Docker endpoint, and a unique non-`latest` tag that does not already exist, then removes that image;
7. never pushes, tags a registry image, or logs in to a registry.

Planned CI uses one native AMD64 and one native ARM64 runner. A QEMU cross build may be useful for preparation, but the final candidate should be verified on native architecture runners where possible.

## Tested and unsupported in this workspace

- Tested: staged-context allowlist, Rust-only dependency lock, native release build, runtime test target, release `--check`, shell/YAML/static checks where available.
- Docker-disabled unsupported: daemon image build, Docker socket/group access, final root network/filesystem behavior, ARM64 image build, multi-arch manifest assembly, registry OCI metadata, pull/run/canary smoke. The Docker CLI or ambient `DOCKER_HOST` is never counted as a disposable smoke endpoint.
- GNU verification is reported only for GNU host/cross targets. A musl host is never treated as evidence that a GNU binary built; the target status names the actual triple.
- Cross-targets are unsupported unless the Rust standard library and linker/toolchain are installed and the script completes successfully. The status files under the external packaging target directory preserve this distinction.

## CI and publication safety

`ci-snippet.yml` is a non-installed preparation snippet. Before enabling publication:

1. Require the `rust/production` effects adapter, staged Docker/lifecycle parity, scan runtime integration, and release-approval gates.
2. Build with `GUERITE_IMAGE_READY=1` only in that approved publication path. The argument is substituted into the baked entrypoint and is not a runtime override.
3. Push immutable per-architecture images by digest, then create a multi-architecture manifest.
4. Publish the tag-specific manifest. Publish `latest` only when the commit is on the repository default branch; a tag from `rust` or any other non-default branch must never move `latest`.
5. Keep the existing Python image tag and digest available as the rollback image. Never delete it in the cut-over workflow.
6. Canary using the immutable digest with `--check`, metrics/API smoke, a private Docker fixture or staging daemon, and parity evidence.
7. Promote a mutable tag only after canary success; rollback by repointing the tag/manifest to the previously recorded Python digest.

## Cut-over handoff

Required before enabling `GUERITE_IMAGE_READY=1`:

- a reviewed `rust/production` runtime factory and real scanner/action/state/notification adapters;
- all Gortex coverage/blast-radius blockers resolved or explicitly accepted by release authority;
- real Docker and staging parity for amd64 and arm64, including TLS/CA/timezone behavior;
- run-once, event wake, SIGTERM, HTTP, recovery, metrics, notification, and lifecycle failure tests against the packaged binary;
- a recorded Python rollback digest and executable rollback procedure;
- no publication from non-default branches to `latest`.

Passing this preparation is packaging readiness, not runtime or release approval.
