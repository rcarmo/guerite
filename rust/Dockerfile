# syntax=docker/dockerfile:1.7

ARG RUST_VERSION=1.97-bookworm
FROM rust:${RUST_VERSION} AS builder

WORKDIR /src

# Copy only the locked runtime dependency graph. Order manifests before source for
# stable dependency-layer reuse in the staged context created by packaging/verify.sh.
COPY rust/docker/Cargo.toml rust/docker/Cargo.lock rust/docker/
COPY rust/http-api/Cargo.toml rust/http-api/Cargo.lock rust/http-api/
COPY rust/native/Cargo.toml rust/native/Cargo.lock rust/native/
COPY rust/schedule/Cargo.toml rust/schedule/Cargo.lock rust/schedule/
COPY rust/state/Cargo.toml rust/state/Cargo.lock rust/state/
COPY rust/runtime/Cargo.toml rust/runtime/Cargo.lock rust/runtime/
# Locked path-dependency manifests needed once the assembly crate is selected.
COPY rust/assembly/Cargo.toml rust/assembly/Cargo.lock rust/assembly/
COPY rust/create-config/Cargo.toml rust/create-config/Cargo.lock rust/create-config/
COPY rust/docker-lifecycle/Cargo.toml rust/docker-lifecycle/Cargo.lock rust/docker-lifecycle/
COPY rust/effects/Cargo.toml rust/effects/Cargo.lock rust/effects/
COPY rust/lifecycle/Cargo.toml rust/lifecycle/Cargo.lock rust/lifecycle/
COPY rust/notify/Cargo.toml rust/notify/Cargo.lock rust/notify/
COPY rust/production/Cargo.toml rust/production/Cargo.lock rust/production/
COPY rust/recovery-effects/Cargo.toml rust/recovery-effects/Cargo.lock rust/recovery-effects/
COPY rust/scan/Cargo.toml rust/scan/Cargo.lock rust/scan/

COPY rust/docker/src rust/docker/src
COPY rust/http-api/src rust/http-api/src
COPY rust/native/src rust/native/src
COPY rust/schedule/src rust/schedule/src
COPY rust/state/src rust/state/src
COPY rust/runtime/src rust/runtime/src
COPY rust/assembly/src rust/assembly/src
COPY rust/create-config/src rust/create-config/src
COPY rust/docker-lifecycle/src rust/docker-lifecycle/src
COPY rust/effects/src rust/effects/src
COPY rust/lifecycle/src rust/lifecycle/src
COPY rust/notify/src rust/notify/src
COPY rust/production/src rust/production/src
COPY rust/recovery-effects/src rust/recovery-effects/src
COPY rust/scan/src rust/scan/src

ARG GUERITE_BUILD_PACKAGE=runtime
ARG GUERITE_IMAGE_READY=0
WORKDIR /src/rust/${GUERITE_BUILD_PACKAGE}
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    cargo build --locked --release --bin guerite \
    && mkdir -p /out \
    && cp target/release/guerite /out/guerite

FROM debian:bookworm-slim AS runtime

ARG GUERITE_IMAGE_READY=0
ENV RUST_LOG=info \
    TZ=UTC

RUN apt-get update \
    && apt-get install --yes --no-install-recommends ca-certificates tzdata \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /out/guerite /usr/local/bin/guerite-native
COPY rust/packaging/entrypoint.sh /usr/local/bin/guerite-entrypoint
RUN case "${GUERITE_IMAGE_READY}" in 0|1) ;; *) echo "invalid GUERITE_IMAGE_READY" >&2; exit 2 ;; esac \
    && sed -i "s/@GUERITE_IMAGE_READY@/${GUERITE_IMAGE_READY}/" /usr/local/bin/guerite-entrypoint \
    && chmod 0755 /usr/local/bin/guerite-entrypoint \
    && ! grep -q '@GUERITE_IMAGE_READY@' /usr/local/bin/guerite-entrypoint

# Match the legacy image's root default for Docker socket access. Moving to an
# unprivileged user requires an explicitly supplied and tested host docker GID,
# documented in packaging/README.md. State still needs a writable mounted path.
USER 0:0
ENTRYPOINT ["/usr/local/bin/guerite-entrypoint"]
