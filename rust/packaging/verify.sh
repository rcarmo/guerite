#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
export PATH="$HOME/.cargo/bin:$PATH"
RUNTIME="$ROOT/rust/runtime"
TARGET_ROOT=${GUERITE_PACKAGING_TARGET_DIR:-/tmp/guerite-packaging-target}
HOST_TARGET=$(rustc -vV | awk -F': ' '$1 == "host" { print $2 }')
TARGETS=${GUERITE_PACKAGING_TARGETS:-"x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu"}

usage() {
    cat <<'EOF'
Usage: rust/packaging/verify.sh [--context-only]

Verifies the locked runtime release for the native host, records unsupported
cross targets without pretending they compiled, stages a cache-safe Docker
context, and (only when a Docker daemon is available) performs a candidate
image build/check. No image is pushed.

GUERITE_PACKAGING_TARGETS overrides the two planned Linux GNU targets.
GUERITE_PACKAGING_TARGET_DIR is optional. Staging cannot be selected by the
caller: the verifier always creates and cleans a fresh private mktemp directory.
EOF
}

case "${1:-}" in
    -h|--help)
        usage
        exit 0
        ;;
    --context-only|"") ;;
    *) usage >&2; exit 2 ;;
esac

if [[ -n "${GUERITE_PACKAGING_STAGE_DIR:-}" ]]; then
    echo "GUERITE_PACKAGING_STAGE_DIR is not supported; staging is always private mktemp" >&2
    exit 2
fi

command -v cargo >/dev/null || { echo "cargo is required" >&2; exit 1; }
command -v rustc >/dev/null || { echo "rustc is required" >&2; exit 1; }

mkdir -p "$TARGET_ROOT"
STAGE=$(mktemp -d /tmp/guerite-packaging-context.XXXXXX)
readonly STAGE
cleanup_stage() {
    if [[ "$STAGE" == /tmp/guerite-packaging-context.* && -d "$STAGE" && ! -L "$STAGE" ]]; then
        rm -rf -- "$STAGE"
    fi
}
trap cleanup_stage EXIT
mkdir -p "$STAGE/rust"
cp "$ROOT/rust/Dockerfile" "$STAGE/rust/Dockerfile"
mkdir -p "$STAGE/rust/packaging"
cp "$ROOT/rust/packaging/entrypoint.sh" "$STAGE/rust/packaging/entrypoint.sh"
for crate in docker http-api native schedule state runtime assembly create-config \
    docker-lifecycle effects lifecycle notify production recovery-effects scan; do
    test -f "$ROOT/rust/$crate/Cargo.toml" || {
        echo "required path dependency is missing: rust/$crate" >&2
        exit 1
    }
    mkdir -p "$STAGE/rust/$crate"
    cp "$ROOT/rust/$crate/Cargo.toml" "$STAGE/rust/$crate/Cargo.toml"
    cp "$ROOT/rust/$crate/Cargo.lock" "$STAGE/rust/$crate/Cargo.lock"
    cp -R "$ROOT/rust/$crate/src" "$STAGE/rust/$crate/src"
done
cp "$ROOT/rust/packaging/context.dockerignore" "$STAGE/.dockerignore"

# Refuse context drift: the staged tree must contain only Dockerfile, manifest,
# lock and source paths consumed by rust/Dockerfile.
find "$STAGE" -type f -printf '%P\n' | sort > "$TARGET_ROOT/context-files.txt"
if grep -Ev '^(\.dockerignore|rust/Dockerfile|rust/packaging/entrypoint\.sh|rust/(docker|http-api|native|schedule|state|runtime|assembly|create-config|docker-lifecycle|effects|lifecycle|notify|production|recovery-effects|scan)/(Cargo\.toml|Cargo\.lock|src/.*))$' "$TARGET_ROOT/context-files.txt"; then
    echo "staged context contains an unapproved path" >&2
    exit 1
fi

(
    cd "$RUNTIME"
    CARGO_TARGET_DIR="$TARGET_ROOT/host" cargo build --locked --release --bin guerite
    CARGO_TARGET_DIR="$TARGET_ROOT/host" cargo test --locked --all-targets
)
"$TARGET_ROOT/host/release/guerite" --check

entrypoint_probe="$STAGE/guerite-native-probe"
printf '%s\n' '#!/bin/sh' 'printf "%s\n" "$*"' > "$entrypoint_probe"
chmod +x "$entrypoint_probe"
not_ready="$STAGE/entrypoint-not-ready.sh"
ready="$STAGE/entrypoint-ready.sh"
sed 's/@GUERITE_IMAGE_READY@/0/' "$ROOT/rust/packaging/entrypoint.sh" \
    | sed "s|native=/usr/local/bin/guerite-native|native=$entrypoint_probe|" > "$not_ready"
sed 's/@GUERITE_IMAGE_READY@/1/' "$ROOT/rust/packaging/entrypoint.sh" \
    | sed "s|native=/usr/local/bin/guerite-native|native=$entrypoint_probe|" > "$ready"
chmod +x "$not_ready" "$ready"
"$not_ready" | grep -Fxq -- --check
if "$not_ready" run >/dev/null 2>&1; then
    echo "fail-closed entrypoint unexpectedly allowed normal execution" >&2
    exit 1
fi
if GUERITE_IMAGE_READY=1 "$not_ready" run >/dev/null 2>&1; then
    echo "environment overrode baked readiness guard" >&2
    exit 1
fi
GUERITE_NATIVE_BINARY=/tmp/attacker "$ready" run | grep -Fxq 'run'
if grep -q 'GUERITE_NATIVE_BINARY' "$ready"; then
    echo "entrypoint still permits runtime binary redirection" >&2
    exit 1
fi

for target in $TARGETS; do
    output="$TARGET_ROOT/$target"
    if [[ "$target" == "$HOST_TARGET" ]]; then
        printf '%s native release passed\n' "$target" | tee "$TARGET_ROOT/$target.status"
        continue
    fi
    if ! rustup target list --installed | grep -Fxq "$target"; then
        printf '%s unsupported in this verifier: Rust target not installed\n' "$target" | tee "$TARGET_ROOT/$target.status"
        continue
    fi
    if ! CARGO_TARGET_DIR="$output" cargo build \
        --locked --release --bin guerite --target "$target" \
        --manifest-path "$RUNTIME/Cargo.toml"; then
        printf '%s unsupported in this verifier: cross linker/toolchain unavailable\n' "$target" | tee "$TARGET_ROOT/$target.status"
        continue
    fi
    printf '%s cross release passed\n' "$target" | tee "$TARGET_ROOT/$target.status"
done

if [[ "${1:-}" == --context-only ]]; then
    echo "staged context and native compilation verified; Docker intentionally skipped"
    exit 0
fi
if [[ "${GUERITE_PACKAGING_DOCKER_SMOKE:-0}" != 1 ]]; then
    echo "Docker smoke skipped by default; set GUERITE_PACKAGING_DOCKER_SMOKE=1 only with a disposable context"
    exit 0
fi
if [[ "${GUERITE_PACKAGING_DOCKER_SMOKE_CONFIRM:-}" != disposable-private ]]; then
    echo "Docker smoke requires GUERITE_PACKAGING_DOCKER_SMOKE_CONFIRM=disposable-private" >&2
    exit 1
fi
if [[ -z "${GUERITE_PACKAGING_DOCKER_HOST:-}" || -z "${GUERITE_PACKAGING_DOCKER_TAG:-}" ]]; then
    echo "Docker smoke requires GUERITE_PACKAGING_DOCKER_HOST and unique GUERITE_PACKAGING_DOCKER_TAG" >&2
    exit 1
fi
if [[ "$GUERITE_PACKAGING_DOCKER_TAG" != *:* || "$GUERITE_PACKAGING_DOCKER_TAG" == *:latest ]]; then
    echo "Docker smoke tag must include a unique non-latest tag" >&2
    exit 1
fi
if [[ "$GUERITE_PACKAGING_DOCKER_HOST" == unix:///var/run/docker.sock || "$GUERITE_PACKAGING_DOCKER_HOST" == unix:///run/docker.sock ]]; then
    echo "refusing ambient Docker socket for packaging smoke" >&2
    exit 1
fi
if ! command -v docker >/dev/null 2>&1; then
    echo "Docker smoke requested but docker CLI is unavailable" >&2
    exit 1
fi
env -u DOCKER_CONTEXT -u DOCKER_TLS_VERIFY -u DOCKER_CERT_PATH \
    docker --host "$GUERITE_PACKAGING_DOCKER_HOST" info >/dev/null
if env -u DOCKER_CONTEXT -u DOCKER_TLS_VERIFY -u DOCKER_CERT_PATH \
    docker --host "$GUERITE_PACKAGING_DOCKER_HOST" image inspect \
    "$GUERITE_PACKAGING_DOCKER_TAG" >/dev/null 2>&1; then
    echo "refusing smoke tag that already exists: $GUERITE_PACKAGING_DOCKER_TAG" >&2
    exit 1
fi
env -u DOCKER_CONTEXT -u DOCKER_TLS_VERIFY -u DOCKER_CERT_PATH \
    docker --host "$GUERITE_PACKAGING_DOCKER_HOST" build \
    --file "$STAGE/rust/Dockerfile" \
    --build-arg GUERITE_BUILD_PACKAGE=runtime \
    --build-arg GUERITE_IMAGE_READY=0 \
    --tag "$GUERITE_PACKAGING_DOCKER_TAG" \
    "$STAGE"
env -u DOCKER_CONTEXT -u DOCKER_TLS_VERIFY -u DOCKER_CERT_PATH \
    docker --host "$GUERITE_PACKAGING_DOCKER_HOST" run --rm \
    "$GUERITE_PACKAGING_DOCKER_TAG" --check
env -u DOCKER_CONTEXT -u DOCKER_TLS_VERIFY -u DOCKER_CERT_PATH \
    docker --host "$GUERITE_PACKAGING_DOCKER_HOST" image rm --force \
    "$GUERITE_PACKAGING_DOCKER_TAG" >/dev/null
echo "Docker image candidate built, checked, and removed from the disposable endpoint; nothing pushed"
