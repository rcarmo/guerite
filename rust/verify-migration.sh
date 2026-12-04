#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
export PATH="$HOME/.cargo/bin:$PATH"
TARGET=${GUERITE_VERIFY_TARGET:-/tmp/guerite-migration-target}
RECEIPTS=${GUERITE_VERIFY_RECEIPTS:-/tmp/guerite-migration-receipts}
PYTHON="$ROOT/.venv/bin/python"
MODE=components
CANDIDATE=
SKIP_PACKAGING=0
RUN_GORTEX=0

usage() {
    cat <<'EOF'
Usage: rust/verify-migration.sh [options]

Default: verify the exact full component matrix (not release approval).

Options:
  --candidate PATH   Match PATH to a locked same-run rust/assembly build, then run acceptance.
  --candidate        Build/select the locked rust/assembly artifact in this run.
  --skip-packaging   Do not run rust/packaging/verify.sh --context-only.
  --gortex           Require explicit Gortex inputs and literal APPROVE versus main.
  --help             Show this help.

Partial --components selection is intentionally not accepted for release evidence.
Receipt storage is a fresh per-run directory below GUERITE_VERIFY_RECEIPTS.
EOF
}

while (($#)); do
    case "$1" in
        --candidate)
            MODE=candidate
            if (($# >= 2)) && [[ "$2" != --* ]]; then
                CANDIDATE=$2
                shift 2
            else
                shift
            fi
            ;;
        --skip-packaging) SKIP_PACKAGING=1; shift ;;
        --gortex) RUN_GORTEX=1; shift ;;
        --components)
            echo "--components is not accepted: complete acceptance requires the exact full matrix" >&2
            exit 2
            ;;
        --help|-h) usage; exit 0 ;;
        *) usage >&2; exit 2 ;;
    esac
done

if [[ "$MODE" == candidate && -n "$CANDIDATE" ]]; then
    [[ "$CANDIDATE" == /* && -x "$CANDIDATE" && ! -d "$CANDIDATE" ]] || {
        echo "candidate must be an existing absolute executable: $CANDIDATE" >&2
        exit 2
    }
    [[ "$(od -An -tx1 -N4 "$CANDIDATE" | tr -d ' \n')" == 7f454c46 ]] || {
        echo "supplied candidate must be ELF" >&2
        exit 2
    }
fi

require_command() {
    command -v "$1" >/dev/null 2>&1 || { echo "missing required command: $1" >&2; exit 1; }
}

require_command cargo
require_command rustfmt
require_command rust-anything
[[ -x "$PYTHON" ]] || { echo "missing repository Python environment: $PYTHON" >&2; exit 1; }

[[ "$TARGET" == /* ]] || { echo "GUERITE_VERIFY_TARGET must be absolute" >&2; exit 2; }
[[ "$RECEIPTS" == /* ]] || { echo "GUERITE_VERIFY_RECEIPTS must be absolute" >&2; exit 2; }
mkdir -p "$TARGET" "$RECEIPTS"
[[ -d "$RECEIPTS" && ! -L "$RECEIPTS" ]] || { echo "receipt parent must be a real directory" >&2; exit 2; }
RUN_ID=$(date -u +%Y%m%dT%H%M%SZ)-$$
CURRENT_RECEIPTS=$(mktemp -d "$RECEIPTS/run-$RUN_ID.XXXXXX")
readonly CURRENT_RECEIPTS
STABLE_POINTER="$RECEIPTS/current"
if [[ -e "$STABLE_POINTER" && ! -L "$STABLE_POINTER" ]]; then
    echo "refusing non-symlink receipt pointer: $STABLE_POINTER" >&2
    exit 2
fi
printf 'RUNNING\n' > "$CURRENT_RECEIPTS/verdict.txt"
fail_run() {
    printf 'FAIL\n' > "$CURRENT_RECEIPTS/verdict.txt"
}
trap fail_run ERR

run_logged() {
    local receipt=$1
    shift
    echo "+ $*" | tee "$CURRENT_RECEIPTS/$receipt"
    "$@" >>"$CURRENT_RECEIPTS/$receipt" 2>&1
}

EXPECTED_ALL_CRATES=(
    app assembly create-config docker docker-lifecycle effects http-api
    is-monitored-event-rs lifecycle native notify production recovery-effects
    runtime scan schedule state
)
COMPONENTS=(
    app assembly create-config docker docker-lifecycle effects http-api
    is-monitored-event-rs lifecycle native notify production recovery-effects
    runtime scan schedule state
)
mapfile -t ACTUAL_CRATES < <(
    find "$ROOT/rust" -mindepth 2 -maxdepth 2 -name Cargo.toml -printf '%h\n' \
        | sed 's#^.*/rust/##' | sort
)
if [[ "${ACTUAL_CRATES[*]}" != "${EXPECTED_ALL_CRATES[*]}" ]]; then
    echo "Rust crate inventory changed; update acceptance matrix explicitly" >&2
    printf 'actual: %s\nexpected: %s\n' "${ACTUAL_CRATES[*]}" "${EXPECTED_ALL_CRATES[*]}" >&2
    exit 1
fi

for component in "${COMPONENTS[@]}"; do
    [[ "$component" != *'..'* && "$component" != /* && "$component" != */* ]] || {
        echo "unsafe component: $component" >&2
        exit 2
    }
    crate="$ROOT/rust/$component"
    [[ -f "$crate/Cargo.toml" && -f "$crate/Cargo.lock" ]] || {
        echo "component has no locked Cargo crate: $component" >&2
        exit 1
    }
    echo "== component: $component =="
    (
        cd "$crate"
        CARGO_TARGET_DIR="$TARGET/$component" cargo fmt --all -- --check \
            2>&1 | tee "$CURRENT_RECEIPTS/$component-fmt.log"
        CARGO_TARGET_DIR="$TARGET/$component" cargo clippy --locked --all-targets --all-features -- -D warnings \
            2>&1 | tee "$CURRENT_RECEIPTS/$component-clippy.log"
        CARGO_TARGET_DIR="$TARGET/$component" cargo test --locked --all-targets \
            2>&1 | tee "$CURRENT_RECEIPTS/$component-test.log"
        CARGO_TARGET_DIR="$TARGET/$component" cargo oil test --locked \
            2>&1 | tee "$CURRENT_RECEIPTS/$component-oil.log"
    )
done

(
    cd "$ROOT/rust/native"
    CARGO_TARGET_DIR="$TARGET/native" "$PYTHON" tools/check_parity.py \
        2>&1 | tee "$CURRENT_RECEIPTS/settings-parity.log"
    CARGO_TARGET_DIR="$TARGET/native" "$PYTHON" tools/check_monitor_parity.py \
        2>&1 | tee "$CURRENT_RECEIPTS/policy-parity.log"
)
(
    cd "$ROOT/rust/schedule"
    CARGO_TARGET_DIR="$TARGET/schedule" "$PYTHON" tools/check_parity.py \
        2>&1 | tee "$CURRENT_RECEIPTS/schedule-parity.log"
)
(
    cd "$ROOT/rust/scenarios"
    PYTHONDONTWRITEBYTECODE=1 "$PYTHON" -m unittest -v test_harness \
        2>&1 | tee "$CURRENT_RECEIPTS/scenario-harness.log"
    PYTHONPATH="$ROOT" PYTHONDONTWRITEBYTECODE=1 "$PYTHON" -m unittest -v test_release_tools \
        2>&1 | tee "$CURRENT_RECEIPTS/release-tools.log"
)
PYTHONPATH="$ROOT" "$PYTHON" -m pytest -q "$ROOT/tests" \
    2>&1 | tee "$CURRENT_RECEIPTS/python-tests.log"

if (( ! SKIP_PACKAGING )); then
    run_logged packaging.log env GUERITE_PACKAGING_TARGET_DIR="$TARGET/packaging" \
        "$ROOT/rust/packaging/verify.sh" --context-only
fi

echo "NOT RUN: acceptance verifier never probes Docker; packaging smoke is explicit" \
    > "$CURRENT_RECEIPTS/docker.status"
if rustup target list --installed | grep -Fxq aarch64-unknown-linux-gnu; then
    echo "ARM64 target installed" > "$CURRENT_RECEIPTS/arm64.status"
else
    echo "UNSUPPORTED: aarch64-unknown-linux-gnu is not installed" \
        > "$CURRENT_RECEIPTS/arm64.status"
fi
cat "$CURRENT_RECEIPTS/docker.status" "$CURRENT_RECEIPTS/arm64.status"

if [[ "$MODE" == candidate ]]; then
    ASSEMBLY_BUILD="$CURRENT_RECEIPTS/assembly-build.json"
    (
        cd "$ROOT/rust/assembly"
        CARGO_TARGET_DIR="$TARGET/assembly-acceptance" cargo build --locked --bin guerite \
            --message-format=json-render-diagnostics
    ) > "$ASSEMBLY_BUILD"
    SOURCE_BUILT_CANDIDATE=$(
        "$PYTHON" - "$ASSEMBLY_BUILD" <<'PY'
import json, sys
artifacts=[]
for line in open(sys.argv[1], encoding="utf-8"):
    try: value=json.loads(line)
    except json.JSONDecodeError: continue
    target=value.get("target", {})
    if value.get("reason") == "compiler-artifact" and target.get("name") == "guerite" and value.get("executable"):
        artifacts.append(value["executable"])
if len(artifacts) != 1:
    raise SystemExit(f"expected one assembly artifact, got {len(artifacts)}")
print(artifacts[0])
PY
    )
    [[ -x "$SOURCE_BUILT_CANDIDATE" ]] || { echo "source-built assembly is not executable" >&2; exit 1; }
    if [[ -n "$CANDIDATE" ]]; then
        [[ "$(sha256sum "$CANDIDATE" | awk '{print $1}')" == "$(sha256sum "$SOURCE_BUILT_CANDIDATE" | awk '{print $1}')" ]] || {
            echo "supplied candidate does not match this run's locked rust/assembly artifact" >&2
            exit 1
        }
    else
        CANDIDATE=$SOURCE_BUILT_CANDIDATE
    fi
    EXPECTED_SCENARIOS=(no_restart no_workload recreate_rollback scheduled_restart)
    EXPECTED_SCENARIO_HASHES=(
        ae6ec19d5ac3b203d94b3d180c166f22e6c047e0f6acfefa51461e9dc1f01db9
        6c40e8bb4e4975791d724a88ff549695347bdc8b3d97fe1f1b7f1b46a7ce56ba
        6b00770c737e8879b5f515532aaeda012a89a64ab551157f15137607abd83db2
        c1fec77ba46ba06ee9daad8c250023d5dbdf158001dfa0556fcf633861d81913
    )
    mapfile -t FOUND_SCENARIOS < <(
        find "$ROOT/rust/scenarios/scenarios" -maxdepth 1 -type f -name '*.json' \
            -printf '%f\n' | sed 's/\.json$//' | sort
    )
    if [[ "${FOUND_SCENARIOS[*]}" != "${EXPECTED_SCENARIOS[*]}" ]]; then
        echo "scenario inventory is not the exact four-case baseline" >&2
        printf 'actual: %s\nexpected: %s\n' "${FOUND_SCENARIOS[*]}" "${EXPECTED_SCENARIOS[*]}" >&2
        exit 1
    fi
    CANDIDATE_SHA=$(sha256sum "$CANDIDATE" | awk '{print $1}')
    GIT_COMMIT=$(git -C "$ROOT" rev-parse HEAD)
    if [[ -n "$(git -C "$ROOT" status --porcelain)" ]]; then GIT_DIRTY=yes; else GIT_DIRTY=no; fi
    {
        printf 'candidate=%s\n' "$CANDIDATE"
        printf 'candidate_sha256=%s\n' "$CANDIDATE_SHA"
        printf 'git_commit=%s\n' "$GIT_COMMIT"
        printf 'git_dirty=%s\n' "$GIT_DIRTY"
        sha256sum "$ROOT"/rust/scenarios/scenarios/*.json
    } > "$CURRENT_RECEIPTS/candidate-identity.txt"

    SCENARIO_DIR="$CURRENT_RECEIPTS/scenarios"
    mkdir -p "$SCENARIO_DIR"
    for index in "${!EXPECTED_SCENARIOS[@]}"; do
        name=${EXPECTED_SCENARIOS[$index]}
        scenario="$ROOT/rust/scenarios/scenarios/$name.json"
        [[ "$(sha256sum "$scenario" | awk '{print $1}')" == "${EXPECTED_SCENARIO_HASHES[$index]}" ]] || {
            echo "scenario hash changed: $name" >&2
            exit 1
        }
        mkdir -p "$SCENARIO_DIR/$name"
        oracle="$SCENARIO_DIR/$name/oracle.json"
        env -u GUERITE_NATIVE_BINARY PYTHONDONTWRITEBYTECODE=1 \
            "$PYTHON" "$ROOT/rust/scenarios/harness.py" \
            --role oracle --scenario "$scenario" --output "$oracle" -- \
            "$PYTHON" -m guerite \
            2>&1 | tee "$CURRENT_RECEIPTS/scenario-$name-oracle.log"
        test -f "$oracle"
        env -u GUERITE_NATIVE_BINARY PYTHONDONTWRITEBYTECODE=1 \
            "$PYTHON" "$ROOT/rust/scenarios/harness.py" \
            --role candidate --scenario "$scenario" --reference-output "$oracle" \
            --output "$SCENARIO_DIR/$name/candidate.json" -- "$CANDIDATE" \
            2>&1 | tee "$CURRENT_RECEIPTS/scenario-$name-candidate.log"
        test -f "$SCENARIO_DIR/$name/candidate.json"
    done
    (cd "$ROOT" && PYTHONDONTWRITEBYTECODE=1 "$PYTHON" rust/scenarios/test_audit_compatibility.py \
        --candidate "$CANDIDATE" --output "$CURRENT_RECEIPTS/audit-compatibility.json") \
        2>&1 | tee "$CURRENT_RECEIPTS/audit-compatibility.log"
    mkdir -p "$CURRENT_RECEIPTS/native-http"
    GUERITE_REPLAY_RECEIPTS="$CURRENT_RECEIPTS/native-http" \
        "$ROOT/rust/verify-native-replay.sh" "$CANDIDATE" \
        2>&1 | tee "$CURRENT_RECEIPTS/native-http-46.log"
fi

if (( RUN_GORTEX )); then
    require_command gortex
    [[ -S "${GORTEX_DAEMON_SOCKET:-/nonexistent}" && -d "${GORTEX_REPO:-}" && -n "${GORTEX_RESULTS_DIR:-}" ]] || {
        echo "--gortex requires GORTEX_DAEMON_SOCKET, GORTEX_REPO, and GORTEX_RESULTS_DIR" >&2
        exit 2
    }
    GORTEX_RESULTS=$(mktemp -d "$GORTEX_RESULTS_DIR/guerite-review.XXXXXX")
    readonly GORTEX_RESULTS
    GORTEX_DAEMON_SOCKET="$GORTEX_DAEMON_SOCKET" gortex review \
        --repo "$GORTEX_REPO" --base main --format json \
        > "$GORTEX_RESULTS/review.json" \
        2> "$CURRENT_RECEIPTS/gortex-review.log"
    cp "$GORTEX_RESULTS/review.json" "$CURRENT_RECEIPTS/gortex-review.json"
    if "$PYTHON" - "$CURRENT_RECEIPTS/gortex-review.json" <<'PY'
import json
import sys
with open(sys.argv[1], encoding="utf-8") as handle:
    report = json.load(handle)
verdict = report.get("verdict")
if verdict != "APPROVE":
    raise SystemExit(f"Gortex approval required, got {verdict!r}")
PY
    then
        echo PASS > "$CURRENT_RECEIPTS/gortex-review.status"
    else
        echo "NOT APPROVE" > "$CURRENT_RECEIPTS/gortex-review.status"
        exit 1
    fi
else
    echo "NOT RUN: Gortex review is an explicit --gortex release check" \
        > "$CURRENT_RECEIPTS/gortex-review.status"
fi

printf 'PASS\n' > "$CURRENT_RECEIPTS/verdict.txt"
ln -sfn "$(basename "$CURRENT_RECEIPTS")" "$STABLE_POINTER"
printf 'component matrix verified: %d crates\n' "${#COMPONENTS[@]}"
printf 'receipts: %s\n' "$CURRENT_RECEIPTS"
printf 'stable receipt pointer: %s\n' "$STABLE_POINTER"
printf 'mode: %s\n' "$MODE"
trap - ERR
