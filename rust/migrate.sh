#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
RECEIPTS="$ROOT/rust/receipts"
export PATH="$ROOT/.venv/bin:$HOME/.cargo/bin:$PATH"
export VIRTUAL_ENV="$ROOT/.venv"
export CARGO_TERM_COLOR=never
cd "$ROOT"

usage() {
    cat <<'USAGE'
Usage: rust/migrate.sh <command>

Commands:
  analyze   Refresh the whole-app plan and obligation inventory.
  record    Record the original server against the private fake-Docker fixture.
  scaffold  Generate/refine Rust Anything's whole-app front door.
  port      Scaffold a pure pilot with Rust Anything (no agent), or verify an
            already implemented pilot with build/diff/gate. This never enables
            the Python binding; give TASK.md to an explicitly approved MAI Code 2
            session out of band, then rerun this command.
  verify    Run Python, pilot, native, Oak Oil, Cargo, replay, and Gortex checks.
  all       Run analyze, record, scaffold, and verify (never invokes an agent).
USAGE
}

require() {
    command -v "$1" >/dev/null 2>&1 || {
        echo "missing required command: $1" >&2
        exit 1
    }
}

preflight() {
    require git
    require rust-anything
    require cargo
    require cargo-oil
    branch=$(git branch --show-current)
    if [[ "$branch" != rust ]]; then
        echo "refusing to migrate on branch '$branch'; switch to 'rust'" >&2
        exit 1
    fi
    [[ -x "$ROOT/.venv/bin/pytest" ]] || {
        echo "missing $ROOT/.venv; create the existing Python development environment first" >&2
        exit 1
    }
}

analyze() {
    rust-anything analyze --whole-app --lang python . --out rust/WHOLE_APP.md
    perl -0pi -e 's/\n\n+\z/\n/' rust/WHOLE_APP.md
    rust-anything analyze --whole-app --lang python --json . > rust/analyze.json
    rust-anything obligations --evidence --write .
}

record() {
    # The only normalized metric lines are scan counters: the HTTP server starts
    # before the monitor's initial scan, so those values depend on request timing.
    rm -f rust/app-cases/http/metrics-after-trigger.body \
        rust/app-cases/http/metrics-after-trigger.toml
    rust-anything app record . \
        --http \
        --inputs rust/fixtures/http-cases.jsonl \
        --pace 100 \
        --ready-timeout 15 \
        --normalize 'scan-totals=(guerite_scans_(?:total|skipped) )[0-9]+' \
        -- .venv/bin/python rust/fixtures/guerite_launcher.py
}

scaffold() {
    if [[ ! -d rust/app ]]; then
        rust-anything app front-door . --no-check
    elif [[ -f rust/app/Cargo.toml && -f rust/app/rust-anything.json && \
            -f rust/app/src/main.rs && -f rust/app/src/original.rs && \
            -f rust/app/src/units/mod.rs ]]; then
        echo "keeping existing rust/app front door; run hardening and formatting only"
    else
        echo "rust/app exists but is incomplete; refusing to overwrite or delete it" >&2
        exit 1
    fi
    rust/harden-front-door.sh
    cargo fmt --manifest-path rust/app/Cargo.toml
}

port() {
    pilot="$ROOT/rust/is-monitored-event-rs"
    if [[ -d "$pilot" && -f "$pilot/src/port.rs" ]] && \
       ! grep -Eq '^[[:space:]]*(unimplemented!|todo!)' "$pilot/src/port.rs"; then
        # Never call `go` again on a completed pilot: that command can enable the
        # PyO3 binding in production Python. Verify it in isolation and leave the
        # original application untouched until an explicit cut-over review.
        CARGO_TARGET_DIR="$ROOT/rust/.build/pilot-target" rust-anything build "$pilot"
        CARGO_TARGET_DIR="$ROOT/rust/.build/pilot-target" rust-anything diff "$pilot"
        CARGO_TARGET_DIR="$ROOT/rust/.build/pilot-target" rust-anything gate "$pilot"
        return
    fi

    args=("$ROOT")
    # The tests are the reproducible finite workload. The Python script runs them
    # in-process so Rust Anything's profiler can observe Guerite calls. The tool
    # creates the unit scaffold and, only when an agent was explicitly supplied,
    # hands the generated port task to that caller-provided process.
    # Port a pure pilot first. Mutating Docker/file functions need purpose-built
    # fixtures and are deliberately excluded from this smoke path. Python tooling
    # only bridges public functions; is_monitored_event consumes a JSON event and
    # a frozen Settings dataclass and has no external side effects.
    # Deliberately omit --agent. A completed `go --agent` automatically enables
    # its PyO3 binding, which is a production cut-over and not a workflow smoke.
    CARGO_TARGET_DIR="$ROOT/rust/.build/pilot-target" \
        rust-anything go "${args[@]}" --function is_monitored_event -- \
        "$ROOT/.venv/bin/python" "$ROOT/rust/fixtures/profile_workload.py"
}

verify_case_inventory() {
    "$ROOT/.venv/bin/python" - "$ROOT/rust/app-cases/http" <<'PY'
import json
import sys
from pathlib import Path

folder = Path(sys.argv[1])
manifest = (folder.parent / "manifest.txt").read_text(encoding="utf-8").splitlines()
all_toml = sorted(path.stem for path in folder.glob("*.toml"))
if all_toml != sorted(manifest):
    missing = sorted(set(manifest) - set(all_toml))
    extra = sorted(set(all_toml) - set(manifest))
    raise SystemExit(f"replay manifest mismatch: missing={missing}, extra={extra}")
required = {
    "metrics-unauthorized",
    "metrics-authorized",
    "update-unauthorized",
    "update-authorized",
    "metrics-after-trigger",
}
toml_names = {path.stem for path in folder.glob("*.toml")}
missing = sorted(required - toml_names)
if missing:
    raise SystemExit("missing essential replay cases: " + ", ".join(missing))
for name in required:
    if not (folder / f"{name}.toml").is_file() or not (folder / f"{name}.body").is_file():
        raise SystemExit(f"incomplete replay case: {name}")
PY
}

verify() {
    mkdir -p "$RECEIPTS" "$ROOT/rust/.build"
    rm -f \
        "$RECEIPTS/gortex.json" "$RECEIPTS/gortex-skipped.txt" \
        "$RECEIPTS/native-checks.txt" "$RECEIPTS/pilot-gate.txt"
    {
        rust-anything --version
        cargo --version
        cargo oil build --help 2>/dev/null | sed -n '1p' || echo "cargo oil build"
        if [[ -n "${GORTEX_DAEMON_SOCKET:-}" ]] && command -v gortex >/dev/null; then
            gortex version
        else
            echo "gortex: not selected for this run"
        fi
    } > "$RECEIPTS/tools.txt"

    "$ROOT/rust/verify-python.sh" 2>&1 | tee "$RECEIPTS/python-tests.txt"

    port 2>&1 | tee "$RECEIPTS/pilot-gate.txt"

    (
        cd "$ROOT/rust/native"
        native_target="$ROOT/rust/.build/native-target"
        {
            env CARGO_TARGET_DIR="$native_target" cargo fmt --check
            env CARGO_TARGET_DIR="$native_target" cargo clippy --all-targets --all-features --locked -- -D warnings
            env CARGO_TARGET_DIR="$native_target" cargo test --locked
            env CARGO_TARGET_DIR="$native_target" cargo oil test --locked
            env CARGO_TARGET_DIR="$native_target" "$ROOT/.venv/bin/python" tools/check_parity.py
        } 2>&1 | tee "$RECEIPTS/native-checks.txt"
    )

    (
        cd "$ROOT/rust/app"
        app_target="$ROOT/rust/.build/app-target"
        env CARGO_TARGET_DIR="$app_target" cargo oil build 2>&1 | tee "$RECEIPTS/oak-build.txt"
        env CARGO_TARGET_DIR="$app_target" cargo oil test 2>&1 | tee "$RECEIPTS/oak-test.txt"
        env CARGO_TARGET_DIR="$app_target" cargo check --all-targets 2>&1 | tee "$RECEIPTS/cargo-check.txt"
        env CARGO_TARGET_DIR="$app_target" cargo test --all-targets 2>&1 | tee "$RECEIPTS/cargo-test.txt"
    )

    verify_case_inventory
    "$ROOT/.venv/bin/python" "$ROOT/rust/verify_process_lifecycle.py" \
        "$ROOT/rust/.build/app-target/debug/guerite_launcher" \
        2>&1 | tee "$RECEIPTS/process-lifecycle.txt"
    rust-anything app replay . \
        --build "$ROOT/rust/.build/app-target/debug/guerite_launcher" --json \
        | tee "$RECEIPTS/app-replay.json"
    "$ROOT/.venv/bin/python" - "$RECEIPTS/app-replay.json" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as handle:
    report = json.load(handle)
if report.get("failures"):
    raise SystemExit("replay failures were reported")
if report.get("passed") != report.get("total"):
    raise SystemExit("replay did not pass every discovered case")
if report.get("skipped") != 0:
    raise SystemExit("replay skipped one or more cases")
PY

    if [[ -n "${GORTEX_DAEMON_SOCKET:-}" ]]; then
        gortex audit --path "$ROOT" --format json --out "$RECEIPTS/gortex.json"
    elif [[ "${GUERITE_ALLOW_NO_GORTEX:-0}" == 1 ]]; then
        echo "Gortex receipt skipped: GUERITE_ALLOW_NO_GORTEX=1" > "$RECEIPTS/gortex-skipped.txt"
    else
        echo "GORTEX_DAEMON_SOCKET is not set; start the isolated read-only daemon and export its socket" >&2
        exit 1
    fi
}

case "${1:-}" in
    -h|--help|help|"")
        usage
        exit 0
        ;;
esac

preflight
case "${1:-}" in
    analyze)
        analyze
        ;;
    record)
        record
        ;;
    scaffold)
        scaffold
        ;;
    port)
        port
        ;;
    verify)
        verify
        ;;
    all)
        analyze
        record
        scaffold
        verify
        ;;
    *)
        usage >&2
        exit 2
        ;;
esac
