#!/usr/bin/env bash
set -Eeuo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
export PATH="$HOME/.cargo/bin:$PATH"
export CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-1}
TARGET=${GUERITE_COVERAGE_TARGET:-/tmp/guerite-coverage-target}
RECEIPTS=${GUERITE_COVERAGE_RECEIPTS:-/tmp/guerite-coverage-receipts}
COV_VERSION=0.9.2
CRATE_FILTER=
CRATE_FILTER_SET=false

usage() {
    cat <<'EOF'
Usage: rust/measure-coverage.sh [--crates CSV]

Runs real locked Cargo tests under LLVM source-based coverage for the production
Rust crates. The default is the complete production-crate inventory. A CSV subset
is allowed for focused development and is marked partial in its receipt; it is
not a full migration claim.

Prerequisites:
  rustup component add llvm-tools-preview
  cargo install cargo-llvm-cov --version 0.9.2 --locked

Environment:
  GUERITE_COVERAGE_TARGET    absolute shared Cargo target (never deleted)
  GUERITE_COVERAGE_RECEIPTS  absolute receipt parent; each run gets a fresh child
EOF
}

while (($#)); do
    case "$1" in
        --crates)
            (($# >= 2)) || { usage >&2; exit 2; }
            CRATE_FILTER=$2
            CRATE_FILTER_SET=true
            shift 2
            ;;
        --help|-h) usage; exit 0 ;;
        *) usage >&2; exit 2 ;;
    esac
done

require_command() {
    command -v "$1" >/dev/null 2>&1 || { echo "missing required command: $1" >&2; exit 1; }
}

require_command cargo
require_command rustup
require_command python3
require_command flock
[[ "$(cargo llvm-cov --version)" == "cargo-llvm-cov $COV_VERSION" ]] || {
    echo "cargo-llvm-cov $COV_VERSION is required" >&2
    exit 1
}
HOST_TRIPLE=$(rustc -Vv | sed -n 's/^host: //p')
[[ -n "$HOST_TRIPLE" ]] || { echo "could not determine rustc host triple" >&2; exit 1; }
rustup component list --installed | grep -Fxq "llvm-tools-$HOST_TRIPLE" || {
    echo "llvm-tools-preview is required (rustup component add llvm-tools-preview)" >&2
    exit 1
}

for path in "$TARGET" "$RECEIPTS"; do
    [[ "$path" == /* ]] || { echo "coverage paths must be absolute: $path" >&2; exit 2; }
done
mkdir -p "$TARGET" "$RECEIPTS"
[[ -d "$TARGET" && ! -L "$TARGET" ]] || { echo "target must be a real directory: $TARGET" >&2; exit 2; }
if [[ -n "${CARGO_LLVM_COV_TARGET_DIR:-}" && "$CARGO_LLVM_COV_TARGET_DIR" != "$TARGET" ]]; then
    echo "CARGO_LLVM_COV_TARGET_DIR must match GUERITE_COVERAGE_TARGET" >&2
    exit 2
fi
export CARGO_LLVM_COV_TARGET_DIR="$TARGET"
[[ -d "$RECEIPTS" && ! -L "$RECEIPTS" ]] || { echo "receipt parent must be a real directory: $RECEIPTS" >&2; exit 2; }
exec 9>"$TARGET/.coverage.lock"
flock 9

PRODUCTION_CRATES=(
    assembly create-config docker docker-lifecycle effects http-api lifecycle native
    notify production recovery-effects runtime scan schedule state
)
if [[ "$CRATE_FILTER_SET" == true ]]; then
    [[ -n "$CRATE_FILTER" ]] || { echo "--crates requires a non-empty selection" >&2; exit 2; }
    [[ "$CRATE_FILTER" != *$'\n'* && "$CRATE_FILTER" != ,* && "$CRATE_FILTER" != *, && "$CRATE_FILTER" != *,,* ]] || {
        echo "--crates must be a newline-free, non-empty comma-separated list without empty entries" >&2
        exit 2
    }
    readarray -t CRATES < <(tr ',' '\n' <<<"$CRATE_FILTER")
    PARTIAL=true
else
    CRATES=("${PRODUCTION_CRATES[@]}")
    PARTIAL=false
fi

((${#CRATES[@]} > 0)) || { echo "empty crate selection" >&2; exit 2; }
declare -A allowed=()
for crate in "${PRODUCTION_CRATES[@]}"; do allowed[$crate]=1; done
declare -A seen=()
for crate in "${CRATES[@]}"; do
    [[ -n "${allowed[$crate]+x}" ]] || { echo "crate is outside production coverage scope: $crate" >&2; exit 2; }
    [[ -z "${seen[$crate]+x}" ]] || { echo "duplicate crate selection: $crate" >&2; exit 2; }
    seen[$crate]=1
done
if ((${#CRATES[@]} == ${#PRODUCTION_CRATES[@]})); then
    PARTIAL=false
fi

RUN=$(mktemp -d "$RECEIPTS/run-$(date -u +%Y%m%dT%H%M%SZ)-$$.XXXXXX")
readonly RUN
RUN_SUCCESS=false
printf 'RUNNING\n' > "$RUN/verdict.txt"
finish_run() {
    local status=$?
    if [[ "$RUN_SUCCESS" != true ]]; then
        printf 'FAIL\n' > "$RUN/verdict.txt"
    fi
    return "$status"
}
trap finish_run EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
mkdir -p "$RUN/crates"

{
    printf 'tool=cargo-llvm-cov\n'
    printf 'tool_version=%s\n' "$COV_VERSION"
    printf 'rustc=%s\n' "$(rustc -Vv | tr '\n' ' ')"
    printf 'target=%s\n' "$TARGET"
    printf 'cargo_build_jobs=%s\n' "$CARGO_BUILD_JOBS"
    printf 'partial=%s\n' "$PARTIAL"
    printf 'git_commit=%s\n' "$(git -C "$ROOT" rev-parse HEAD)"
    if [[ -n "$(git -C "$ROOT" status --porcelain)" ]]; then
        printf 'git_dirty=yes\n'
    else
        printf 'git_dirty=no\n'
    fi
    printf 'crates=%s\n' "${CRATES[*]}"
} > "$RUN/manifest.txt"

COVERAGE_FILTER_FLAGS=(
    --no-default-ignore-filename-regex
    --ignore-filename-regex '(^|/)(\.cargo/registry|\.rustup|target|examples|fixtures)(/|$)'
)

for crate in "${CRATES[@]}"; do
    manifest="$ROOT/rust/$crate/Cargo.toml"
    [[ -f "$manifest" && -f "$ROOT/rust/$crate/Cargo.lock" ]] || {
        echo "missing locked crate: $crate" >&2
        exit 1
    }
    mkdir -p "$RUN/crates/$crate"
    echo "== coverage: $crate =="
    CARGO_TARGET_DIR="$TARGET" cargo llvm-cov \
        --manifest-path "$manifest" \
        --locked --all-targets --json \
        "${COVERAGE_FILTER_FLAGS[@]}" \
        --output-path "$RUN/crates/$crate/coverage.json" \
        2>&1 | tee "$RUN/crates/$crate/test.log"
    CARGO_TARGET_DIR="$TARGET" cargo llvm-cov report \
        --manifest-path "$manifest" --lcov \
        "${COVERAGE_FILTER_FLAGS[@]}" \
        --output-path "$RUN/crates/$crate/lcov.info" \
        2>&1 | tee "$RUN/crates/$crate/lcov.log"
    CARGO_TARGET_DIR="$TARGET" cargo llvm-cov report \
        --manifest-path "$manifest" --text \
        "${COVERAGE_FILTER_FLAGS[@]}" \
        --output-path "$RUN/crates/$crate/text.txt" \
        2>&1 | tee "$RUN/crates/$crate/text.log"
done

python3 - "$RUN" "$ROOT" "$PARTIAL" "${CRATES[@]}" <<'PY'
import json
import pathlib
import sys

run = pathlib.Path(sys.argv[1])
root = pathlib.Path(sys.argv[2]).resolve()
partial = sys.argv[3] == "true"
crates = sys.argv[4:]
production_crates = {
    "assembly", "create-config", "docker", "docker-lifecycle", "effects", "http-api",
    "lifecycle", "native", "notify", "production", "recovery-effects", "runtime", "scan",
    "schedule", "state",
}
if len(crates) != len(production_crates) or set(crates) != production_crates:
    if not partial:
        raise SystemExit("non-partial run does not match the complete production crate inventory")

def pct(covered, count):
    return 100.0 if count == 0 else covered * 100.0 / count

def summarize_file(file):
    summary = file.get("summary", {})
    lines = summary.get("lines", {})
    functions = summary.get("functions", {})
    return {
        "filename": file["filename"],
        "lines": {"covered": lines.get("covered", 0), "count": lines.get("count", 0)},
        "functions": {
            "covered": functions.get("covered", 0),
            "count": functions.get("count", 0),
        },
        "branches": {
            "covered": summary.get("branches", {}).get("covered", 0),
            "count": summary.get("branches", {}).get("count", 0),
        },
    }

report = {
    "schema": "guerite-llvm-coverage@1",
    "partial": partial,
    "crates": {},
    "production_totals": {
        "lines": {"covered": 0, "count": 0},
        "functions": {"covered": 0, "count": 0},
    },
    "excluded": {
        "generated_or_scaffold": ["rust/app/**", "rust/is-monitored-event-rs/**"],
        "non_test_scope": ["registry dependencies", "target/**", "examples/** fixtures/** outside instrumented crate tests"],
    },
}
for crate in crates:
    path = run / "crates" / crate / "coverage.json"
    exported = json.load(path.open(encoding="utf-8"))
    crate_root = (root / "rust" / crate).resolve()
    source_root = (crate_root / "src").resolve()
    test_root = (crate_root / "tests").resolve()
    selected = []
    for data in exported.get("data", []):
        for file in data.get("files", []):
            filename = pathlib.Path(file.get("filename", "")).resolve()
            if filename.is_relative_to(crate_root):
                selected.append((filename, file))
    files = [summarize_file(file) for _, file in selected]
    src_tests = source_root / "tests.rs"
    src_tests_dir = source_root / "tests"
    tests = [
        summarize_file(raw)
        for filename, raw in selected
        if filename.is_relative_to(test_root)
        or filename == src_tests
        or filename.is_relative_to(src_tests_dir)
    ]
    production = [
        summarize_file(raw)
        for filename, raw in selected
        if filename.is_relative_to(source_root)
        and filename != src_tests
        and not filename.is_relative_to(src_tests_dir)
    ]
    other = [item for item in files if item not in production and item not in tests]
    if not production:
        raise SystemExit(f"coverage mapped no production source files for crate: {crate}")
    totals = {"lines": {"covered": 0, "count": 0}, "functions": {"covered": 0, "count": 0}}
    for item in production:
        for metric in totals:
            totals[metric]["covered"] += item[metric]["covered"]
            totals[metric]["count"] += item[metric]["count"]
    if totals["lines"]["count"] == 0 or totals["functions"]["count"] == 0:
        raise SystemExit(f"coverage mapped no line/function coverage for crate: {crate}")
    report["crates"][crate] = {
        "production_files": production,
        "test_files": tests,
        "other_instrumented_files": other,
        "production_totals": totals,
    }
    for metric in totals:
        report["production_totals"][metric]["covered"] += totals[metric]["covered"]
        report["production_totals"][metric]["count"] += totals[metric]["count"]

for metric in report["production_totals"]:
    value = report["production_totals"][metric]
    value["percent"] = pct(value["covered"], value["count"])
for crate in report["crates"].values():
    for metric, value in crate["production_totals"].items():
        value["percent"] = pct(value["covered"], value["count"])

(run / "coverage-summary.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
lines = [
    "# LLVM production Rust coverage",
    "",
    f"- Partial selection: `{str(report['partial']).lower()}`",
    f"- Crates: {', '.join(crates)}",
    "- Scope: source files under each selected crate's `src/`; `tests/`, `src/tests.rs`, and `src/tests/**` are listed separately and excluded from production totals.",
    "- Inline `#[cfg(test)]` modules elsewhere in `src/` remain part of production-file source accounting; inspect raw JSON/LCOV for those separate line and function hits.",
    "- Coverage is measured from actual locked Rust test execution. No stubs or synthetic line-hit probes are used.",
    "- This is not a Gortex EdgeTest/graph coverage result.",
    "",
    "| Crate | Line covered/count | Line % | Function covered/count | Function % |",
    "|---|---:|---:|---:|---:|",
]
for crate in crates:
    totals = report["crates"][crate]["production_totals"]
    lines.append(
        f"| `{crate}` | {totals['lines']['covered']}/{totals['lines']['count']} | "
        f"{totals['lines']['percent']:.2f}% | {totals['functions']['covered']}/{totals['functions']['count']} | "
        f"{totals['functions']['percent']:.2f}% |"
    )
totals = report["production_totals"]
lines.extend([
    "",
    "## Production totals",
    "",
    f"- Lines: {totals['lines']['covered']}/{totals['lines']['count']} ({totals['lines']['percent']:.2f}%)",
    f"- Functions: {totals['functions']['covered']}/{totals['functions']['count']} ({totals['functions']['percent']:.2f}%)",
    "",
    "Raw JSON, LCOV, text reports, manifests, and per-crate test logs remain beside this file.",
])
(run / "SUMMARY.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
PY

STABLE="$RECEIPTS/current"
if [[ "$PARTIAL" == true ]]; then
    STABLE="$RECEIPTS/current-partial"
fi
if [[ -e "$STABLE" && ! -L "$STABLE" ]]; then
    echo "refusing non-symlink receipt pointer: $STABLE" >&2
    exit 2
fi
cat "$RUN/SUMMARY.md"
printf '\nReceipts: %s\nStable: %s\n' "$RUN" "$STABLE"
printf 'PASS\n' > "$RUN/verdict.txt"
ln -sfn "$(basename "$RUN")" "$STABLE"
RUN_SUCCESS=true
