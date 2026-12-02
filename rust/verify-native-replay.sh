#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
if [[ $# -ne 1 ]]; then
    echo "usage: $0 /absolute/path/to/native-guerite" >&2
    exit 2
fi
native_binary=$1
if [[ "$native_binary" != /* || ! -x "$native_binary" || -d "$native_binary" ]]; then
    echo "native binary must be an existing absolute executable file" >&2
    exit 2
fi

receipt_dir=$(mktemp -d "${TMPDIR:-/tmp}/guerite-native-replay.XXXXXX")
trap 'rm -rf "$receipt_dir"' EXIT
launcher="$ROOT/.venv/bin/python $ROOT/rust/fixtures/guerite_launcher.py"

rust-anything app replay "$ROOT" \
    --build "$launcher" \
    --json > "$receipt_dir/oracle.json"

GUERITE_NATIVE_BINARY="$native_binary" rust-anything app replay "$ROOT" \
    --build "$launcher" \
    --json > "$receipt_dir/native.json"

"$ROOT/.venv/bin/python" - "$receipt_dir/oracle.json" "$receipt_dir/native.json" <<'PY'
import json
import sys

for role, path in zip(("oracle", "candidate"), sys.argv[1:], strict=True):
    with open(path, encoding="utf-8") as handle:
        report = json.load(handle)
    if report.get("failures"):
        raise SystemExit(f"{role} replay failures were reported")
    if report.get("passed") != report.get("total"):
        raise SystemExit(f"{role} replay did not pass every discovered case")
    if report.get("skipped") != 0:
        raise SystemExit(f"{role} replay skipped coverage")
    if report.get("total") != 46:
        raise SystemExit(
            f"{role} expected the preserved 46-case inventory, got {report.get('total')}"
        )
    print(f"{role}: {report['passed']}/{report['total']} passed; 0 skipped")
PY
