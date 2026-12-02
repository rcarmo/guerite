#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
MAIN="$ROOT/rust/app/src/main.rs"

python3 - "$MAIN" <<'PY'
from pathlib import Path
import sys

path = Path(sys.argv[1])
source = path.read_text(encoding="utf-8")
old = "SocketAddr::from(([0, 0, 0, 0], port))"
new = "SocketAddr::from(([127, 0, 0, 1], port))"
if old not in source:
    if new not in source:
        raise SystemExit(f"refusing to harden unknown generated listener in {path}")
else:
    path.write_text(source.replace(old, new), encoding="utf-8")
PY
