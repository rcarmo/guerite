#!/usr/bin/env bash
# Reuse the Rust port's exact fixture manifest, launcher proof and negative control.
set -euo pipefail
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
: "${GO:=go}" "${PYTHON:=python3}" "${GUERITE_REPLAY_RECEIPTS:?set an exclusive absolute receipt directory}"
python=$(command -v "$PYTHON")
venv=$(cd "$(dirname "$python")/.." && pwd)
[[ -f "$venv/pyvenv.cfg" && -x "$venv/bin/python" ]] || { echo 'PYTHON must name the Python oracle virtualenv interpreter' >&2; exit 2; }
[[ -z $(git -C "$root" status --porcelain -- go guerite rust tests pyproject.toml) ]] || {
    echo 'Commit the candidate and keep the fixture and oracle sources clean before replay.' >&2
    exit 2
}
work=$(mktemp -d "${TMPDIR:-/tmp}/guerite-go-replay.XXXXXX")
trap 'rm -rf "$work"' EXIT
# The replay writes its own files beside the fixture checkout, not in /work.
git clone --shared --quiet -- "$root" "$work/source"
ln -s -- "$venv" "$work/source/.venv"
(cd "$work/source/go" && "$GO" build -trimpath -o "$work/guerite" ./cmd/guerite)
bash "$work/source/rust/verify-native-replay.sh" "$work/guerite"
