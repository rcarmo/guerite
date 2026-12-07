#!/usr/bin/env python3
"""Run unchanged Python and the Go executable against the Rust fault fixtures."""

import argparse
import json
from pathlib import Path
import sys
import tempfile
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "rust" / "scenarios"))
import harness


def engine_style_inspect(inspect):
    def inspect_container(model, identifier):
        data = inspect(model, identifier)
        # The Rust harness stores Create.Image (a tag) directly as Image on
        # synthetic replacements. A real Engine returns the immutable ID.
        # Resolve only tags the fixture already owns; unknown tags stay unknown.
        try:
            data["Image"] = model.inspect_image(data["Image"])["Id"]
        except KeyError:
            pass
        return data

    return inspect_container


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--receipts", type=Path, required=True)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    args.receipts.mkdir(parents=True, exist_ok=True)
    failed = []
    with tempfile.TemporaryDirectory(prefix="guerite-go-scenarios-") as temp:
        work = Path(temp)
        for path in sorted((ROOT / "rust/scenarios/scenarios").glob("*.json")):
            oracle = harness.run_scenario(
                path, [sys.executable, "-m", "guerite"],
                role=harness.ORACLE_ROLE, work_root=work / "oracle" / path.stem,
            )
            candidate_path = path
            if path.stem == "recreate_rollback":
                # Go must prove both identities again before rollback removal
                # and restore. Keep every other expected read and effect intact.
                fixture = json.loads(path.read_text())
                fixture["expected_reads"] += ["inspect:new-1", "inspect:api-0001"]
                candidate_path = work / path.name
                candidate_path.write_text(json.dumps(fixture))
            inspect = harness.EngineModel.inspect_container
            with patch.object(harness.EngineModel, "inspect_container", engine_style_inspect(inspect)):
                candidate = harness.run_scenario(
                    candidate_path, [str(binary)], work_root=work / "go" / path.stem,
                )
            for role, result in (("python", oracle), ("go", candidate)):
                destination = args.receipts / f"{path.stem}-{role}.json"
                destination.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
                problems = [k for k, v in result["checks"].items() if not v]
                print(f"{path.stem} {role}: {'PASS' if not problems else ', '.join(problems)}")
                if not result["passed"]:
                    failed.append(destination)
    return bool(failed)


if __name__ == "__main__":
    raise SystemExit(main())
