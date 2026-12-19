#!/usr/bin/env python3
"""Check that selected service regressions fail their intended assertions."""

import argparse
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
# Target one verified source expression and one named failing assertion.
CASES = (
    ("scope", "scan.go", "s.Scope != nil && (!hasScope || scope != *s.Scope)",
     "s.Scope != nil && !hasScope && scope != *s.Scope",
     "TestScanDecisionMatrix/scope_then_include_then_exclude", "selected"),
    ("cooldown", "scan.go", "name != c.Name || !m.policy.ActionAllowed(name, now, s.ActionCooldownSeconds)",
     "name != c.Name", "TestScanCooldownBoundary", "cooldown boundary"),
    ("replacement-image", "replace.go", 'image == "" || live.ImageID != image',
     'image == ""', "TestReplacementPreflightRejectsUnprovenCreate/wrong-image", "mutations"),
    ("rollback-protection", "recovery.go", 'record.Status == "failed" || record.Status == "in-progress"',
     'false', "TestPruneHoldsForUnresolvedUpgradeJournal", "prune must hold before engine reads or effects"),
    ("late-canonical-id", "recovery.go", "current.ID == canonical.ID && current.Name", "current.Name",
     "TestPruneRechecksLiveIdentities/canonical-replaced", "missing protected image result"),
    ("volume-source", "volume.go", '"Source": mount.name, "Target": target', '"Source": target, "Target": target',
     "TestCreatePreservesVolumeIdentityAndOptions", "host config ="),
    ("http-trigger", "runtime.go", "\n\t\t\ttrigger()\n", "\n",
     "TestHTTPAPIWakesIdleRuntimeAndCancels", "did not observe 2 scans"),
    ("network-promotion", "replace.go", "if err := networks.verify(ready.Data); err != nil {",
     "if err := networks.verify(ready.Data); false && err != nil {",
     "TestReplacementNetworkContract/wrong-id", "effects="),
    ("recovery-scope", "recovery.go", "!m.matchesContainerFilters(live, name) || noRestart(live, m.settings) || record.TargetImageID",
     "noRestart(live, m.settings) || record.TargetImageID",
     "TestStalledRollbackDoesNotRemoveForeignReplacement", "rollback mutated foreign replacement"),
    ("expected-alert-dedup", "expected.go", "age >= grace && !entry.AlertClaimed &&",
     "age >= grace &&",
     "TestExpectedAlertOnlyGraceDedupAndRecovery", "duplicate outage notice count"),
    ("expected-identity-proof", "expected.go", "live.Name != name || live.ImageID ==",
     "live.ImageID ==",
     "TestExpectedStartObservesIdentityDriftBeforeMutation", "start ran after"),
    ("expected-no-restart", "expected.go", "|| target.NoRestart || m.settings.DryRun",
     "|| false || m.settings.DryRun",
     "TestExpectedRestartBlocksUnsafeModes/no-restart-target", "unsafe mode allowed"),
    ("expected-delivery-progress", "expected.go", "if progress.Pushover && progress.Webhook {",
     "if progress.Pushover {",
     "TestExpectedNotificationFailureRetainsProgressAcrossRestart", "failed delivery lost outage claim"),
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--receipts", type=Path, required=True)
    args = parser.parse_args()
    args.receipts.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="guerite-go-mutations-") as temp:
        scratch = Path(temp)
        shutil.copyfile(ROOT / "go.mod", scratch / "go.mod")
        shutil.copytree(ROOT / "internal", scratch / "internal")
        env = os.environ.copy()
        for name, file, before, after, test, assertion in CASES:
            path = scratch / "internal/service" / file
            original = path.read_text()
            if original.count(before) != 1:
                raise SystemExit(f"{name}: expected one mutation site")
            target = f"^{test.replace('/', '$/^')}$"
            cmd = [env.get("GO", "go"), "test", "-count=1", "./internal/service", "-run", target]
            baseline = subprocess.run(cmd, cwd=scratch, env=env, text=True, capture_output=True, timeout=30)
            if baseline.returncode != 0:
                raise SystemExit(f"{name}: unmodified control did not pass\n{baseline.stdout}\n{baseline.stderr}")
            try:
                path.write_text(original.replace(before, after))
                result = subprocess.run(cmd, cwd=scratch, env=env, text=True, capture_output=True, timeout=30)
            finally:
                path.write_text(original)
            text = result.stdout + result.stderr
            (args.receipts / f"{name}.txt").write_text(text)
            if result.returncode == 0 or f"--- FAIL: {test}" not in text or assertion not in text:
                raise SystemExit(f"{name}: expected assertion did not fail\n{text}")
            print(f"{name}: rejected by {test}")


if __name__ == "__main__":
    main()
