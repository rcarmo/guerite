# Guerite Rust migration

This directory is the reproducible migration and acceptance surface for the `rust` branch. The original Python application and root packaging remain present as rollback/oracle references while `rust/assembly` provides the tested native service checkpoint.

## Current checkpoint

Checkpoint `e7324e09a8369ccf0b9589eede20e49493cbd6d0` assembled the real `guerite` binary. It is not the earlier 100%-fallback scaffold.

Verified checkpoint evidence:

- locked `rust/assembly` build and native `--check` on AMD64;
- locked `aarch64-unknown-linux-gnu` release cross-build plus QEMU `--check` (not ARM64 hardware or an ARM64 image);
- 4/4 strict fake-Engine scenario comparisons: state, Docker mutations, notifications, and model/request details match the Python oracle;
- native/oracle HTTP replay at 46/46 with zero skips, a directly witnessed candidate launch, and a deliberately failing negative candidate;
- the assembled process executes Rust runtime/scan/effects/state/notification paths with no Python fallback;
- private component, scenario, and process tests cover the assembled wiring described in [assembly/README.md](assembly/README.md).

The completed aggregate candidate run at `/tmp/guerite-migration-root-receipts/run-20261202T214633Z-634754.4DVOrz` exited 0 with `PASS`. It covered all 17 crates, the 335 original Python tests, 27 private scenario-harness unit tests, the four Engine parity scenarios, and both 46/46 HTTP replays. Staged packaging context verification and the locked AArch64 release cross-build passed. Actual workspace Docker, a built/running image, registry behavior, and publication were still not exercised.

## Safety and fixture model

[`fixtures/guerite_launcher.py`](fixtures/guerite_launcher.py) starts a private loopback fake Docker Engine and does not contact a real daemon. It uses temporary state, disables real notification destinations, and exposes no deployment credentials. The launcher provides a Python oracle or launches the supplied native binary through an explicit fixture path, so replay can verify both sides without a Python fallback hidden inside the candidate.

The scenario harness is under [`scenarios/`](scenarios/). Its four baseline cases compare state, mutations, notifications, request shapes, and transcripts. Rust Anything HTTP replay covers the preserved 46-case API/error inventory; it is useful, but not a replacement for lifecycle scenario coverage.

## Evidence commands

From the repository root:

```bash
# Build/check the assembled candidate
CARGO_TARGET_DIR=/tmp/guerite-assembly-target \
  cargo build --locked --manifest-path rust/assembly/Cargo.toml --bin guerite
/tmp/guerite-assembly-target/debug/guerite --check

# Full 17-component acceptance; do not shorten the matrix for release evidence
rust/verify-migration.sh

# Candidate acceptance (the verifier builds source and matches candidate SHA-256)
rust/verify-migration.sh --candidate

# Focused real replay verifier
rust/verify-native-replay.sh /absolute/path/to/guerite
```

`rust/verify-migration.sh` records separate oracle/candidate JSON and text reports, pins the four scenarios and 46 HTTP manifests, requires a directly witnessed native launch, and writes a PASS verdict only after the requested mode finishes. See [PARITY.md](PARITY.md) for exact receipt and approval boundaries.

## Current cut-over holds

1. Gortex compare review is still **BLOCK**: zero rule findings, but 51 of 281 changed files have CRITICAL blast-radius risk, including 42 without graph-associated covering tests. Private tests passing do not satisfy that graph/coverage gate.
2. Destructive legacy recovery/cleanup behavior remains a hold. The follow-up must prove ownership, conservative deletion, and failure handling before that path is enabled; the safe proved cleanup work is still pending.
3. Actual Docker daemon, Docker image, and registry verification have not run in this workspace. The ARM64 result is locked cross-build plus QEMU `--check`, not native hardware or image proof.
4. The 17-component aggregate is now a passing acceptance checkpoint, but the same-swap recovery follow-up and release guard remain under review; their PASS is not claimed.
5. The candidate does not yet establish release/canary/rollback approval.

The root [`Dockerfile`](../Dockerfile), root `Makefile`, Python tests, and existing workflows remain unchanged.

## Migration evidence and next work

Dependency decisions, component evidence, and remaining blockers are recorded in [STATUS.md](STATUS.md), [PARITY.md](PARITY.md), [`research/`](research/), and component-local READMEs. Continue by resolving the Gortex blast-radius findings, completing review of the same-swap recovery follow-up and release guard, and running real private-Docker staging before considering package or registry cut-over.