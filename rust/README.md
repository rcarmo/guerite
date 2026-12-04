# Guerite Rust migration

This directory is the reproducible migration and acceptance surface for the `rust` branch. The original Python application and root packaging remain present as rollback/oracle references while `rust/assembly` provides the tested native service checkpoint.

## Current checkpoint

Native checkpoint `b3635a21b463e82b630ab0266b24e490921dd6c8` completes the composed `guerite` service, including dual-reviewed durable same-swap recovery. Release guard `0434aeb2afceb64622bfa773c2b02c4361538094` is committed. This is not the earlier 100%-fallback scaffold.

Verified checkpoint evidence:

- locked AMD64 and `aarch64-unknown-linux-gnu` release builds, each followed by a no-Docker `--check` (AArch64 through QEMU, not native ARM64 hardware or an image);
- 4/4 strict fake-Engine scenario comparisons: state, Docker mutations, notifications, and model/request details match the Python oracle;
- native/oracle HTTP replay at 46/46 with zero skips, a directly witnessed candidate launch, and a deliberately failing negative candidate;
- the assembled process executes Rust runtime/scan/effects/state/notification paths with no Python fallback;
- private component, scenario, and process tests cover the assembled wiring described in [assembly/README.md](assembly/README.md).

The final aggregate candidate run at `/tmp/guerite-migration-root-receipts/run-20261202T223511Z-762319.B3YdHi` exited 0 with `PASS` on clean `b3635a2`: all 17 crates, 335 original Python tests, 27 private scenario-harness tests, the four Engine parity scenarios, and both 46/46 HTTP replays. It is the no-fallback candidate. Final locked AMD64 and AArch64 release builds passed their no-Docker `--check`; staged packaging context passed. Actual workspace Docker, a built/running image, registry behavior, and publication were not exercised.

## Safety and fixture model

[`fixtures/guerite_launcher.py`](fixtures/guerite_launcher.py) starts a private loopback fake Docker Engine and does not contact a real daemon. It uses temporary state, disables real notification destinations, and exposes no deployment credentials. The launcher provides a Python oracle or launches the supplied native binary through an explicit fixture path, so replay can verify both sides without a Python fallback hidden inside the candidate.

The scenario harness is under [`scenarios/`](scenarios/). Its four baseline cases compare state, mutations, notifications, request shapes, and transcripts. Rust Anything HTTP replay covers the preserved 46-case API/error inventory; it is useful, but not a replacement for lifecycle scenario coverage.

## Evidence commands

From the repository root:

```bash
# Build/check the assembled candidate (do not run the rust/runtime scaffold)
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

`rust/assembly` builds the native monitor. The similarly named binary under `rust/runtime` can
validate configuration but cannot run the monitor. `rust/app` is the earlier Python launcher.

The native candidate reads Docker client `config.json` from `$DOCKER_CONFIG` or `$HOME/.docker`.
Registry credentials are scoped to the image registry. Named Docker credential helpers must be
available on the monitor's `PATH`; they run without a shell. Pull failures stop the update even if
the daemon serves an old cached tag. For recreate, per-daemon proxy settings take precedence over
the default stanza, and explicit container environment keys take precedence over proxy defaults.
An explicit Docker API version must fit the daemon's advertised range. Raw Docker JSON responses
have a 32 MiB limit. Docker `304 Not Modified` acknowledges only an already-satisfied start or stop.

When a bearer token is configured, the HTTP API requires exactly one `Authorization` header.
During discovery, a newer inspection can revoke an earlier label even when a stale list query
still returns the container.

With rolling restart enabled, Rust breaks ties between ready containers in the same Compose project
by base name. Python's order for unrelated names is not stable. Declare a dependency when the order
matters instead of relying on listing order.

Dry-run skips interrupted-upgrade recovery and leaves its journal in place. Orphan promotion
requires the recorded container ID and image, plus any recorded temporary name. An orphan
replacement needs a recorded temporary name and proof that the original ID is absent. After
renaming an original during recovery, Rust rechecks the replacement before starting the original.

## Current cut-over holds

1. Required-fresh Gortex compare review is still **BLOCK**: zero rule findings, but 51 of 282 changed files have CRITICAL blast-radius risk, including 42 without graph-associated covering tests. Private tests passing do not satisfy that graph/coverage gate.
2. Durable same-swap recovery is now implemented: cleanup can remove only the exact proved stopped replacement, and only after the original is proved canonical, running, and healthy. Python-held, unproved, still-running, or drifted state remains held conservatively. The committed release guard also passes; legacy Python cleanup limitations still require live cut-over review.
3. Actual Docker daemon, Docker image, and registry verification have not run in this workspace. The ARM64 result is locked cross-build plus QEMU `--check`, not native hardware or image proof.
4. The aggregate is a passing acceptance checkpoint, not live release, canary, or rollback approval.

The root [`Dockerfile`](../Dockerfile), root `Makefile`, Python tests, and existing workflows remain unchanged.

## Migration evidence and next work

Dependency decisions, component evidence, and remaining blockers are recorded in [STATUS.md](STATUS.md), [PARITY.md](PARITY.md), [`research/`](research/), and component-local READMEs. Continue with live private-Docker staging, root-candidate packaging/image proof, legacy limitation review, and Gortex acceptance before considering publication or cut-over.