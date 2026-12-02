# Migration status

## Current checkpoint

Committed checkpoint: `e7324e09a8369ccf0b9589eede20e49493cbd6d0` (`Assemble and verify the native Guerite service`).

At this checkpoint, `rust/assembly` is the composed native `guerite` service. It owns the runtime scanner, production scan engine, Docker/effects adapters, authoritative state, notifier, event gate, HTTP API, lifecycle hooks, recovery, and prune composition. The process has no Python fallback.

Verified evidence for the checkpoint includes:

- locked native AMD64 `rust/assembly` release build and successful `--check` configuration validation;
- locked `aarch64-unknown-linux-gnu` release cross-build, followed by QEMU `--check`; this is cross-built emulation evidence, not native ARM64 hardware or container-image evidence;
- four strict private-fake-Engine scenario comparisons, with state, mutations, notifications, and request details matching Python:
  - `no_restart`;
  - `no_workload`;
  - `recreate_rollback`;
  - `scheduled_restart`;
- native and Python Rust Anything HTTP replay: 46/46 for each, zero skips; the candidate launch was directly witnessed, and a deliberately failing candidate launched and failed as required;
- the completed aggregate candidate run at `/tmp/guerite-migration-root-receipts/run-20261202T214633Z-634754.4DVOrz`: exit 0/PASS, all 17 crates, 335 original Python tests, 27 private scenario-harness unit tests, four Engine parity scenarios, and both 46/46 HTTP replays;
- staged packaging context verification and the locked AArch64 release cross-build in that aggregate run;
- no production Python caller is required by the assembled executable.

The aggregate receipt above is a completed PASS and is also available through `/tmp/guerite-migration-root-receipts/current`. A Gortex review was not part of that run; Docker remained explicitly skipped.

## What remains deliberately outside the proof

- actual workspace Docker daemon, socket/group behavior, private endpoint networking, image build/run, registry metadata, publication, canary, and rollback;
- native ARM64 hardware or an actual ARM64 image; the recorded ARM64 result is cross-build plus QEMU `--check`;
- real Pushover/webhook delivery and deployment credentials;
- real mounted-state permission/ownership behavior outside the tested private state fixtures;
- full Gortex coverage acceptance and release approval.

The candidate `rust/Dockerfile` and verifier are staged packaging evidence only. The root [`Dockerfile`](../Dockerfile), root Makefile, Python package, tests, and workflow were preserved.

## Safety blockers

The current unsafe/destructive legacy recovery and cleanup path remains a hold point. The same-swap recovery follow-up and release guard are under review; no PASS is claimed for them. Any accepted follow-up must still prove ownership, conservative cleanup, and failure handling before destructive operations are enabled.

## Gortex checkpoint review

The checkpoint compare review remains **BLOCK**. The receipt `.git/port-baseline/gortex-native-checkpoint-review.json` reports zero rule findings, but **51 of 281 changed files** carry CRITICAL blast-radius risk, with **42 without graph-associated covering tests**. That graph result is distinct from successful private Cargo, scenario, replay, and process tests; those tests do not erase the coverage/blast-radius assessment.

Treat this as a cut-over blocker, not release approval.

## Cut-over criteria

The migration is not ready for release until:

1. retain and continue reproducing the completed 17-component aggregate PASS;
2. resolve the Gortex compare verdict from BLOCK to explicit approval;
3. complete review and audit of the same-swap recovery follow-up and release guard, replacing the destructive legacy/recovery hold with proved safe cleanup;
4. native Docker staging exercises the real endpoint and lifecycle without credentials or ambient-daemon shortcuts;
5. AMD64 and ARM64 packaged artifacts receive their required native/image proof;
6. a retained Python rollback image and executable rollback procedure are recorded;
7. publication policy and the staged canary are approved independently.

See [README.md](README.md), [PARITY.md](PARITY.md), and [assembly/README.md](assembly/README.md) for the commands and evidence boundaries.