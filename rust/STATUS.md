# Migration status

## Current checkpoint

Committed native checkpoint: `b3635a21b463e82b630ab0266b24e490921dd6c8` (`Journal replacement identity and safely finish proved stalled recovery`). Release guard: `0434aeb2afceb64622bfa773c2b02c4361538094` (`Guard release publication and record native acceptance evidence`).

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
- the final aggregate candidate run at `/tmp/guerite-migration-root-receipts/run-20261202T223511Z-762319.B3YdHi`: exit 0/PASS on clean `b3635a2`, all 17 crates, 335 original Python tests, 27 private scenario-harness unit tests, four Engine parity scenarios, and both 46/46 HTTP replays from the no-fallback native candidate;
- staged packaging context verification plus final locked AMD64 and AArch64 release builds and no-Docker `--check` in the release evidence;
- no production Python caller is required by the assembled executable.

The aggregate receipt above is a completed PASS and is also available through `/tmp/guerite-migration-root-receipts/current`. A Gortex review was not part of that run; Docker remained explicitly skipped.

Same-swap recovery now has a durable journaled proof boundary: it may remove only the exact replacement identity after that replacement is proved stopped and the original is independently proved canonical, running, and healthy, and removal is non-forced. If identity, journal proof, original state, or drift checks are unavailable, the transition stays held rather than guessing.

## What remains deliberately outside the proof

- actual workspace Docker daemon, socket/group behavior, private endpoint networking, image build/run, registry metadata, publication, canary, and rollback;
- native ARM64 hardware or an actual ARM64 image; the recorded ARM64 result is cross-build plus QEMU `--check`;
- real Pushover/webhook delivery and deployment credentials;
- real mounted-state permission/ownership behavior outside the tested private state fixtures;
- full Gortex coverage acceptance and release approval.

The candidate `rust/Dockerfile` and verifier are staged packaging evidence only. The root [`Dockerfile`](../Dockerfile), root Makefile, Python package, tests, and workflow were preserved.

## Safety blockers

The durable same-swap recovery follow-up and release guard are committed and passing their reviewed checks. Old Python/unproved same-swap states, running replacements, and drifted identities remain held. Live legacy cut-over behavior is still unverified and must not be generalized beyond the proved native journal path.

## Gortex checkpoint review

The latest required-fresh Gortex compare review remains **BLOCK**. `.git/port-baseline/gortex-final-review.json` reports zero rule findings, but **51 of 282 changed files** carry CRITICAL blast-radius risk, with **42 without graph-associated covering tests**. That graph result is distinct from successful private Cargo, scenario, replay, release, and process tests; those tests do not erase the coverage/blast-radius assessment.

Treat this as a cut-over blocker, not release approval.

## Cut-over criteria

The migration is not ready for release until:

1. retain and continue reproducing the completed 17-component aggregate PASS;
2. resolve the Gortex compare verdict from BLOCK to explicit approval;
3. validate the committed same-swap recovery and release guard in real private-Docker staging without weakening their held-state behavior;
4. native Docker staging exercises the real endpoint and lifecycle without credentials or ambient-daemon shortcuts;
5. AMD64 and ARM64 packaged artifacts receive their required native/image proof;
6. a retained Python rollback image and executable rollback procedure are recorded;
7. publication policy and the staged canary are approved independently.

See [README.md](README.md), [PARITY.md](PARITY.md), and [assembly/README.md](assembly/README.md) for the commands and evidence boundaries.