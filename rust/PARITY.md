# Verified migration acceptance scope

`rust/verify-migration.sh` is an aggregate component/candidate evidence tool. It is not release approval and never treats unsupported infrastructure as a pass.

## Stable evidence locations

Each run creates a fresh directory below `GUERITE_VERIFY_RECEIPTS` (default `/tmp/guerite-migration-receipts`). Caller receipt paths are never recursively removed. The symlink `.../current` advances only after the requested mode ends with `PASS`. Failed or interrupted runs retain `RUNNING`/`FAIL` in their private directory and do not replace the last successful pointer.

The default matrix is exact and complete. `--components` is rejected: a subset cannot produce full candidate acceptance. The verifier pins this source inventory (including `app`, `is-monitored-event-rs`, and `docker-lifecycle`) and fails when crates appear, disappear, or move without an explicit inventory update.

Component evidence covers `app`, `assembly`, `create-config`, `docker`, `docker-lifecycle`, `effects`, `http-api`, `is-monitored-event-rs`, `lifecycle`, `native`, `notify`, `production`, `recovery-effects`, `runtime`, `scan`, `schedule`, and `state`. Each crate runs fmt, strict locked Clippy, locked all-target tests, and Oak Oil with an isolated target directory.

The verifier then runs the original Python suite, explicit Python-oracle parity tools, scenario harness unit tests, and context-only packaging checks. `--skip-packaging` can only skip that packaging step; it does not permit a partial component matrix and is not a release proof.

## Pinned candidate identity

`--candidate` performs a locked same-run build of `rust/assembly` and selects its executable from Cargo JSON. `--candidate /absolute/executable` accepts the supplied path only when its ELF SHA-256 matches that source-built artifact. The standalone replay verifier rejects scripts and every other non-ELF positive candidate.

Candidate mode records:

- candidate path and SHA-256;
- Git HEAD and whether the worktree is dirty;
- hashes for all four baseline scenario JSON files;
- the exact 46 HTTP manifest names and SHA-256 values;
- separate Python oracle and candidate scenario JSON;
- separate Python oracle and native replay JSON **and text reports**, plus a manifest digest report.

The mandatory fake-Docker baseline scenarios are exactly (and the checkpoint 4/4 result is recorded, not inferred from HTTP replay):

1. `no_restart`;
2. `no_workload`;
3. `recreate_rollback`;
4. `scheduled_restart`.

`GUERITE_NATIVE_BINARY` is explicitly removed for Python oracle launches. The native path is wrapped to witness direct launches. Rust Anything keeps one persistent server, so acceptance requires at least one launch and records the actual count rather than assuming one process per case. A deliberately failing candidate must launch and fail its selected replay. The 46 TOML and paired `.body` fixtures plus `rust/app-cases/rust-anything.json` are pinned by name and content hash.

Candidate mode runs the complete component matrix, then performs a fresh locked `rust/assembly` build and selects that binary from Cargo JSON before scenarios or replay. A supplied path cannot bypass the source build and must match its SHA-256 exactly. A missing, changed, failed, or skipped case is fatal; if the current assembly does not compile, acceptance fails rather than falling back to an older executable.

The final clean `b3635a2` run at `/tmp/guerite-migration-root-receipts/run-20261202T223511Z-762319.B3YdHi` exited 0 and recorded `PASS`: all 17 crates, 335 original Python tests, 27 private harness unit tests, four Engine parity scenarios, and both 46/46 HTTP runs from the no-fallback candidate. Final locked AMD64/AArch64 release and no-Docker `--check` evidence also passed, as did staged packaging context verification. The run wrote Docker and Gortex as not run; those statuses are not converted into passes.

## Runtime no-Python proof and limits

A successful native replay proves that the recorded HTTP candidate launches used the supplied executable for those 46 requests, with Python absent from the candidate process. At checkpoint `b3635a2`, the assembled candidate passed four strict fake-Engine scenarios covering state, mutations, and notifications, and `rust/assembly` has a composed production scanner/lifecycle/recovery/state/notification/prune path. Durable same-swap recovery is intentionally strict: only the exact journaled replacement may be removed, only non-forced and after proof that it is stopped and the original is canonical, running, and healthy. Missing proof, Python/unproved state, running replacements, and identity drift stay held. Together these are evidence of a non-Python runtime path and bounded assembly behavior, not proof of every deployment effect.

Still to prove in the packaged/real-Docker environment: live socket/TLS behavior, complete lifecycle and recovery failure combinations, filesystem permissions/mount ownership, real notification destinations, and the previously held destructive cleanup policy.

Still outside this acceptance matrix:

- live Docker daemon/socket/group, TLS interoperability, and real container/image/network cleanup;
- all monitor action and recovery combinations beyond the four private scenarios;
- native ARM64 hardware or ARM64 images/manifests; checkpoint ARM64 evidence is a locked cross-build plus QEMU `--check`, not native hardware;
- real Pushover/webhook delivery and deployment credentials;
- packaged filesystem permission and mount behavior;
- canary, publication, and rollback operations.

## Unsupported infrastructure

The verifier never probes ambient Docker and writes `docker.status` as not run. The packaging verifier independently supports an optional smoke only with an explicit disposable endpoint and unique tag. ARM64 is reported from installed target state, never inferred from GNU/musl equivalence.

## Gortex

`--gortex` requires all three explicit inputs:

- `GORTEX_DAEMON_SOCKET`: an existing isolated Unix socket;
- `GORTEX_REPO`: the tracked repository directory;
- `GORTEX_RESULTS_DIR`: an existing exclusive results parent.

The script creates a fresh result subdirectory, reviews `--base main`, and accepts only the literal verdict `APPROVE`. `REVIEW`, `BLOCK`, unknown, missing, or malformed verdicts fail. Passing component/parity evidence cannot override a non-APPROVE verdict.

The 17-component aggregate has completed with PASS for the receipt above (and the successful stable `current` pointer). Release guard `0434aeb2afceb64622bfa773c2b02c4361538094` is committed, but this remains an acceptance checkpoint, not live release approval. The required-fresh Gortex compare still reports BLOCK (51/282 CRITICAL, 42 without graph-associated coverage, zero rule findings), and actual Docker/image work remains not run. Release acceptance still requires explicit Gortex approval, real private-Docker staging, native/image proof for the required architectures, publication review, and a retained Python rollback digest. Legacy Python recovery limitations remain outside the proved native journal path.

## Common commands

```bash
rust/verify-migration.sh
rust/verify-migration.sh --candidate /absolute/path/to/guerite
GORTEX_DAEMON_SOCKET=/absolute/private.sock \
GORTEX_REPO=/absolute/repo \
GORTEX_RESULTS_DIR=/absolute/results \
  rust/verify-migration.sh --gortex --skip-packaging
```
