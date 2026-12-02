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

The mandatory fake-Docker baseline scenarios are exactly:

1. `no_restart`;
2. `no_workload`;
3. `recreate_rollback`;
4. `scheduled_restart`.

`GUERITE_NATIVE_BINARY` is explicitly removed for Python oracle launches. The native path is wrapped to witness direct launches. Rust Anything keeps one persistent server, so acceptance requires at least one launch and records the actual count rather than assuming one process per case. A deliberately failing candidate must launch and fail its selected replay. The 46 TOML and paired `.body` fixtures plus `rust/app-cases/rust-anything.json` are pinned by name and content hash.

Candidate mode runs the complete component matrix, then performs a fresh locked `rust/assembly` build and selects that binary from Cargo JSON before scenarios or replay. A supplied path cannot bypass the source build and must match its SHA-256 exactly. A missing, changed, failed, or skipped case is fatal; if the current assembly does not compile, acceptance fails rather than falling back to an older executable.

## Runtime no-Python proof and limits

A successful native replay proves that the recorded HTTP candidate launches used the supplied executable for those 46 requests, with Python absent from the candidate process. It does **not** prove the entire application is Python-free. Broader no-Python proof is available only when the concrete runtime/assembly path has a production scanner, lifecycle, recovery, state, notification, and prune assembly and the corresponding packaged process has exercised those effects. Until then, component tests and private HTTP replay are bounded evidence, not whole-application parity.

Still outside this acceptance matrix:

- live Docker daemon/socket/group, TLS interoperability, and real container/image/network cleanup;
- all monitor action and recovery combinations beyond the four private scenarios;
- native ARM64 binaries/images and multi-architecture manifests;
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

Release acceptance still requires resolved production effects/lifecycle/recovery/prune/notification blockers, real Docker staging, AMD64 and ARM64 proof, and a retained Python rollback digest.

## Common commands

```bash
rust/verify-migration.sh
rust/verify-migration.sh --candidate /absolute/path/to/guerite
GORTEX_DAEMON_SOCKET=/absolute/private.sock \
GORTEX_REPO=/absolute/repo \
GORTEX_RESULTS_DIR=/absolute/results \
  rust/verify-migration.sh --gortex --skip-packaging
```
