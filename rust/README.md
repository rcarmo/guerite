# Guerite Rust migration

This directory is the reproducible whole-app migration surface for the `rust` branch. It keeps the Python application unchanged while Rust Anything records behavior, owns the Rust front door, and verifies each port before cut-over. The `rust/native/` directory is separately owned and intentionally outside this workflow.

## Current state

- Original Python baseline: 335 tests passing.
- Gortex's original Python-only audit baseline: grade **B**, 72.7 across 518 callable symbols. The on-demand refreshed graph including this Rust snapshot is grade **C**, 69.2 across 770 callable symbols; that is a distinct broader-scope result, not a regression of the Python-only baseline.
- Rust Anything plan: one Python unit (`guerite/`, 3,061 lines, 6 source files), marked caution because it currently contains the whole application.
- Whole-app HTTP smoke recording: 46 baseline cases. Five are explicit; 41 are generated request traps, and almost all traps exercise missing-path/404 fallback behavior rather than migrated application logic. The current timing normalizer can replace both complete initial-scan metric lines with `[..]`, so these cases do **not** prove a scan occurred or that metric labels are stable.
- Generated Rust front door: `rust/app/` with zero native unit tests at this stage.
- Verified front-door parity: 46/46 cases, with a 100% fallback rate. This is intentionally a baseline, not a completed port.
- Pure-pilot smoke: `is_monitored_event` has 213/213 recorded cases, 47 held-out cases in the latest gate, and a passing Rust Anything gate.
- No production Python caller has been switched to Rust yet. The completed pilot is verified in isolation; the workflow deliberately does not rerun `go` in cut-over mode.
- `app lift` remains blocked until every unit is implemented, gated, wired, and all undecided obligations are exercised, waived, or attested.

## Safety model

`rust/fixtures/guerite_launcher.py` starts a private in-process fake Docker Engine. It exposes only the local endpoints needed by the original Docker SDK, always returns an empty container list, and never emits Docker events. The fixture uses temporary state, disables configured notification destinations, and sends no real Docker, Pushover, or webhook requests. The fixed bearer value in `http-cases.jsonl` is a public test value, never a deployment credential.

The launcher constructs a minimal child environment instead of inheriting deployment `GUERITE_*`, `DOCKER_*`, or proxy variables. It binds both the fake Docker endpoint and the HTTP front door to loopback, uses temporary state, and keeps a fixed public fixture token local to the test process. On Linux the launcher uses `PR_SET_PDEATHSIG` and validates that the setup succeeded, so abrupt front-door death terminates the fixture; other platforms are explicitly unsupported for that guarantee. Normal shutdown uses a bounded SIGTERM grace period, with SIGKILL only as an eventual fallback. `harden-front-door.sh` is run after every front-door scaffold so regeneration cannot restore the generated all-interface listener.

The app recording normalizes only the two initial-scan counters. They are timing-sensitive because Guerite opens its HTTP listener immediately before its first monitor scan. Container, update, failure counts, authentication results, statuses, bodies, and all other response content remain strict.

## Reproduce it

Install/provide these tools on `PATH` (plus the normal repository Python virtual environment):

- `rust-anything` 5.x
- Oak Oil (`cargo-oil` / `cargo oil`) 0.4+
- stable Rust, Cargo, rustfmt, and Clippy
- Gortex, with an isolated read-only daemon tracking this repository

From the repository root on the `rust` branch:

```bash
rust/migrate.sh analyze
rust/migrate.sh record
rust/migrate.sh scaffold
GORTEX_DAEMON_SOCKET=/absolute/path/to/gortex.sock rust/migrate.sh verify
```

`rust/migrate.sh all` performs analysis, recording, scaffolding, and verification. It never starts an external coding agent. `--help` requires no toolchain or repository prerequisites. Set `GUERITE_ALLOW_NO_GORTEX=1` only for an explicitly Gortex-free local check; verification removes stale Gortex outputs first and marks such a run skipped. Receipts and `.build/` artifacts are generated/ignored, not source.

## Automatic port loop

Rust Anything can hand `TASK.md` to a coding process that reads its prompt from standard input:

```bash
rust/migrate.sh port
```

The workflow no longer accepts or invokes an agent command. `rust/migrate.sh port` runs only Rust Anything scaffold/record without an agent. Give the resulting `TASK.md` to an explicitly approved MAI Code 2 session, edit only the generated `src/port.rs`, then rerun `rust/migrate.sh port`; that path runs build/diff/gate in isolation and never enables the Python binding or rewrites production Python. The separate `app wire` step remains an explicit reviewed cut-over action.

The scaffold path profiles the 335-test workload, bridges the selected pure pilot, records behavior, and writes `TASK.md`. Completed implementation is verified with build/diff/gate. The current one-unit analyzer shape means later migration work can be large; splitting behavior into independently testable internal Rust modules remains preferred even though Python is analyzed as one unit.

## Authoritative checks

`rust/migrate.sh verify` runs, in order:

1. all Python tests;
2. `cargo oil build` and `cargo oil test` for the Rust front door;
3. ordinary `cargo check --all-targets` and `cargo test --all-targets`;
4. `rust/native/` fmt, Clippy, tests, Oak Oil tests, and 51-field Python parity for the native settings slice;
5. all 46 whole-app replay cases, after checking the essential five-case inventory, exact pass/total equality, and zero skips;
6. Gortex's repository audit when a socket is explicitly supplied.

Replay uses the exact executable produced in `rust/.build/app-target`; it does not guess a Cargo `target/` path. That Rust artifact currently fronts the Python fixture, whose production behavior remains 100% fallback. The native settings crate is also independently testable but is not wired into Python or `rust/app/` yet.

Oak Oil accelerates planning/execution. Ordinary Cargo remains authoritative for compilation and tests. Rust Anything replay is authoritative for black-box HTTP behavior. Receipts are written under `rust/receipts/` so independent auditors can inspect the exact result.

## Port order

1. Pure formatting/parsing utilities (`utils.py` and stateless monitor helpers), preserving Unicode and iteration-order behavior.
2. Configuration parsing, using explicit typed values and preserving invalid-value fallbacks.
3. Notification request construction/effect behavior, tested with local sinks only.
4. Docker selection and read-only inspection behind a private client abstraction.
5. Container lifecycle actions, rollback state, retry/backoff, and pruning.
6. Scheduler, HTTP API, event listener, and CLI/service orchestration.
7. Wire each completed unit into `rust/app/`, replay at 100%, then use `app lift` only when the fallback count is zero and obligations are resolved.

Dependency decisions and the known remaining work are recorded in `rust/research/` and `rust/STATUS.md`.
