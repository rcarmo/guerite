# Production Rust execution coverage

[`measure-coverage.sh`](measure-coverage.sh) produces an execution-coverage receipt from real, locked Rust tests using LLVM source-based coverage.

## Prerequisites

```bash
rustup component add llvm-tools-preview
cargo install cargo-llvm-cov --version 0.9.2 --locked
```

The script pins `cargo-llvm-cov 0.9.2`, verifies `llvm-tools-preview`, and fails when either prerequisite is absent or has the wrong coverage-tool version.

## Run

```bash
# Complete production-crate measurement
rust/measure-coverage.sh

# Focused development run; receipt is explicitly marked partial
rust/measure-coverage.sh --crates scan,runtime
```

A caller can set absolute paths with `GUERITE_COVERAGE_TARGET` and `GUERITE_COVERAGE_RECEIPTS`. The shared target defaults to `/tmp/guerite-coverage-target` for dependency reuse. The script never deletes it. `CARGO_BUILD_JOBS` defaults to `1` so coverage remains usable under constrained memory; callers must opt in explicitly to parallel Cargo compilation. `--crates` requires a non-empty, exact comma-separated production-crate list with no empty entries. Every run creates a fresh `run-*` receipt under the receipt parent. A complete 15-crate run advances `current`; a strict subset advances `current-partial` only. Supplying all 15 names explicitly is canonicalized as a complete run. A single `flock` on the shared coverage target serializes every test/export/report phase so one run cannot overwrite another run's profile data. An `EXIT` trap converts `RUNNING` to `FAIL` on errors or signals, including failures after receipt creation.

After receipt creation, failures are terminal: a failed test, build, report export, malformed crate, zero mapped production file, zero line/function denominator, or signal writes `verdict.txt = FAIL` and cannot update `current`. Prerequisite and argument errors detected before receipt creation exit directly without creating a receipt.

## Measured scope

The complete inventory contains 15 production-oriented crates:

- `assembly`, `effects`, `scan`, `runtime`, `production`;
- `docker`, `docker-lifecycle`, `lifecycle`, `recovery-effects`;
- `create-config`, `notify`, `state`, `http-api`;
- `native`, `schedule`.

Production totals include instrumented files below each selected crate's `src/`. Files under integration `tests/`, `src/tests.rs`, and `src/tests/**` are measured in raw reports but listed separately and excluded from production totals. Relocating a test module between `src/tests.rs` and `src/tests/**` therefore cannot inflate production counts. Other inline `#[cfg(test)]` code compiled from `src/` is a normal part of LLVM execution accounting; this known limitation remains visible in raw JSON/LCOV and is not rewritten or synthetic.

The generated `rust/app` front door and `rust/is-monitored-event-rs` compatibility scaffold are excluded from the production scope. Registry dependencies, build outputs, target directories, and non-instrumented external fixtures are excluded. No line-hit stubs, forced branches, or synthetic probes are added.

## Evidence

Each run retains:

- `manifest.txt`: tool versions, target, Git identity, dirty state, scope, and partial/full marker;
- `verdict.txt`;
- `SUMMARY.md`;
- `coverage-summary.json` with per-file line/function counts and production totals;
- per-crate `coverage.json`, `lcov.info`, text summaries, and real test logs;
- a successful `current` symlink only for completed runs.

No numeric threshold is hard-coded. The purpose is reproducible measurement and trend evidence, not an arbitrary acceptance grade.

## Limitations

- LLVM coverage measures executed code during these private tests. It does not prove every runtime environment, race, deployment path, or real Docker interaction.
- Internal test modules can contribute lines inside `src/`; raw LCOV/JSON remains available for independent review.
- A 46-case HTTP replay or a private fake-Docker scenario is represented only to the extent its Rust process is instrumented by Cargo.
- Real Docker, image, registry, native hardware architecture, and external notification paths are not covered by this tool.
- This report is **not** Gortex EdgeTest evidence, graph coverage, blast-radius risk analysis, or a substitute for a Gortex review. Gortex's final verdict remains separate.
