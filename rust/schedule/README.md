# `guerite-schedule`

Standalone, Docker-independent Rust scheduling/clock slice for Guerite. It ports the observable behavior of Python's `_cron_matches`, `_prune_due`, `next_prune_time`, `next_wakeup`, `schedule_summary`, cron cleanup, and timezone conversion policy over explicit inputs.

## Neutral interfaces

- `Clock { unix_seconds, timezone }` is the explicit clock. No function reads the system clock.
- `Clock::in_timezone()` is strict; `Clock::in_timezone_or_utc()` matches Python `now_tz` fallback and reports that fallback.
- `ScheduleEntry { name, label, expression }` is the runtime adapter input. Docker container objects are intentionally not accepted.
- `ScheduleSettings` supplies only the 300-second default wakeup and summary limit used by the migrated functions.
- `PruneState` is caller-owned mutable state equivalent to `_LAST_PRUNE` and `_PRUNE_CRON_INVALID`.
- `cron_matches`, `next_time`, `next_wakeup`, and `schedule_summary` are pure at their public boundary.
- `prune_due` and `next_prune_time` mutate only the supplied `PruneState`.
- Outputs use `ZonedClock` with `requested_timezone`, actual `timezone`, fallback marker, Unix seconds, and RFC 3339 text, avoiding hidden local-clock behavior.

A runtime adapter will flatten each monitored container's selected label into `ScheduleEntry` values, pass a clock produced by the service's configured timezone, and persist/retain `PruneState` in the monitor owner. Nothing in this crate opens Docker, files, network sockets, or sends notifications.

## Verified behavior

The deterministic Python parity harness invokes the real `guerite.monitor` functions from the repository virtual environment and compares Rust output against exported cases in `parity/cases.json`.

Covered behavior includes:

- Python croniter 5-field schedules, its 6-field order (`minute hour day month weekday second`), and trailing 7-field years;
- 5-field/alias matching across the complete selected minute, including prune deduplication;
- aliases supported by croniter: `@yearly`, `@annually`, `@monthly`, `@weekly`, `@daily`, `@hourly`, and `@midnight`;
- named weekdays/months, ranges, lists, `L`, `W`, `#` calendar fields, Sunday alias 7, wrapping weekday ranges, start/step fields such as `1/2`, and croniter's `L5` last-weekday form;
- 5-field second-0 and 6-field per-second matching/next times;
- spring-forward shift-to-first-valid behavior and earliest-instant selection across both repeated fall-back occurrences, including references after one candidate in the first fold;
- stable first-entry ordering for equal wakeups and Python event-time ordering for summaries;
- relative `today`/`tomorrow`/date formatting and `guerite.` label shortening;
- invalid schedule filtering, 300-second wakeup fallback, prune-expression wrappers, lone-quote cleanup, invalid-state latching, and deduplication precision;
- timezone conversion plus invalid-name UTC fallback through the explicit fallback API.

Run from the crate directory with a private Cargo target if desired:

```bash
CARGO_TARGET_DIR=/tmp/guerite-schedule-target cargo fmt --check
CARGO_TARGET_DIR=/tmp/guerite-schedule-target cargo clippy --all-targets --all-features --locked -- -D warnings
CARGO_TARGET_DIR=/tmp/guerite-schedule-target cargo test --locked
CARGO_TARGET_DIR=/tmp/guerite-schedule-target cargo oil test --locked
"$REPOSITORY/.venv/bin/python" tools/check_parity.py
```

The parity checker reads and verifies the tracked fixture by default; it never rewrites `parity/cases.json`. After reviewing source-case additions, use `tools/check_parity.py --update` once to refresh the Python oracle, then rerun without `--update` to verify both sides from the tracked fixture. It needs the repository virtual environment (`../../.venv/bin/python` from this directory), not system Python.

## Residual gaps and cut-over boundaries

- Croniter allows `@reboot` syntax in some contexts but rejects it for the iterator path Guerite uses. `@minutely` is likewise rejected by that path. This crate matches that rejection.
- Parser error text is not preserved byte-for-byte. Python callers receive a warning and `false`/skip/none behavior; the neutral crate exposes a typed `InvalidCron` rather than daemon log text.
- Scheduling requires a valid IANA timezone. Runtime integration must call `in_timezone_or_utc` when reproducing `now_tz`; using strict `next_wakeup`/`schedule_summary` with an invalid name is intentionally an error/empty result.
- `chrono-tz` uses its embedded timezone database. Production verification must pin and refresh the timezone database together with cron test fixtures.
- Leap seconds, sub-second expression semantics, and Python datetime years outside chrono/croner's supported range are outside this slice.
- The crate is not wired into `guerite`, `rust/app/`, or the sibling-owned native settings crate. Passing these tests is not cut-over or release approval.
