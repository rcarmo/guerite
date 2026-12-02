# Cron dependency decision

## Original contract

Guerite uses `croniter` to:

- decide whether a cron expression matches the current timestamp;
- calculate the next scheduled check and prune time;
- support whatever field count/second semantics the current Python dependency accepts;
- reject malformed expressions with the existing fallback behavior.

## Candidate evaluation

Evaluate `croner` first as the likely Rust replacement because it provides parsed cron schedules and timezone-aware next-occurrence queries. The decision must be based on focused black-box cases, not crate README assumptions.

Required parity cases:

- the five-field examples used by Guerite;
- six-field expressions and second-level schedules;
- quoted/bracketed values after Guerite's existing cleanup;
- invalid field counts, ranges, and invalid month/day names;
- DST gaps and overlaps in named IANA time zones;
- exact-boundary matching (`is now due?`);
- the next occurrence after a previous scheduled tick;
- duplicate/prune tick suppression.

If croner's accepted grammar differs, either adapt supported inputs explicitly or select `cron`/another parser after recording those differences. Known accepted differences must be rejected or normalized at the configuration boundary rather than silently changing when containers run.

## Current decision

Dependency remains **candidate, not pinned**. Rust Anything's whole-app plan correctly flags it as unknown. No production cron behavior has been migrated yet.
