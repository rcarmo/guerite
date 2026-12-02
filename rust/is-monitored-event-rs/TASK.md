# Port `is_monitored_event` to Rust

`is_monitored_event` (`guerite/__main__.py:89`) was selected by a finite Python test/profile workload. Port it, and only it, in this crate's `src/port.rs`. The bindings, recorded cases, and `rust-anything.json` are generated: leave them as they are.

## Rules

- Match the original exactly on every recorded case in `cases.jsonl`: values, errors and messages, edge cases (empty input, Unicode, large numbers). Read the original first; port its behavior, not a cleaner idea of it.
- No `unwrap`, `expect`, or `panic!` outside tests; no `unsafe` without a `// SAFETY:` comment.
- Keep helpers private; only the unit's functions are `pub`.
- Do not edit `known-diffs.jsonl`, `Cargo.toml`, `build.rs`, `src/lib.rs`, or the recording.
- Never hard-code recorded outputs or weaken tests.

## Loop

```sh
rust-anything build .
rust-anything diff .
rust-anything gate .
```

The port is done only when diff matches every case and gate passes. Do not switch the port on; production cut-over requires a separate review.
