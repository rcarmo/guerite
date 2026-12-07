# Guerite Go port

The Go port covers environment settings, restart policy, recovery identity, state persistence, and Docker-event wakeup policy. It has no executable, Docker transport, or release integration. It does not replace the Python or Rust implementations.

## Behaviour and structure

The Python oracle is [`guerite/monitor.py`](../guerite/monitor.py) at `93d1ea7`. The Python source and tests in this checkout are unchanged from that commit. [`internal/state`](internal/state) groups the policy that Python keeps in the monitor's health, restart and in-flight maps. As in the Rust state package, one monitor owns its state and callers supply the clock. The policy returns decisions and failure evidence; the eventual monitor will handle logging, notification and Docker effects at the Python call sites.

| Go policy | Python source | Verification |
|---|---|---|
| `HealthAllowed`, `DeferHealth` | `_health_allowed`, `_HEALTH_BACKOFF` | Only the matching ID is deferred; the exact deadline allows execution. |
| `ActionAllowed`, `MarkAction`, `ClearInFlight` | `_action_allowed`, `_mark_action`, `_clear_in_flight` | In-flight work takes precedence; clearing it leaves cooldown in place. |
| `RestartAllowed`, `RegisterRestartFailure` | `_restart_allowed`, `_register_restart_failure` | ID and name deadlines both apply. Apply the 3,600-second cap before the retry-limit floor. |
| `PendingRetryAction` | `_pending_retry_action` | Prefer the ID's intent; require label presence; label removal clears both intents but keeps counts and deadlines. |

The shared policy timelines call the real Python helpers with synthetic state and a fixed clock. They carry over the boundary cases in [`rust/state/src/policy.rs`](../rust/state/src/policy.rs) at `47d8bea`. Go also tests the Rust overflow safeguard: a delay too large for Python's datetime range is bounded rather than wrapped. Python raises on an unrepresentable delay; this is a deliberate fail-closed difference for positive overflow. Define how invalid configuration is reported before wiring the settings loader and runtime.

## Recovery identity and state-file paths

- Recovery names retain Python's extended/legacy format order, greedy base name, nested suffix stripping and decimal values. Go applies the default 4,300-digit Python conversion limit and does not truncate valid integers to machine words.
- An unsuccessful stalled-recovery inspect keeps the journal's fallback name verbatim. A successful inspect with an empty name strips recovery suffixes from that fallback. Manual reconciliation requires image evidence and does not clear an ambiguous failed upgrade. The Python oracle invokes both real recovery functions with fake inspect and mutation boundaries.
- The three paths use Python's global `.json` replacement, including in directory names. The store refuses lexical aliases, resolved-parent aliases, hard-link aliases, and symlink leaves before touching state. Use one controller with exclusive ownership of the state directory.
- The store reads Python health deadlines, known-container sets, and upgrade journals. It returns valid data alongside diagnostics for rejected entries, following the Rust checks for malformed types or timezone-naive timestamps. It does not implement the Rust-only expected-container journal.
- Health and upgrade journal updates can be written separately before later effects. Each Linux write uses a private temporary file, file sync, same-directory rename, and directory sync. The files are replaced individually, not as one transaction. Go and Python can both read the files written by the other. The ordinary flush keeps an absent empty health file absent.

## Environment settings

[`internal/config`](internal/config) loads the 51 fields of Python's [`Settings`](../guerite/config.py). A reader function keeps the environment injectable and preserves the distinction between absent, explicitly empty, and whitespace-trimmed settings. The fixtures compare the whole struct against Python with synthetic values. Integer settings outside Go's signed 64-bit range return a startup error without exposing the value; a caller must stop on error. Do not log the settings struct, which can contain HTTP and notification credentials.

## Docker-event policy

[`internal/events`](internal/events) implements the Python listener's supported events, label-presence checks, recovery-name resolution, and cooldown gate. Its reconnect delay starts at five seconds, doubles to sixty, and resets on receipt of a decoded event, including an uninteresting one. The parity test replays the thirteen recorded inputs from the Rust `is_monitored_event` work against the original Python helper. The stream and monitor loop are not wired yet.

## Run the checks

Use Go 1.24 or newer. From the repository root:

```sh
make -C go check
```

To compare with the Python oracle, use an interpreter with the dependencies in [`pyproject.toml`](../pyproject.toml) installed:

```sh
make -C go parity PYTHON=/path/to/venv/bin/python
```

The parity target never connects to Docker or reads deployment state. It compares both implementations on synthetic inputs for settings, eligibility, failure deadlines, recovery identity, paths, persisted file round trips, and event filtering.

## Next slices

1. Match Python cron scheduling, including timezone and invalid-schedule handling, and wire the event wakeup policy to the stream and scan loop.
2. Port scan orchestration and the Docker and notification adapters. Match the Python order of reads and effects, including reinspection before deletion. Replay the existing [fault scenarios](../rust/scenarios/README.md).
3. Port the HTTP and CLI surfaces and run the preserved 46 HTTP replays, full source suites and isolated recovery/rollback scenarios. Deployment remains separate.
