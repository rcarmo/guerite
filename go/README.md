# Guerite Go port

The Go port covers the in-memory restart policy, recovery identity, and state-file paths. It has no executable, Docker client, state-file writer, or release integration. It does not replace the Python or Rust implementations.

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
- The three paths use Python's global `.json` replacement, including in directory names. Go rejects empty or lexically aliased paths before any future store operation. The store must still check symlink/hard-link identity before writing. There is no Python expected-container journal; the Rust-only journal is outside this baseline.

## Run the checks

Use Go 1.24 or newer. From the repository root:

```sh
make -C go check
```

To compare with the Python oracle, use an interpreter with the dependencies in [`pyproject.toml`](../pyproject.toml) installed:

```sh
make -C go parity PYTHON=/path/to/venv/bin/python
```

The parity target never connects to Docker or reads deployment state. It runs both implementations on the same JSON inputs and checks eligibility, stored failure deadlines, recovery identity, and state-file paths.

## Next slices

1. Port the three Python state-file schemas and safe reads/writes; then match the Python configuration and scheduling rules.
2. Port scan orchestration and the Docker and notification adapters. Match the Python order of reads and effects, including reinspection before deletion. Replay the existing [fault scenarios](../rust/scenarios/README.md).
3. Port the HTTP and CLI surfaces and run the preserved 46 HTTP replays, full source suites and isolated recovery/rollback scenarios. Deployment remains separate.
