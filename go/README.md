# Guerite Go port

The Go port runs Guerite as a native executable. It reads the same environment variables and Python state files, listens for Docker events, runs scheduled work and exposes the optional HTTP API. The deployment still uses Python.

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
- The store reads Python health deadlines, known-container sets and upgrade journals. It returns valid data alongside diagnostics for rejected entries, following the Rust checks for malformed types or timezone-naive timestamps. Expected-container state uses a separate `<state>_expected.json` sidecar with Rust-compatible schema version 1, so enabling it does not alter Python's three state files.
- Health and upgrade journal updates can be written separately before later effects. Each Linux write uses a private temporary file, file sync, same-directory rename, and directory sync. The files are replaced individually, not as one transaction. Go and Python can both read the files written by the other. The ordinary flush keeps an absent empty health file absent.

## Environment settings

[`internal/config`](internal/config) loads the 51 fields of Python's [`Settings`](../guerite/config.py), plus the Go-only `GUERITE_EXPECTED_CONTAINERS` setting. The Python subset remains byte-for-byte comparable through the synthetic parity fixtures. The Go-only value does not enter those fixtures or the Python state files.

`GUERITE_EXPECTED_CONTAINERS` accepts up to 65,536 bytes of strict JSON. An absent or blank value enables label discovery with defaults: poll 60 seconds, grace 120 seconds, start timeout 30 seconds, retry backoff 60 seconds and three attempts. Containers can opt in with `guerite.expected.notify=true` or `guerite.expected.restart=true`. Explicit targets use this shape:

```json
{"poll_seconds":60,"grace_seconds":120,"start_timeout_seconds":30,"start_backoff_seconds":60,"start_attempt_limit":3,"targets":[{"name":"memento","grace_seconds":300,"maintenance":false,"recover":true,"no_restart":false}]}
```

Names are exact Docker names. `recover` starts an existing stopped container after grace; it never recreates, pulls, renames or changes Docker policy. Target and container `no_restart`, `monitor_only`, `dry_run` and global `no_restart` modes block the start. Missing and unhealthy targets remain alert-only. Notification delivery requires `restart` or `all` in `GUERITE_NOTIFICATIONS`. An explicit target defaults to notifications enabled; label `guerite.expected.notify=false` suppresses them. Label `guerite.expected.restart=true` can opt an otherwise discovered container into start recovery.

## Docker-event policy

[`internal/events`](internal/events) implements the Python listener's supported events, label-presence checks, recovery-name resolution, and cooldown gate. Its reconnect delay starts at five seconds, doubles to sixty, and resets on receipt of a decoded event, including an uninteresting one. The parity test replays the thirteen recorded inputs from the Rust `is_monitored_event` work against the original Python helper.

## Service

- [`cmd/guerite`](cmd/guerite) loads settings and handles `SIGINT` and `SIGTERM`. Build with `cd go && go build -o /tmp/guerite ./cmd/guerite`. Use one controller per state directory. `GUERITE_RUN_ONCE=true` executes one scan and exits; it does not prevent mutations.
- [`internal/schedule`](internal/schedule) evaluates croniter field order, aliases, optional seconds/year, day selectors, and IANA timezones. It chooses the first job on ties, handles spring-forward gaps and repeated fall-back times, and falls back to a five-minute wait without eligible schedules. As in Python, prune runs only when a scan lands on its cron slot.
- [`internal/docker`](internal/docker) negotiates the Engine API over Unix sockets, TCP or HTTP(S). Registry pulls can use the local Docker config and credential helpers. SSH, Windows named pipes and legacy `.dockercfg` are outside this Linux port.
- [`internal/service`](internal/service) selects opted-in workloads, orders dependencies, and runs updates, recreates, restarts, health actions, recovery and pruning from one scan loop. It sends Pushover and webhook notices and serves `POST /v1/update` and `GET`/`HEAD /v1/metrics` when enabled. An accepted POST wakes a scan; it does not bypass cron, labels or cooldowns. The expected-container tick runs at startup and at its own poll interval, independently of schedule wakeups. It persists outage, delivery and bounded start-attempt state before effects, retries undelivered notices and sends one outage and recovery notice per persisted outage.

### Fail-closed differences

- An upgrade needs a durable journal before renaming the original. A stopped replacement does not take the production name until it has passed the configured health check; the monitor re-inspects the promoted name, running state and available target image ID before deleting the original. If stopping the original fails, replacement rolls back.
- Before replacing a container, Go proves the temporary container ID, name, image and stopped state. It preserves inspected volume sources and holds pruning while a journal still tracks an unresolved upgrade.
- Container create carries network aliases, static IPs, MAC addresses and gateway priority. Docker joins the networks on start. Go checks the replacement's endpoint identity before promotion and after rename; a mismatch rolls back. Engines older than API 1.44 cannot recreate a multi-network container through this path, and preserving nonzero gateway priority needs API 1.48. Go refuses either unsupported plan before changing the original.
- Recovery and stale-container removal respect scope and name filters, using the original workload name for temporary containers. The optional Docker image prune remains daemon-wide.
- Rollback, stalled recovery and stale-container pruning require live identity checks. An ambiguous temporary name, changed image or missing canonical identity can preserve an old container that Python would have removed. Ordinary scheduled actions skip recovery names. `GUERITE_DRY_RUN` suppresses hooks, recovery and pruning as well as workload restarts; it can still pull an image unless no-pull is set. Lifecycle hooks poll a detached exec for its exit code under the configured deadline; a timeout stops polling and does not kill the remote process.
- Go uses absolute instants to time waits across offset changes. For independent services in a Compose group it uses a stable name order. Python's order for independent names can vary with its hash seed.
- Synthetic tests check request order and state. Live Linux/amd64 tests cover dual-stack bridge recreate, network-drift rollback, scoped recovery and an authenticated loopback registry upgrade. Other network drivers and registry configurations have not been qualified for release.

## Run the checks

Use Go 1.24 or newer. From the repository root:
nSee [test contracts and remaining gaps](VALIDATION.md) for the Python/Rust crosswalk, execution coverage and mutation commands.

```sh
make -C go check
(cd go && go test -race ./...)
make -C go parity PYTHON=/path/to/venv/bin/python
make -C go scenarios PYTHON=/path/to/venv/bin/python RECEIPTS=/tmp/guerite-scenarios
```

The Python interpreter needs the dependencies in [`pyproject.toml`](../pyproject.toml). The scheduler compares 59 recorded Rust fixtures with both Go and Python. The four [Docker scenarios](../rust/scenarios/README.md) check both executables against isolated fake Engines and notification sinks. Go’s rollback scenario expects two additional inspected IDs; requests, outcomes and persisted state retain the same assertions.

Run the 46 preserved HTTP cases from a clean committed checkout with `rust-anything` installed:

```sh
GUERITE_REPLAY_RECEIPTS=/tmp/guerite-http-results \
  make -C go replay PYTHON=/path/to/venv/bin/python
```

The HTTP check uses the original fixture manifest and launcher. It records both replays, witnesses the Go executable launching, and requires the negative control to fail. All Engine and notification endpoints in these checks are synthetic.
