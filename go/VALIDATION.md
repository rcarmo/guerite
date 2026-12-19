# Go test contracts

The Go suite compares outputs and side effects with unchanged Python, and checks destructive operations with controls from the Rust suite. Go statement coverage measures execution. It does not show whether an assertion would fail, cover every branch, or replace Gortex evidence.

| Contract | Reference | Go assertions |
|---|---|---|
| Settings, scheduling, retry intent and persistence | Python `test_config`, `test_restart_and_notifications`, `test_monitor_scheduling_and_state`; Rust `schedule`, `state`, event fixtures | Whole settings structs, exact time and DST cases, timed eligibility, backoff caps and retry limits, file interchange and path identity. The scheduler fuzz target uses an independent minute-by-minute calendar for first-match checks in UTC. |
| Expected containers | `GUERITE_EXPECTED_CONTAINERS` JSON and `guerite.expected.{notify,restart}` labels; Rust `expected` controls and [issue #9](https://github.com/rcarmo/guerite/issues/9) | Exact name observation, grace, stopped/missing/unhealthy states, maintenance, API-error hold, label enrolment, persisted deduplication and recovery notices. Recovery only starts an existing stopped container after identity proof, with durable bounded attempts, timeout, backoff and post-start inspection. Alert-only and unsafe modes prove zero mutations. |
| Discovery and action dispatch | Python `test_critical_fixes`, `test_monitor_edge_cases`, `test_monitor_run_once`; Rust [`scan` orchestration](../rust/scan/tests/orchestration.rs) | Fixed-clock scans through the Go service and original Python monitor: selected order, ordered Docker mutations, final container name/image/running state, notifications, counters, known names/IDs, health deadlines and journal status. Native checks also require an independent expected selection, mutation sequence and counters. Covers scope, labels, modes, dependencies, rolling updates, precedence, no-op/failed pulls and cooldown. |
| Docker create request | Python `_build_create_kwargs` via the [SDK oracle](../rust/create-config/tests/python_oracle.py); Rust [`create-config` tests](../rust/create-config/tests/oracle.rs) | Compare JSON fields for defaults, false/zero/empty values, commands, environment, health checks, ports, networks, links and runtime. Preserve original volume names, access mode and `nocopy`. Reject ambiguous or missing sources before writing the journal or making a lifecycle change. |
| Lifecycle and failure recovery | Python upgrade/recreate tests and the preserved [Docker scenarios](../rust/scenarios/scenarios); Rust [`effects` tests](../rust/effects/tests/service.rs) | Verify journal persistence before rename, pre-start ID/name/image/stopped evidence, running, health and network checks before promotion, late canonical ID before old removal, and rollback after stop/start/health/network failure. Preserve unresolved journals and protect out-of-scope recovery peers. |
| Pruning, hooks, and network failure | Python `test_monitor_additional`, `test_monitor_edge_cases`, `test_timeout_handling`; Rust `effects`, `docker-lifecycle` | No prune or container deletion with unresolved journal or changed live identity. Check reclaim result, network drift rejected before promotion or old removal, detached hook polling and exit status, and dry-run suppression. |
| Engine, notifications, HTTP and CLI | Python `test_event_listener`, `test_notifier_restart`, `test_cli`; Rust `docker`, `notify`, `runtime`, `http-api`, `assembly` | Loopback request/response decoding, registry credential scope, stream cancellation, serial scan wake and shutdown, detection batches and persisted names, HTTP method/auth/body/metrics and 46 executable HTTP replays. The Docker scenarios verify run-once and webhook payloads by launching both executables. |

## Run

```sh
make -C go check
make -C go parity PYTHON=/path/to/oracle/.venv/bin/python
make -C go coverage PYTHON=/path/to/oracle/.venv/bin/python COVERPROFILE=/tmp/guerite-go.out
make -C go mutations RECEIPTS=/tmp/guerite-go-mutations
make -C go scenarios PYTHON=/path/to/oracle/.venv/bin/python RECEIPTS=/tmp/guerite-go-scenarios
```

Run the [pinned HTTP replay](README.md#run-the-checks) from a clean commit. The scratch mutation runner checks that each unmodified target first passes, then requires its named assertion to fail under the changed condition. It rejects build failures and unrelated test failures as evidence.

## Network qualification

The isolated Linux/amd64 Engine check repeats a two-network recreate with static IPv4 and IPv6 addresses, network IDs, MACs, aliases and gateway priorities. It compares default routes and pings an alias from a separate container. A second run detaches the new container from one bridge after Docker starts it; the monitor must remove the replacement and restore the original on both networks. A direct Engine recovery test requires an in-scope rollback to succeed while an out-of-scope orphan keeps its name and start time.

## Limits and differences

- Exact scan comparisons isolate clocks and external I/O. The journal's start time is required but its wall-clock value is not compared with the simulated schedule tick. For the Rust rollback fixture, the Go-only adapter resolves the fake Engine's legacy `Image` tag to its known immutable ID, and adds the expected proof reads. It changes no mutation, notification or state assertion.
- The create-body comparison normalizes SDK null omissions and repeated port protocol suffixes. Go preserves Engine `Shell` when the older SDK rejects that keyword. Volume repair, late identity checks and unresolved-journal protection are Rust-derived safeguards; Python does not require the same evidence.
- These tests cover the contracts in the table, not a one-to-one mapping for all reference tests. Remaining gaps include all combinations of timeout and daemon response error, older SDK/API-specific payload forms, and other Engine versions, network drivers, storage and registry combinations. The Go scheduler fuzz model covers UTC minute jobs; separate cases exercise DST, seconds and other croniter forms.
- Deployment and release gates are unchanged. A higher Go statement percentage does not establish parity or branch completeness, nor is it comparable directly to LLVM line or branch coverage.
