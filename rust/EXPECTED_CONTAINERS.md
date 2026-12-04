# Expected-container monitoring and optional recovery

Issue #9 discovers existing `guerite.expected.*` labels by default. If
`GUERITE_EXPECTED_CONTAINERS` is absent or blank, Guerite uses the exact `{}` defaults and performs
one bounded expected-only list on startup (including run-once), then polls at the configured
60-second cadence in continuous mode. The JSON value remains optional for policy overrides and
exact-name targets that may be missing from Docker's inventory. An absent or blank value does not
create an empty sidecar, notify, or mutate an unlabeled installation.

```bash
export GUERITE_EXPECTED_CONTAINERS='{
  "poll_seconds": 60,
  "grace_seconds": 120,
  "start_timeout_seconds": 30,
  "start_backoff_seconds": 60,
  "start_attempt_limit": 3,
  "targets": [
    {
      "name": "memento",
      "grace_seconds": 120,
      "maintenance": false,
      "recover": false,
      "no_restart": false
    }
  ]
}'
```

`name` is the exact Docker container name, without a leading `/`. It is not a compose prefix,
service label, wildcard, or substring. Missing targets remain detectable because names come from
configuration, not the running-container label list.

Existing containers can also opt in independently with exact boolean labels:

```yaml
labels:
  guerite.expected.notify: "true"
  guerite.expected.restart: "false"
```

A present `guerite.expected.notify` controls alert/recovery notification, and a present
`guerite.expected.restart` controls start-only recovery. Missing action labels mean that action is
off for a label-enrolled target. The values use Guerite's standard boolean spellings. No explicit JSON value is required for label discovery; an absent or blank value uses `{}`.
Live labels, including explicit `false`, override JSON policy for the corresponding action. JSON
exact-name policies remain the fallback for explicitly configured targets. A missing live restart
label on a persisted label-only target does **not** retain Start authority; only a fresh explicit
`guerite.expected.restart=true` can authorize that target again. Explicit JSON `recover=true` remains
the fallback when its target has no live restart label.

Label-derived enrollment and the last independently observed flag values are persisted so a target
that disappears remains monitored across Guerite restarts. Persisted labels are not Start
authority: every Start still requires a fresh exact inspect whose current labels permit restart.
`guerite.expected.restart=true` without `guerite.expected.notify=true` is recovery-only and emits no
expected-container notices, although ordinary monitor behavior is unchanged.

## Defaults and policy

Top-level defaults are 60-second expected-only polling, 120 seconds of grace, a 30-second start
timeout, 60 seconds of start backoff, and three start attempts. A target inherits the grace value but
can override it. Every target defaults to `maintenance=false`, `recover=false`, and
`no_restart=false`.

Expected notifications use the existing `restart` notification event (or `all`): no new notification
category or sink credential is introduced. A per-label notify opt-out suppresses new queued notices;
it does not retract a durable notice already admitted before the opt-out. Alert-only mode never mutates a target and does not enable update, restart, or recreate policy. Once
the grace period expires, the existing webhook and Pushover transports receive one durable outage
claim for a confirmed missing, stopped, or unhealthy target. A subsequent observed running and
healthy state produces one recovery notice. A container with no real Docker health check is healthy
when it is running; `Test: ["NONE"]` is not treated as a health check.

Docker list/inspect errors, ambiguous duplicate names, malformed inspect data, and canonical-name
mismatches hold the target as uncertain. A present action label with an invalid boolean value also
holds the target; JSON fallback applies only to missing labels. These cases do not authorise a start
or count as a confirmed outage. Maintenance suppresses alerts and recovery without changing
ordinary monitor policy for other containers.

`recover=true` is a separate start-only opt-in. It can act only when the exact existing container is
positively inspected as stopped with status `created` or `exited`, is not paused or restarting, has
a stable ID/canonical name, and has no effective monitor/no-restart policy. Global `GUERITE_DRY_RUN`,
`GUERITE_NO_RESTART`, `GUERITE_MONITOR_ONLY`, and the configured per-container `no_restart` or
`monitor_only` labels are honored.

A start attempt is journaled before the exact-ID `Start` request. The runtime re-inspects the same
ID after the bounded request or timeout and only accepts running/healthy observed state as recovery.
The start response itself is not proof. The backoff and attempt budget survive process restarts. A
fresh container with a different ID is never started on stale evidence. Attempts are not resent
before their durable backoff expires; a persisted in-flight attempt is re-inspected first.

The feature never pulls an image, creates a container, recreates, restarts a running container,
changes networks, or overrides Docker restart policy. An exhausted budget remains stopped and emits
one durable exhaustion notice.

## State and crash window

Expected-container state uses a separate atomic, mode-0600 sidecar derived from the configured
state filename: `state.json` becomes `state_expected.json` in the same directory. Parent-directory
text is never rewritten. A missing sidecar starts empty. A symlink, non-file, hard-link alias,
malformed JSON, unknown field, unsupported version, or a sidecar over 16 MiB disables
expected-container monitoring for that process without modifying the sidecar. A sidecar error
during reconciliation, including a write that would exceed 16 MiB, also disables expected
monitoring. Ordinary scans continue. Inspect and repair the sidecar before restarting; failed
evidence does not authorise Start or notification retries. The separate upgrade journal still
blocks startup when its evidence cannot be read safely.

Alert/recovery/failure notices are durably queued before the notifier is called. If enqueue succeeds,
a crash before sink acceptance leaves the FIFO notice available for retry. A configured sink
HTTP/protocol failure leaves that notice queued and is logged without stopping the expected monitor.
A sink must send a complete final 2xx response head to acknowledge delivery. An interim response
or a truncated head does not acknowledge the notice. Shutdown stops new sends and leaves unsent
notices queued. Accepted or disabled sinks are acknowledged durably and independently. A failed
sink is retried without redelivering an already acknowledged peer. The item is removed after the final sink
acknowledgement. A crash after remote acceptance and before its atomic acknowledgement save can
still duplicate that sink.
The implementation cannot promise exactly-once remote notification, but ordinary process restarts
and duplicate reconciliations do not create multiple local claims for one outage.

`--check` parses and validates this JSON and its sidecar derivation but opens no sidecar and performs no Docker I/O.
Run-once performs one ordinary cycle and one expected reconciliation. Continuous operation uses a
separate expected-only monotonic poll deadline; it does not invoke `Scan::run_once`, advance normal
scan metrics/schedules, or bring update/restart/prune work forward.
