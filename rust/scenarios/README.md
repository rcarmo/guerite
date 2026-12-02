# Guerite scenario harness

Standalone, production-code-free harness for comparing a Python or Rust Guerite command against a
strict private Docker Engine model. Engine traffic uses a temporary Unix socket, notifications
use an ephemeral loopback HTTP server, state lives in a temporary directory, and the child receives
a newly constructed environment with an explicit scenario-key allowlist. Scenarios cannot redirect
Docker, enable lifecycle commands, enable proxies, or provide Pushover/webhook/deployment secrets.
The harness does **not** provide OS-level network isolation: an arbitrary child command could make
its own network connection, so callers must still review and trust the command being compared.

## Run a command

Use an absolute executable path because the child starts in an isolated temporary directory.

```sh
# Capture the Python source oracle.
python3 rust/scenarios/harness.py \
  --role oracle \
  --scenario rust/scenarios/scenarios/scheduled_restart.json \
  -- /work/guerite/.venv/bin/python -m guerite

# Run an intended native candidate against the identical private fixture.
python3 rust/scenarios/harness.py \
  --role candidate \
  --scenario rust/scenarios/scenarios/scheduled_restart.json \
  -- /absolute/path/to/native-guerite
```

The JSON result records:

- scenario schema/hash/repository, oracle-or-candidate role, interpreter, and full command;
- skipped coverage (which must otherwise be empty);
- read transcript (negotiation, label lists, inspect, events, image inspection);
- ordered Engine mutations, including pulls, with exact method/query/body records;
- rejected mutation request method/query/body diagnostics, with sensitive keys and env values
  redacted, including the expected counterpart for fixture-safe mismatch review;
- final Engine model;
- persisted `state*.json` files;
- notification path, content type, and decoded JSON body;
- process output, exit code, timeout, and explicit check failures.

An unexpected or incorrectly parameterized mutation is refused with HTTP 500, recorded as an
error, and causes the scenario to fail. Mutation order must exactly match `expected_mutations`, and
each mutation must have the exact corresponding entry in `expected_mutation_requests`. Missing
expected mutations also fail.

## Compare a future Rust result

First retain a Python result outside the repository:

```sh
python3 rust/scenarios/harness.py \
  --role oracle \
  --scenario rust/scenarios/scenarios/recreate_rollback.json \
  --output /tmp/recreate-python.json \
  -- /work/guerite/.venv/bin/python -m guerite

python3 rust/scenarios/harness.py \
  --role candidate \
  --scenario rust/scenarios/scenarios/recreate_rollback.json \
  --reference-output /tmp/recreate-python.json \
  -- /absolute/path/to/guerite-rust
```

Comparison requires one explicitly labeled `oracle` and one `candidate`, both passed, with the same
repository, scenario name, scenario digest, and schema provenance. A narrow protocol normalization
is applied only to: repeated shared Docker `version` negotiation, duplicate read-only inspect/list
observations of the same objects, optional `sha256:` on inspect-image IDs, and absent versus explicit
false `v`/`link` remove query flags. Mutation bodies, mutation order, force flags, model, persisted
state, notification hostname/text, and all unreviewed payload/query differences remain exact. Interpreter and full command are
recorded and validated as present, but may differ so an intended native binary can be compared with
Python. It then treats ordered mutations and exact request details, notifications, errors, final
model, and persisted state as semantic output. Read order is compared as a multiset because the event listener
and main scan run concurrently in the Python process. Failed, older-schema, or unrelated results
cannot be used as references.

## Scenario format

A scenario is JSON containing:

- `containers`: fake inspectable containers and labels;
- `images`: fake image IDs/tags;
- `events`: JSON events returned by the private events endpoint;
- `expected_reads`: required read-operation multiset; an empty list means no reads are permitted.
  Omitting it requires `reads` in `skipped_coverage`;
- `expected_mutations`: exact ordered mutation plan;
- `expected_mutation_requests`: one exact method/query/body record for every expected mutation;
- `inject_failures`: operation to queue of HTTP errors;
- `expected_model`: final public container/image model;
- `expected_state_files`: expected temp-state JSON;
- `expected_notifications`: exact notification requests; string values beginning with `regex:` are
  full-match patterns for genuinely volatile values;
- `skipped_coverage`: explicit list for intentionally omitted read/notification/model/state
  expectations. Mutation and mutation-request expectations are never skippable.
- `environment`: additional Guerite settings from the explicit allowlist. Proxy, credential,
  TLS, Docker transport, webhook, state-file, run-once, and hook-control keys are rejected. The
  actual `GUERITE_LIFECYCLE_HOOKS` setting is forcibly false. JSON cannot override `repo_root`;
  `PYTHONPATH` is pinned to this repository. If the HTTP API is enabled, its bind host is forcibly
  `127.0.0.1`.

Mutation operation names are deliberately narrow, for example `restart:app-0001`,
`rename:api-0001:api-guerite-old-api-0001`, `create:...`, `stop:...`, `start:...`, and
`remove:new-1:force=true`. Pulls are mutations and use operations such as
`pull:example.invalid/app:stable`; reads never include pull attempts.

## Bundled Python oracle scenarios

- `no_workload.json`: run-once empty Engine;
- `scheduled_restart.json`: `* * * * *` restart label and webhook delivery;
- `no_restart.json`: scheduled restart suppressed by the no-restart label;
- `recreate_rollback.json`: injected start failure, new-container removal, old-name restore, and
  old-container restart.

## Verification

```sh
cd rust/scenarios
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest -v test_harness
PYTHONDONTWRITEBYTECODE=1 python3 -m py_compile harness.py test_harness.py
```

Tests cover supported-version enforcement, `all=0` filtering, label-filtered list and inspect,
Docker events, authorized pull failures, image inspection, exact restart/create/stop/remove payload
validation, no unexpected or missing mutations, network config/body preservation, recreate rollback
ordering, environment rejection, failed-reference rejection, notifications, and all bundled
end-to-end Python oracle scenarios.

## Rust Anything app replay handoff

[`guerite_launcher.py`](../fixtures/guerite_launcher.py) preserves the established 46-case HTTP
replay fixture. It normally starts Python Guerite; set `GUERITE_NATIVE_BINARY` or pass
`--native-binary /absolute/path/to/binary` to launch an explicitly selected executable instead.
Both paths receive a private loopback fake Docker endpoint, fixture HTTP token, temporary home and
state, pinned repository, no inherited proxy variables, and no deployment credentials.

Run the preserved two-sided replay gate with:

```sh
rust/verify-native-replay.sh /absolute/path/to/native-guerite
```

The script requires Python oracle and native candidate results to each pass all 46 discovered cases
with zero skips. Temporary receipts are removed afterward. Passing replay is not by itself a
zero-Python-fallback claim; fallback instrumentation must be checked separately.

## Current boundary

The Engine intentionally implements only the API used by the bundled scenarios. Continuous event
reconnection, TLS remote Docker, image update effects, deferred network side effects, health
polling, image removal/pruning, exec-based hooks, Pushover transport, and wider upgrade/state cases
are future extensions. The current create model records expected `NetworkingConfig` payloads but
does not emulate live network endpoints. The notification sink is webhook-only by design;
production endpoints and credentials are never accepted. This is an application-level fixture,
not an OS egress sandbox.
