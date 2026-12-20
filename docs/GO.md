# Expected containers

## Expected containers

`GUERITE_EXPECTED_CONTAINERS` accepts up to 65,536 bytes of strict JSON. An absent or blank value enables label discovery with defaults: poll 60 seconds, grace 120 seconds, start timeout 30 seconds, retry backoff 60 seconds and three attempts. Containers can opt in with `guerite.expected.notify=true` or `guerite.expected.restart=true`. Explicit targets use this shape:

```json
{"poll_seconds":60,"grace_seconds":120,"start_timeout_seconds":30,"start_backoff_seconds":60,"start_attempt_limit":3,"targets":[{"name":"memento","grace_seconds":300,"maintenance":false,"recover":true,"no_restart":false}]}
```

Names are exact Docker names. `recover` starts an existing stopped container after grace; it never recreates, pulls, renames or changes Docker policy. Target and container `no_restart`, `monitor_only`, `dry_run` and global `no_restart` modes block the start. Missing and unhealthy targets remain alert-only. Notification delivery requires `restart` or `all` in `GUERITE_NOTIFICATIONS`. An explicit target defaults to notifications enabled; label `guerite.expected.notify=false` suppresses them. Label `guerite.expected.restart=true` can opt an otherwise discovered container into start recovery.

Expected-container state is kept in a separate `<state>_expected.json` sidecar. Use one controller per state directory.
