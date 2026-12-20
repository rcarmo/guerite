# Validation

Run `make check race` from the module root. The suite uses synthetic Docker Engines and notification sinks; it does not need a live Docker socket. Run `make bench` for allocation measurements.

Inputs and expected outputs under `internal/**/testdata` are data-only fixtures. The recorded event, settings, scan, create and state contracts came from the legacy behavior; scheduler and policy fixtures also cover exact time boundaries. The Go tests consume these without any external language runtime.

Detection remembers the last observed IDs and up to 4,096 names. It discards dormant name history when the limit is reached.
