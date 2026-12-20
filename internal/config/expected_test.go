package config

import "testing"

func TestExpectedContainersDefaultsAndOverrides(t *testing.T) {
	for _, raw := range []string{"", "  \n"} {
		got, err := ParseExpectedContainers(raw)
		if err != nil {
			t.Fatal(err)
		}
		if got.PollSeconds != 60 || got.GraceSeconds != 120 || got.StartTimeoutSeconds != 30 || got.StartBackoffSeconds != 60 || got.StartAttemptLimit != 3 || len(got.Targets) != 0 {
			t.Fatalf("unexpected defaults: %+v", got)
		}
	}
	got, err := ParseExpectedContainers(`{"poll_seconds":7,"grace_seconds":8,"start_timeout_seconds":9,"start_backoff_seconds":11,"start_attempt_limit":2,"targets":[{"name":"memento","grace_seconds":13,"maintenance":true,"recover":true,"no_restart":false}]}`)
	if err != nil {
		t.Fatal(err)
	}
	if got.PollSeconds != 7 || got.GraceSeconds != 8 || got.Targets[0].GraceSeconds == nil || *got.Targets[0].GraceSeconds != 13 || !got.Targets[0].Recover || !got.Targets[0].Maintenance {
		t.Fatalf("overrides not retained: %+v", got)
	}
}

func TestExpectedContainersRejectsUnsafeConfiguration(t *testing.T) {
	for _, raw := range []string{
		`{"poll_seconds":0}`,
		`{"grace_seconds":31536001}`,
		`{"start_timeout_seconds":0}`,
		`{"start_backoff_seconds":86401}`,
		`{"start_attempt_limit":0}`,
		`{"targets":[{"name":"/a"}]}`,
		`{"targets":[{"name":"a"},{"name":"a"}]}`,
		`{"targets":[{"name":"a","notify":true}]}`,
		`{"targets":[],"unknown":true}`,
		`{} {}`,
		`{} trailing`,
	} {
		if _, err := ParseExpectedContainers(raw); err == nil {
			t.Fatalf("accepted invalid config %s", raw)
		}
	}
}

func TestExpectedContainersRejectsOversize(t *testing.T) {
	if _, err := ParseExpectedContainers(string(make([]byte, maxExpectedConfigBytes+1))); err == nil {
		t.Fatal("accepted oversized config")
	}
}

func TestExpectedContainersLoadsEnvironmentWithoutPythonParityField(t *testing.T) {
	raw := `{"targets":[{"name":"memento","recover":true}]}`
	settings, err := readSynthetic(map[string]string{"GUERITE_EXPECTED_CONTAINERS": raw})
	if err != nil {
		t.Fatal(err)
	}
	if settings.ExpectedContainers != raw {
		t.Fatalf("expected raw config %q, got %q", raw, settings.ExpectedContainers)
	}
}
