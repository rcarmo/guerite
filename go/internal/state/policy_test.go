package state

import (
	"encoding/json"
	"math"
	"os"
	"os/exec"
	"reflect"
	"sync"
	"testing"
	"time"
)

var origin = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

const policyFixtures = "testdata/policy_cases.json"

type policyCase struct {
	Name  string
	Steps []struct {
		Op, ID, Base       string
		At, Seconds, Limit int64
		Intent             Action
		Update, Recreate   bool
		Want               any
	}
}

func readPolicyCases(t *testing.T) []policyCase {
	t.Helper()
	data, err := os.ReadFile(policyFixtures)
	if err != nil {
		t.Fatal(err)
	}
	var cases []policyCase
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		t.Fatal("no policy fixtures")
	}
	return cases
}

func runPolicyCase(t *testing.T, c policyCase) []any {
	t.Helper()
	var s MonitorState
	result := make([]any, len(c.Steps))
	for i, step := range c.Steps {
		now := time.Unix(origin.Unix()+step.At, 0).UTC()
		switch step.Op {
		case "health":
			result[i] = s.HealthAllowed(step.ID, now)
		case "defer_health":
			s.DeferHealth(step.ID, now)
		case "restart":
			result[i] = s.RestartAllowed(step.ID, step.Base, now)
		case "action":
			result[i] = s.ActionAllowed(step.Base, now, step.Seconds)
		case "mark":
			s.MarkAction(step.Base, now)
		case "clear":
			s.ClearInFlight(step.Base)
		case "failure":
			failure := s.RegisterRestartFailure(step.ID, step.Base, now, RestartPolicy{
				HealthBackoffSeconds: step.Seconds,
				RetryLimit:           step.Limit,
			}, step.Intent)
			if step.ID != "" || step.Base != "" {
				result[i] = []any{float64(failure.Count), float64(failure.BackoffUntil.Unix() - origin.Unix())}
			}
		case "retry":
			if action := s.PendingRetryAction(step.ID, step.Base, now, step.Update, step.Recreate); action != "" {
				result[i] = string(action)
			}
		default:
			t.Fatalf("unknown policy operation %q", step.Op)
		}
	}
	return result
}

func assertPolicySteps(t *testing.T, c policyCase, got, want []any) {
	t.Helper()
	if len(got) != len(want) || len(got) != len(c.Steps) {
		t.Fatalf("expected %d operations, got %d results and %d expected results", len(c.Steps), len(got), len(want))
	}
	for i, step := range c.Steps {
		if !reflect.DeepEqual(got[i], want[i]) {
			t.Errorf("step %d %s: got %#v, want %#v", i, step.Op, got[i], want[i])
		}
	}
}

func TestPolicyCases(t *testing.T) {
	for _, c := range readPolicyCases(t) {
		t.Run(c.Name, func(t *testing.T) {
			want := make([]any, len(c.Steps))
			for i, step := range c.Steps {
				want[i] = step.Want
			}
			assertPolicySteps(t, c, runPolicyCase(t, c), want)
		})
	}
}

func runPythonOracle(t *testing.T, script string, args ...string) []byte {
	t.Helper()
	python := os.Getenv("GUERITE_PYTHON")
	if python == "" {
		t.Skip("run make parity PYTHON=/path/to/python with the Python package dependencies installed")
	}
	cmd := exec.CommandContext(t.Context(), python, append([]string{"-B", script}, args...)...)
	result, err := cmd.Output()
	if err != nil {
		if exit, ok := err.(*exec.ExitError); ok {
			t.Logf("Python stderr: %s", exit.Stderr)
		}
		t.Fatal(err)
	}
	return result
}

func TestPythonPolicyParity(t *testing.T) {
	result := runPythonOracle(t, "testdata/policy_oracle.py", policyFixtures)
	var pythonRows [][]any
	if err := json.Unmarshal(result, &pythonRows); err != nil {
		t.Fatalf("invalid Python result: %v: %s", err, result)
	}
	cases := readPolicyCases(t)
	if len(cases) != len(pythonRows) {
		t.Fatalf("Python returned %d scenarios, want %d", len(pythonRows), len(cases))
	}
	for i, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			assertPolicySteps(t, c, runPolicyCase(t, c), pythonRows[i])
		})
	}
}

func TestBackoffDoesNotWrapIntoAnAllowedRestart(t *testing.T) {
	var s MonitorState
	policy := RestartPolicy{HealthBackoffSeconds: math.MaxInt64, RetryLimit: 2}
	first := s.RegisterRestartFailure("a", "web", origin, policy, Recreate)
	if first.ReachedRetryLimit || first.DelaySeconds != 3600 {
		t.Fatalf("per-attempt cap: %+v", first)
	}
	second := s.RegisterRestartFailure("a", "web", origin, policy, Recreate)
	if !second.ReachedRetryLimit || second.DelaySeconds != math.MaxInt64 || !second.BackoffUntil.Equal(lastDatetime) {
		t.Fatalf("saturated positive delay: %+v", second)
	}
	if s.RestartAllowed("a", "web", origin.Add(time.Hour)) {
		t.Fatal("overflowed positive backoff allowed a restart")
	}
	third := s.RegisterRestartFailure("a", "web", origin, RestartPolicy{math.MinInt64, 2}, "")
	if third.DelaySeconds != math.MinInt64 || !third.BackoffUntil.Equal(firstDatetime) {
		t.Fatalf("saturated negative delay: %+v", third)
	}
}

func TestActionCooldownBeforeExactBoundary(t *testing.T) {
	var s MonitorState
	s.MarkAction("web", origin)
	s.ClearInFlight("web")
	end := origin.Add(time.Second)
	if s.ActionAllowed("web", end.Add(-time.Microsecond), 1) || !s.ActionAllowed("web", end, 1) {
		t.Fatal("cooldown is strict before the deadline and permits its exact boundary")
	}
}

func TestMonitorInstancesDoNotShareRestartPolicy(t *testing.T) {
	var first, second MonitorState
	first.MarkAction("web", origin)
	first.DeferHealth("a", origin.Add(time.Second))
	first.RegisterRestartFailure("a", "web", origin, RestartPolicy{10, 4}, Recreate)
	if !second.ActionAllowed("web", origin, 1) || !second.HealthAllowed("a", origin) || !second.RestartAllowed("a", "web", origin) {
		t.Fatal("another monitor instance inherited state")
	}
}

func TestConcurrentFailuresKeepTheLogicalNameCount(t *testing.T) {
	var s MonitorState
	const failures = 16
	policy := RestartPolicy{HealthBackoffSeconds: 30, RetryLimit: 3}
	var group sync.WaitGroup
	for range failures {
		group.Add(1)
		go func() {
			defer group.Done()
			s.RegisterRestartFailure("a", "web", origin, policy, Recreate)
		}()
	}
	group.Wait()
	// A recreated container keeps the count keyed to the original name.
	failure := s.RegisterRestartFailure("replace-a", "web", origin, policy, Recreate)
	if failure.Count != failures+1 {
		t.Fatalf("concurrent failures: got %d, want %d", failure.Count, failures+1)
	}
}
