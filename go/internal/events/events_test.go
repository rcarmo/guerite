package events

import (
	"bufio"
	"encoding/json"
	"os"
	"os/exec"
	"reflect"
	"testing"
	"time"

	"github.com/rcarmo/guerite/go/internal/config"
	"github.com/rcarmo/guerite/go/internal/state"
)

func defaults(t *testing.T) config.Settings {
	t.Helper()
	s, err := config.Load(func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestWakeDecisionHonoursLabelPresenceNameAndCooldown(t *testing.T) {
	s := defaults(t)
	event := Event{Type: "container", Action: "start", ID: "example:sha256:0123456789abcdef"}
	event.Actor.Attributes = map[string]string{"guerite.update": "false", "name": "compose/web-guerite-old-a-guerite-new-b", "container": "other"}
	var monitor state.MonitorState
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	display, base, wake := WakeDecision(event, s, &monitor, now)
	if display != "compose/web-guerite-old-a-guerite-new-b" || base != "web" || !wake {
		t.Fatalf("wrong labelled event decision: %q, %q, %t", display, base, wake)
	}
	monitor.MarkAction("web", now)
	if _, _, wake := WakeDecision(event, s, &monitor, now.Add(time.Hour)); wake {
		t.Fatal("an in-flight controller action must suppress wakeups")
	}
	monitor.ClearInFlight("web")
	if _, _, wake := WakeDecision(event, s, &monitor, now.Add(59*time.Second)); wake {
		t.Fatal("an event within the cooldown must not wake the monitor")
	}
	if _, _, wake := WakeDecision(event, s, &monitor, now.Add(time.Minute)); !wake {
		t.Fatal("an event at the cooldown boundary must wake the monitor")
	}
	delete(event.Actor.Attributes, "name")
	delete(event.Actor.Attributes, "container")
	if display, base, wake := WakeDecision(event, s, &monitor, now); display != "0123456789ab" || base != display || !wake {
		t.Fatalf("wrong ID fallback: %q, %q, %t", display, base, wake)
	}
	event.Action = "exec"
	if _, _, wake := WakeDecision(event, s, &monitor, now); wake {
		t.Fatal("exec must not wake the monitor")
	}
}

func TestReconnectBackoffOnlyResetsOnEvent(t *testing.T) {
	var backoff ReconnectBackoff
	for _, want := range []time.Duration{5, 10, 20, 40, 60, 60} {
		if got := backoff.Disconnected(); got != want*time.Second {
			t.Fatalf("delay = %s, want %ds", got, want)
		}
	}
	backoff.Received()
	if got := backoff.Disconnected(); got != 5*time.Second {
		t.Fatalf("event did not reset the delay: %s", got)
	}
}

func TestPythonEventParity(t *testing.T) {
	python := os.Getenv("GUERITE_PYTHON")
	if python == "" {
		t.Skip("run make parity with the Python package installed")
	}
	const fixture = "../../../rust/is-monitored-event-rs/test-inputs.jsonl"
	cmd := exec.CommandContext(t.Context(), python, "-B", "testdata/event_oracle.py", fixture)
	out, err := cmd.Output()
	if err != nil {
		if exit, ok := err.(*exec.ExitError); ok {
			t.Log(string(exit.Stderr))
		}
		t.Fatal(err)
	}
	var want []bool
	if err := json.Unmarshal(out, &want); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(fixture)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var got []bool
	scan := bufio.NewScanner(file)
	for scan.Scan() {
		var input struct{ Args []json.RawMessage }
		if err := json.Unmarshal(scan.Bytes(), &input); err != nil || len(input.Args) != 2 {
			t.Fatalf("invalid recorded input: %v", err)
		}
		var event Event
		var settings struct {
			Attrs struct {
				UpdateLabel   string `json:"update_label"`
				RestartLabel  string `json:"restart_label"`
				RecreateLabel string `json:"recreate_label"`
				HealthLabel   string `json:"health_label"`
			}
		}
		if err := json.Unmarshal(input.Args[0], &event); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(input.Args[1], &settings); err != nil {
			t.Fatal(err)
		}
		got = append(got, Monitored(event, config.Settings{
			UpdateLabel: settings.Attrs.UpdateLabel, RestartLabel: settings.Attrs.RestartLabel,
			RecreateLabel: settings.Attrs.RecreateLabel, HealthLabel: settings.Attrs.HealthLabel,
		}))
	}
	if err := scan.Err(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) || len(got) == 0 {
		t.Fatalf("event outcomes %v differ from Python %v", got, want)
	}
	t.Logf("matched %d recorded inputs", len(got))
}
