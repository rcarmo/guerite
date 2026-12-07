package schedule

import (
	"encoding/json"
	"os"
	"os/exec"
	"reflect"
	"testing"
	"time"
)

type fixtureClock struct {
	UnixSeconds int64  `json:"unix_seconds"`
	Timezone    string `json:"timezone"`
}

func (c fixtureClock) at() (time.Time, error) {
	loc, err := Location(c.Timezone)
	return time.Unix(c.UnixSeconds, 0).In(loc), err
}

type fixtureZoned struct {
	Requested string `json:"requested_timezone"`
	Timezone  string `json:"timezone"`
	Fallback  bool   `json:"fell_back_to_utc"`
	Unix      int64  `json:"unix_seconds"`
	ISO       string `json:"iso8601"`
}

func stamp(at time.Time, requested string, fallback bool) *fixtureZoned {
	if at.IsZero() {
		return nil
	}
	return &fixtureZoned{requested, at.Location().String(), fallback, at.Unix(), at.Format("2006-01-02T15:04:05-07:00")}
}

type fixtureRun struct {
	Rendered string        `json:"rendered,omitempty"`
	Clock    *fixtureZoned `json:"clock"`
	Name     *string       `json:"name"`
	Label    *string       `json:"label"`
}

func runValue(run Run, reference time.Time, render bool) fixtureRun {
	result := fixtureRun{Clock: stamp(run.At, reference.Location().String(), false)}
	if run.Name != "" {
		result.Name = &run.Name
	}
	if run.Label != "" {
		result.Label = &run.Label
	}
	if render {
		result.Rendered = run.Render(reference)
	}
	return result
}

type fixtureRequest struct {
	Op, Expression string
	fixtureClock
	Clock    fixtureClock
	Clocks   []fixtureClock
	Next     fixtureClock
	Entries  []Entry
	Settings struct {
		Fallback int64 `json:"default_wakeup_seconds"`
		Limit    int   `json:"summary_limit"`
	}
}

type fixtureDue struct {
	Due     bool `json:"due"`
	Invalid bool `json:"invalid"`
}
type fixturePrune struct {
	Due   []fixtureDue `json:"due"`
	State struct {
		Last    *int64 `json:"last_tick_wall_seconds"`
		Invalid bool   `json:"invalid"`
	} `json:"state"`
	Next *fixtureZoned `json:"next"`
}

func fixtureResult(r fixtureRequest) any {
	at, _ := r.Clock.at()
	switch r.Op {
	case "clock":
		at, err := r.fixtureClock.at()
		return map[string]*fixtureZoned{"ok": stamp(at, r.Timezone, err != nil)}
	case "match":
		_, err := r.Clock.at()
		return map[string]bool{"matches": err == nil && Matches(r.Expression, at)}
	case "next":
		var next time.Time
		if c, err := Parse(r.Expression); err == nil {
			if _, err := r.Clock.at(); err == nil {
				next, _ = c.Next(at)
			}
		}
		return map[string]*fixtureZoned{"ok": stamp(next, r.Clock.Timezone, false)}
	case "wakeup":
		return runValue(NextWakeup(r.Entries, at, time.Duration(r.Settings.Fallback)*time.Second), at, false)
	case "summary":
		result := []fixtureRun{}
		for _, run := range Summary(r.Entries, at, r.Settings.Limit) {
			result = append(result, runValue(run, at, true))
		}
		return result
	case "prune":
		var p Prune
		var result fixturePrune
		for _, clock := range r.Clocks {
			at, _ := clock.at()
			due, _ := p.Due(r.Expression, at)
			result.Due = append(result.Due, fixtureDue{due, p.invalid})
		}
		after, _ := r.Next.at()
		next, _ := p.Next(r.Expression, after)
		result.Next = stamp(next, r.Next.Timezone, false)
		if !p.last.IsZero() {
			last := p.last.Unix()
			result.State.Last = &last
		}
		result.State.Invalid = p.invalid
		return result
	default:
		panic("unknown fixture operation " + r.Op)
	}
}

// The Rust port recorded these values from Python's production helpers.
func TestScheduleParity(t *testing.T) {
	bytes, err := os.ReadFile("../../../rust/schedule/parity/cases.json")
	if err != nil {
		t.Fatal(err)
	}
	var suite struct {
		Requests []fixtureRequest
		Expected []json.RawMessage
	}
	if err := json.Unmarshal(bytes, &suite); err != nil {
		t.Fatal(err)
	}
	if len(suite.Requests) != 59 || len(suite.Requests) != len(suite.Expected) {
		t.Fatalf("unexpected fixture count %d/%d", len(suite.Requests), len(suite.Expected))
	}
	for i, r := range suite.Requests {
		got, err := json.Marshal(fixtureResult(r))
		if err != nil {
			t.Fatal(err)
		}
		var x, y any
		if err := json.Unmarshal(got, &x); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(suite.Expected[i], &y); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(x, y) {
			t.Errorf("case %d %s %q:\n got %s\nwant %s", i, r.Op, r.Expression, got, suite.Expected[i])
		}
	}
}

func TestSpringGapMatch(t *testing.T) {
	loc, err := Location("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2024, 3, 10, 3, 0, 0, 0, loc)
	for _, tc := range []struct {
		offset time.Duration
		want   bool
	}{{-time.Second, false}, {0, true}, {59 * time.Second, true}, {time.Minute, false}} {
		if got := Matches("30 2 * * *", at.Add(tc.offset)); got != tc.want {
			t.Errorf("gap match at %v = %v", at.Add(tc.offset), got)
		}
	}
}

func TestPythonScheduleParity(t *testing.T) {
	python := os.Getenv("GUERITE_PYTHON")
	if python == "" {
		t.Skip("set GUERITE_PYTHON to the Python oracle interpreter")
	}
	const program = `
import json, runpy, sys
from datetime import datetime
from zoneinfo import ZoneInfo
from croniter import croniter
p = runpy.run_path("../../../rust/schedule/tools/check_parity.py")
fixtures = json.loads(p["CASES"].read_text())
if p["python_results"](fixtures["requests"]) != fixtures["expected"]:
    sys.exit("the Python oracle disagrees with the scheduler fixtures")
at = datetime(2024, 3, 10, 3, 0, tzinfo=ZoneInfo("America/New_York"))
assert croniter.match("30 2 * * *", at)
`
	cmd := exec.CommandContext(t.Context(), python, "-c", program)
	cmd.Env = append(os.Environ(), "PYTHONDONTWRITEBYTECODE=1")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("Python scheduler oracle: %v\n%s", err, output)
	}
	TestScheduleParity(t)
}
