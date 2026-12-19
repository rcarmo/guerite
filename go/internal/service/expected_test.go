package service

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rcarmo/guerite/go/internal/docker"
	"github.com/rcarmo/guerite/go/internal/state"
)

type expectedEngine struct {
	mu           sync.Mutex
	exists       bool
	running      bool
	health       string
	id           string
	name         string
	labels       map[string]string
	apiErr       bool
	start        func(*expectedEngine, http.ResponseWriter, *http.Request)
	driftInspect int
	inspectCount atomic.Int32

	requests []string
	starts   atomic.Int32
}

func newExpectedEngine() *expectedEngine {
	return &expectedEngine{exists: true, running: false, health: "", id: "0123456789abcdef", name: "memento", labels: map[string]string{}}
}

func (e *expectedEngine) Serve(w http.ResponseWriter, r *http.Request, path string) {
	e.mu.Lock()
	e.requests = append(e.requests, r.Method+" "+path)
	e.mu.Unlock()
	switch r.Method + " " + path {
	case "GET /containers/json":
		e.mu.Lock()
		apiErr, exists, id := e.apiErr, e.exists, e.id
		e.mu.Unlock()
		if apiErr {
			w.WriteHeader(500)
			fmt.Fprint(w, `{"message":"daemon unavailable"}`)
			return
		}
		rows := []docker.Object{}
		if exists {
			rows = append(rows, docker.Object{"Id": id})
		}
		_ = json.NewEncoder(w).Encode(rows)
	case "POST /containers/" + e.id + "/start":
		e.starts.Add(1)
		if e.start != nil {
			e.start(e, w, r)
			return
		}
		e.mu.Lock()
		e.running = true
		e.mu.Unlock()
		w.WriteHeader(204)
	case "GET /containers/" + e.id + "/json":
		count := e.inspectCount.Add(1)
		if e.driftInspect != 0 && int(count) == e.driftInspect {
			e.mu.Lock()
			e.name = "other"
			e.mu.Unlock()
		}
		e.writeInspect(w, e.id)
	case "GET /containers/memento/json":
		e.writeInspectByName(w, "memento")
	default:
		w.WriteHeader(404)
		fmt.Fprint(w, `{"message":"unexpected route"}`)
	}
}

func (e *expectedEngine) writeInspect(w http.ResponseWriter, id string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.exists || e.id != id {
		w.WriteHeader(404)
		fmt.Fprint(w, `{"message":"missing"}`)
		return
	}
	data := inspectJSON(e.id, e.name, "sha256:target", e.running, e.labels)
	if e.health != "" {
		data.Object("State")["Health"] = docker.Object{"Status": e.health}
	}
	_ = json.NewEncoder(w).Encode(data)
}

func (e *expectedEngine) writeInspectByName(w http.ResponseWriter, name string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.exists || e.name != name {
		w.WriteHeader(404)
		fmt.Fprint(w, `{"message":"missing"}`)
		return
	}
	data := inspectJSON(e.id, e.name, "sha256:target", e.running, e.labels)
	if e.health != "" {
		data.Object("State")["Health"] = docker.Object{"Status": e.health}
	}
	_ = json.NewEncoder(w).Encode(data)
}

func (e *expectedEngine) set(exists, running bool, health string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.exists, e.running, e.health = exists, running, health
}

func (e *expectedEngine) transcript() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.requests...)
}

func expectedNoticeServer(t *testing.T) (*httptest.Server, *atomic.Int32, *sync.Mutex, *[]string) {
	t.Helper()
	count := &atomic.Int32{}
	var mu sync.Mutex
	var messages []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Message string `json:"message"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode notice: %v", err)
		}
		mu.Lock()
		messages = append(messages, body.Message)
		mu.Unlock()
		count.Add(1)
		w.WriteHeader(204)
	}))
	t.Cleanup(server.Close)
	return server, count, &mu, &messages
}

func TestExpectedAlertOnlyGraceDedupAndRecovery(t *testing.T) {
	engine := newExpectedEngine()
	server := mockEngine(t, engine.Serve)
	notices, count, noticesMu, messages := expectedNoticeServer(t)
	s := fixtureSettings(t)
	s.Notifications = []string{"restart"}
	s.ExpectedContainers = `{"grace_seconds":10,"targets":[{"name":"memento"}]}`
	url := notices.URL
	s.WebhookURL = &url
	m := fixtureMonitor(t, s, server)
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	m.reconcileExpected(t.Context(), now)
	if count.Load() != 0 {
		t.Fatal("alerted before grace")
	}
	m.reconcileExpected(t.Context(), now.Add(9*time.Second))
	// The poll interval has not elapsed, so no new observation is required.
	if count.Load() != 0 {
		t.Fatal("alerted before grace")
	}
	m.reconcileExpected(t.Context(), now.Add(61*time.Second))
	if count.Load() != 1 {
		t.Fatalf("outage notices=%d", count.Load())
	}
	m.reconcileExpected(t.Context(), now.Add(122*time.Second))
	if count.Load() != 1 {
		t.Fatalf("duplicate outage notice count=%d", count.Load())
	}

	engine.set(true, true, "healthy")
	m2 := fixtureMonitor(t, s, server)
	m2.reconcileExpected(t.Context(), now.Add(183*time.Second))
	if count.Load() != 2 {
		t.Fatalf("recovery notice count=%d", count.Load())
	}
	noticesMu.Lock()
	defer noticesMu.Unlock()
	if len(*messages) != 2 || (*messages)[0] != "Expected container memento is stopped." || (*messages)[1] != "Expected container memento recovered and is running/healthy." {
		t.Fatalf("notice messages=%v", *messages)
	}
	if engine.starts.Load() != 0 {
		t.Fatalf("alert-only mode started the container %d times", engine.starts.Load())
	}
	if transcript := engine.transcript(); containsOperation(transcript, "POST /containers/"+engine.id+"/start") {
		t.Fatalf("unexpected mutation transcript=%v", transcript)
	}
}

func TestExpectedAlertConditionsAndHolds(t *testing.T) {
	for _, tc := range []struct {
		name                string
		exists, running     bool
		health              string
		apiErr, maintenance bool
		wantMessage         string
	}{
		{"missing", false, false, "", false, false, "Expected container memento is missing."},
		{"unhealthy", true, true, "unhealthy", false, false, "Expected container memento is unhealthy."},
		{"maintenance", true, false, "", false, true, ""},
		{"api error", true, false, "", true, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := newExpectedEngine()
			engine.set(tc.exists, tc.running, tc.health)
			engine.apiErr = tc.apiErr
			server := mockEngine(t, engine.Serve)
			notices, count, _, messages := expectedNoticeServer(t)
			s := fixtureSettings(t)
			s.Notifications = []string{"restart"}
			s.ExpectedContainers = fmt.Sprintf(`{"grace_seconds":0,"targets":[{"name":"memento","maintenance":%t}]}`, tc.maintenance)
			url := notices.URL
			s.WebhookURL = &url
			m := fixtureMonitor(t, s, server)
			m.reconcileExpected(t.Context(), time.Unix(100, 0))
			m.deliverExpectedNotices(t.Context())
			if tc.wantMessage == "" {
				if count.Load() != 0 {
					t.Fatalf("unexpected notification: %v", *messages)
				}
			} else if count.Load() != 1 || (*messages)[0] != tc.wantMessage {
				t.Fatalf("notices=%d messages=%v want %q", count.Load(), *messages, tc.wantMessage)
			}
			if engine.starts.Load() != 0 {
				t.Fatal("alert-only reconciliation started a container")
			}
		})
	}
}

func TestExpectedStartRecoveryAndAttemptBudget(t *testing.T) {
	for _, tc := range []struct {
		name      string
		startMode string
		wantStart int32
	}{
		{"success", "success", 1},
		{"late success after timeout", "timeout-success", 1},
		{"failure exhausts attempts", "fail", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := newExpectedEngine()
			engine.start = func(e *expectedEngine, w http.ResponseWriter, r *http.Request) {
				switch tc.startMode {
				case "success":
					e.set(true, true, "healthy")
					w.WriteHeader(204)
				case "timeout-success":
					e.set(true, true, "healthy")
					<-r.Context().Done()
				default:
					w.WriteHeader(500)
					fmt.Fprint(w, `{"message":"start failed"}`)
				}
			}
			server := mockEngine(t, engine.Serve)
			notices, count, _, messages := expectedNoticeServer(t)
			s := fixtureSettings(t)
			s.Notifications = []string{"restart"}
			s.ExpectedContainers = `{"grace_seconds":0,"start_timeout_seconds":1,"start_backoff_seconds":1,"start_attempt_limit":3,"targets":[{"name":"memento","recover":true}]}`
			url := notices.URL
			s.WebhookURL = &url
			m := fixtureMonitor(t, s, server)
			now := time.Unix(100, 0)
			for i := 0; i < 5; i++ {
				m.expectedNext = time.Time{}
				m.reconcileExpected(t.Context(), now.Add(time.Duration(i*2)*time.Second))
			}
			if engine.starts.Load() != tc.wantStart {
				t.Fatalf("start attempts=%d want %d", engine.starts.Load(), tc.wantStart)
			}
			if tc.startMode == "fail" {
				if count.Load() != 5 { // outage + 3 failures + exhaustion
					t.Fatalf("failure notices=%d messages=%v", count.Load(), *messages)
				}
			} else if count.Load() != 2 { // outage + recovery
				t.Fatalf("success notices=%d messages=%v", count.Load(), *messages)
			}
			for _, op := range engine.transcript() {
				if strings.HasPrefix(op, "POST /containers/create") || strings.HasPrefix(op, "DELETE ") || strings.Contains(op, "/rename") || strings.Contains(op, "/images/") {
					t.Fatalf("unexpected recovery mutation %q", op)
				}
			}
		})
	}
}

func TestExpectedStartObservesIdentityDriftBeforeMutation(t *testing.T) {
	engine := newExpectedEngine()
	engine.driftInspect = 2
	server := mockEngine(t, engine.Serve)
	s := fixtureSettings(t)
	s.ExpectedContainers = `{"grace_seconds":0,"targets":[{"name":"memento","recover":true}]}`
	m := fixtureMonitor(t, s, server)
	m.reconcileExpected(t.Context(), time.Unix(100, 0))
	if engine.starts.Load() != 0 {
		t.Fatal("start ran after the pre-start container identity changed")
	}
	if got := m.expectedJournal.Targets["memento"].AttemptCount; got != 0 {
		t.Fatalf("attempt count=%d without a start", got)
	}
}

func TestExpectedInFlightJournalSurvivesRestart(t *testing.T) {
	for _, tc := range []struct {
		name    string
		running bool
		health  string
		want    state.ExpectedCondition
	}{
		{"late healthy success", true, "healthy", state.ExpectedHealthy},
		{"still stopped", false, "", state.ExpectedStopped},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := newExpectedEngine()
			engine.set(true, tc.running, tc.health)
			server := mockEngine(t, engine.Serve)
			s := fixtureSettings(t)
			s.ExpectedContainers = `{"grace_seconds":0,"start_backoff_seconds":60,"targets":[{"name":"memento","recover":true}]}`
			seed := fixtureMonitor(t, s, server)
			started, next := int64(100), int64(160)
			entry := state.ExpectedTargetState{
				Condition: state.ExpectedStopped, OutageStartedAt: &started, AlertClaimed: true,
				AttemptCount: 1, LastAttemptAt: &started, NextAttemptAt: &next,
				AttemptInFlight: &state.ExpectedStartAttempt{ContainerID: engine.id, StartedAt: started, ContainerName: engine.name},
			}
			if err := seed.saveExpectedTarget("memento", entry, nil); err != nil {
				t.Fatal(err)
			}

			restarted := fixtureMonitor(t, s, server)
			restarted.reconcileExpected(t.Context(), time.Unix(110, 0))
			got := restarted.expectedJournal.Targets["memento"]
			if got.Condition != tc.want {
				t.Fatalf("condition=%q want %q", got.Condition, tc.want)
			}
			if got.AttemptInFlight != nil {
				t.Fatal("settled in-flight attempt survived reconciliation")
			}
			if engine.starts.Load() != 0 {
				t.Fatal("restart scheduled a second start before backoff elapsed")
			}
		})
	}
}

func TestExpectedRestartBlocksUnsafeModes(t *testing.T) {
	for _, mode := range []string{"dry-run", "monitor-only", "no-restart-global", "no-restart-target", "no-restart-label"} {
		t.Run(mode, func(t *testing.T) {
			engine := newExpectedEngine()
			s := fixtureSettings(t)
			s.ExpectedContainers = `{"grace_seconds":0,"targets":[{"name":"memento","recover":true}]}`
			switch mode {
			case "dry-run":
				s.DryRun = true
			case "monitor-only":
				s.MonitorOnly = true
			case "no-restart-global":
				s.NoRestart = true
			case "no-restart-target":
				s.ExpectedContainers = `{"grace_seconds":0,"targets":[{"name":"memento","recover":true,"no_restart":true}]}`
			case "no-restart-label":
				engine.labels[s.NoRestartLabel] = "true"
			}
			server := mockEngine(t, engine.Serve)
			m := fixtureMonitor(t, s, server)
			m.reconcileExpected(t.Context(), time.Unix(100, 0))
			if engine.starts.Load() != 0 {
				t.Fatal("unsafe mode allowed start recovery")
			}
		})
	}
}

func TestExpectedLabelEnrolmentAndOverrides(t *testing.T) {
	engine := newExpectedEngine()
	engine.labels["guerite.expected.notify"] = "true"
	engine.labels["guerite.expected.restart"] = "true"
	server := mockEngine(t, engine.Serve)
	s := fixtureSettings(t)
	s.Notifications = []string{"restart"}
	m := fixtureMonitor(t, s, server)
	m.reconcileExpected(t.Context(), time.Unix(100, 0))
	entry := m.expectedJournal.Targets["memento"]
	if entry.LabelNotify == nil || !*entry.LabelNotify || entry.LabelRestart == nil || !*entry.LabelRestart {
		t.Fatalf("label enrolment not persisted: %+v", entry)
	}

	engine.mu.Lock()
	delete(engine.labels, "guerite.expected.notify")
	delete(engine.labels, "guerite.expected.restart")
	engine.mu.Unlock()
	m.expectedNext = time.Time{}
	m.reconcileExpected(t.Context(), time.Unix(161, 0))
	entry = m.expectedJournal.Targets["memento"]
	if entry.LabelNotify != nil || entry.LabelRestart != nil {
		t.Fatalf("removed labels retained override: %+v", entry)
	}
}

func TestExpectedNotificationFailureRetainsProgressAcrossRestart(t *testing.T) {
	engine := newExpectedEngine()
	server := mockEngine(t, engine.Serve)
	fails := atomic.Bool{}
	fails.Store(true)
	count := atomic.Int32{}
	notices := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		if fails.Load() {
			w.WriteHeader(500)
			return
		}
		w.WriteHeader(204)
	}))
	defer notices.Close()
	pushoverCount := atomic.Int32{}
	pushover := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pushoverCount.Add(1)
		w.WriteHeader(204)
	}))
	defer pushover.Close()
	oldTransport := http.DefaultTransport
	http.DefaultTransport = pushover.Client().Transport
	defer func() { http.DefaultTransport = oldTransport }()
	s := fixtureSettings(t)
	s.Notifications = []string{"restart"}
	s.ExpectedContainers = `{"grace_seconds":0,"targets":[{"name":"memento"}]}`
	url := notices.URL
	s.WebhookURL = &url
	token, user := "token", "user"
	s.PushoverToken, s.PushoverUser, s.PushoverAPI = &token, &user, pushover.URL
	m := fixtureMonitor(t, s, server)
	m.reconcileExpected(t.Context(), time.Unix(100, 0))
	entry := m.expectedJournal.Targets["memento"]
	if len(m.expectedJournal.PendingNotifications) != 1 || !entry.AlertClaimed {
		t.Fatalf("failed delivery lost outage claim: %+v", m.expectedJournal)
	}
	m2 := fixtureMonitor(t, s, server)
	fails.Store(false)
	m2.deliverExpectedNotices(t.Context())
	if len(m2.expectedJournal.PendingNotifications) != 0 || count.Load() != 2 || pushoverCount.Load() != 1 {
		t.Fatalf("delivery retry not durable: webhook=%d pushover=%d journal=%+v", count.Load(), pushoverCount.Load(), m2.expectedJournal)
	}
}

func containsOperation(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
