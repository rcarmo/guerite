package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/rcarmo/guerite/go/internal/docker"
	"github.com/rcarmo/guerite/go/internal/state"
)

type crashBoundaryEngine struct {
	mu      sync.Mutex
	blocked string
	entered chan struct{}
	release chan struct{}
	once    bool

	oldName, newName       string
	oldExists, newExists   bool
	oldRunning, newRunning bool
	removedOld             bool
}

const (
	crashOldID = "0123456789abcdef"
	crashNewID = "fedcba9876543210"
)

func newCrashBoundaryEngine(blocked string) *crashBoundaryEngine {
	return &crashBoundaryEngine{
		blocked:    blocked,
		entered:    make(chan struct{}),
		release:    make(chan struct{}),
		oldName:    "app",
		oldExists:  true,
		oldRunning: true,
	}
}

func (e *crashBoundaryEngine) block(w http.ResponseWriter, r *http.Request, operation string) {
	e.mu.Lock()
	block := e.blocked == operation && !e.once
	if block {
		e.once = true
		close(e.entered)
	}
	e.mu.Unlock()
	if !block {
		return
	}
	select {
	case <-r.Context().Done():
	case <-e.release:
	}
}

func (e *crashBoundaryEngine) inspect(id, name, image string, running bool, labels map[string]string) docker.Object {
	return inspectJSON(id, name, image, running, labels)
}

func (e *crashBoundaryEngine) rows() []docker.Object {
	e.mu.Lock()
	defer e.mu.Unlock()
	rows := make([]docker.Object, 0, 2)
	if e.oldExists {
		rows = append(rows, docker.Object{"Id": crashOldID})
	}
	if e.newExists {
		rows = append(rows, docker.Object{"Id": crashNewID})
	}
	return rows
}

func (e *crashBoundaryEngine) Serve(w http.ResponseWriter, r *http.Request, path string) {
	if path == "/images/old/json" {
		_ = json.NewEncoder(w).Encode(docker.Object{"Id": "sha256:old"})
		return
	}
	switch r.Method + " " + path {
	case "GET /containers/json":
		_ = json.NewEncoder(w).Encode(e.rows())
	case "POST /containers/" + crashOldID + "/rename":
		next := r.URL.Query().Get("name")
		e.mu.Lock()
		occupied := e.newExists && e.newName == next
		if !occupied {
			e.oldName = next
		}
		e.mu.Unlock()
		if occupied {
			w.WriteHeader(http.StatusConflict)
			fmt.Fprint(w, `{"message":"name in use"}`)
			return
		}
		e.block(w, r, "old-rename")
	case "POST /containers/create":
		e.mu.Lock()
		e.newExists = true
		e.newName = r.URL.Query().Get("name")
		e.newRunning = false
		e.mu.Unlock()
		e.block(w, r, "create")
		if e.blocked == "create" && e.once {
			return
		}
		_ = json.NewEncoder(w).Encode(docker.Object{"Id": crashNewID})
	case "POST /containers/" + crashOldID + "/stop":
		e.mu.Lock()
		e.oldRunning = false
		e.mu.Unlock()
		e.block(w, r, "stop")
	case "POST /containers/" + crashOldID + "/start":
		e.mu.Lock()
		e.oldRunning = true
		e.mu.Unlock()
	case "POST /containers/" + crashNewID + "/start":
		e.mu.Lock()
		e.newRunning = true
		e.mu.Unlock()
		e.block(w, r, "new-start")
	case "POST /containers/" + crashNewID + "/rename":
		e.mu.Lock()
		e.newName = r.URL.Query().Get("name")
		e.mu.Unlock()
		e.block(w, r, "new-rename")
	case "DELETE /containers/" + crashNewID:
		e.mu.Lock()
		e.newExists = false
		e.newName = ""
		e.mu.Unlock()
	case "DELETE /containers/" + crashOldID:
		e.mu.Lock()
		e.removedOld = true
		e.oldExists = false
		e.mu.Unlock()
	case "GET /containers/" + crashOldID + "/json":
		e.writeInspect(w, crashOldID)
	case "GET /containers/" + crashNewID + "/json":
		e.writeInspect(w, crashNewID)
	case "GET /containers/app/json":
		e.block(w, r, "post-promote-inspect")
		if e.blocked == "post-promote-inspect" && e.once {
			return
		}
		e.writeInspectName(w, "app")
	default:
		fmt.Fprintf(w, `{"message":"unexpected Engine operation %s %s"}`, r.Method, path)
		w.WriteHeader(http.StatusNotFound)
	}
}

func (e *crashBoundaryEngine) writeInspect(w http.ResponseWriter, id string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	switch id {
	case crashOldID:
		if !e.oldExists {
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `{"message":"old missing"}`)
			return
		}
		_ = json.NewEncoder(w).Encode(e.inspect(id, e.oldName, "sha256:old", e.oldRunning, nil))
	case crashNewID:
		if !e.newExists {
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `{"message":"new missing"}`)
			return
		}
		_ = json.NewEncoder(w).Encode(e.inspect(id, e.newName, "sha256:target", e.newRunning, nil))
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (e *crashBoundaryEngine) writeInspectName(w http.ResponseWriter, name string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	var item docker.Object
	switch {
	case e.oldExists && e.oldName == name:
		item = e.inspect(crashOldID, e.oldName, "sha256:old", e.oldRunning, nil)
	case e.newExists && e.newName == name:
		item = e.inspect(crashNewID, e.newName, "sha256:target", e.newRunning, nil)
	}
	if item == nil {
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, `{"message":"name missing"}`)
		return
	}
	_ = json.NewEncoder(w).Encode(item)
}

func (e *crashBoundaryEngine) state() (oldName, newName string, oldExists, newExists, oldRunning, newRunning, removedOld bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.oldName, e.newName, e.oldExists, e.newExists, e.oldRunning, e.newRunning, e.removedOld
}

func TestUpgradeTimeoutRestartBoundaries(t *testing.T) {
	cases := []struct {
		name          string
		boundary      string
		wantCanonical string
		wantTemp      string
	}{
		{"old rename committed", "old-rename", crashOldID, ""},
		{"create committed", "create", crashOldID, crashNewID},
		{"old stop committed", "stop", crashOldID, ""},
		{"new start committed", "new-start", crashOldID, ""},
		{"new rename committed", "new-rename", crashNewID, crashOldID},
		{"post-promotion proof timed out", "post-promote-inspect", crashOldID, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := fixtureSettings(t)
			stateful := newCrashBoundaryEngine(tc.boundary)
			server := mockEngine(t, stateful.Serve)
			m := fixtureMonitor(t, s, server)
			data := inspectJSON(crashOldID, "app", "sha256:old", true, nil)
			container := docker.Container{ID: crashOldID, Name: "app", ImageID: "sha256:old", Data: data}

			ctx, cancel := context.WithCancel(t.Context())
			result := make(chan bool, 1)
			go func() {
				var logs []string
				result <- m.replace(ctx, container, "test.invalid/repo:stable", "sha256:target", "update", false, &logs)
			}()
			select {
			case <-stateful.entered:
				cancel()
				close(stateful.release)
			case <-time.After(3 * time.Second):
				t.Fatal("replace did not reach injected boundary")
			}
			select {
			case ok := <-result:
				if ok {
					t.Fatal("replace succeeded after cancellation")
				}
			case <-time.After(3 * time.Second):
				t.Fatal("replace did not finish after cancellation")
			}

			assertCrashBoundaryState(t, stateful, tc.wantCanonical, tc.wantTemp)
			snapshot, err := m.store.Load()
			if err != nil {
				t.Fatal(err)
			}
			if got := snapshot.Upgrades[crashOldID].Status; got != "failed" {
				t.Fatalf("journal status=%q", got)
			}

			// A fresh process reads the durable journal and can reconcile the same
			// Engine state without changing Python's file schema.
			restarted := fixtureMonitor(t, s, server)
			var restartLog []string
			restarted.recover(t.Context(), &restartLog)
			assertCrashBoundaryState(t, stateful, tc.wantCanonical, tc.wantTemp)
		})
	}
}

func TestRestartReconcilesInProgressUpgradeBoundaries(t *testing.T) {
	cases := []struct {
		name                    string
		oldName, newName        string
		oldRunning, newRunning  bool
		newExists               bool
		wantCanonical, wantTemp string
	}{
		{"original renamed", "app-guerite-old-01234567", "", true, false, false, crashOldID, ""},
		{"replacement created", "app-guerite-old-01234567", "app-guerite-new-01234567", false, false, true, crashOldID, ""},
		{"replacement started", "app-guerite-old-01234567", "app-guerite-new-01234567", false, true, true, crashOldID, ""},
		{"replacement promoted", "app-guerite-old-01234567", "app", false, true, true, crashNewID, crashOldID},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := fixtureSettings(t)
			s.UpgradeStallTimeoutSeconds = 10
			stateful := newCrashBoundaryEngine("")
			stateful.mu.Lock()
			stateful.oldName, stateful.newName = tc.oldName, tc.newName
			stateful.oldRunning, stateful.newRunning, stateful.newExists = tc.oldRunning, tc.newRunning, tc.newExists
			stateful.mu.Unlock()
			server := mockEngine(t, stateful.Serve)
			seed := fixtureMonitor(t, s, server)
			started := seed.clock().Add(-time.Minute)
			record := state.UpgradeState{
				Status: "in-progress", BaseName: "app", OriginalImageID: "sha256:old",
				TargetImageID: "sha256:target", StartedAt: &started,
			}
			if err := seed.track(crashOldID, record); err != nil {
				t.Fatal(err)
			}

			restarted := fixtureMonitor(t, s, server)
			if restarted.upgrades[crashOldID].Status != "in-progress" {
				t.Fatalf("fresh process did not read in-progress journal: %#v", restarted.upgrades[crashOldID])
			}
			var logs []string
			restarted.recover(t.Context(), &logs)
			assertCrashBoundaryState(t, stateful, tc.wantCanonical, tc.wantTemp)
			if _, retained := restarted.upgrades[crashOldID]; retained {
				t.Fatal("reconciled process retained the in-memory journal")
			}
			persisted, err := restarted.store.Load()
			if err != nil {
				t.Fatal(err)
			}
			if persisted.Upgrades[crashOldID].Status != "failed" {
				t.Fatalf("Python-compatible persisted status=%q", persisted.Upgrades[crashOldID].Status)
			}
		})
	}
}

func assertCrashBoundaryState(t *testing.T, e *crashBoundaryEngine, canonical, temp string) {
	t.Helper()
	oldName, newName, oldExists, newExists, oldRunning, newRunning, removedOld := e.state()
	if !oldExists {
		t.Fatal("the original container did not survive an ambiguous response")
	}
	if removedOld {
		t.Fatal("the original container was removed")
	}
	byName := map[string]string{}
	if oldExists {
		byName[oldName] = crashOldID
	}
	if newExists {
		byName[newName] = crashNewID
	}
	if got := byName["app"]; got != canonical {
		t.Fatalf("canonical=%q want %q; names=%v", got, canonical, byName)
	}
	if temp == "" {
		if len(byName) != 1 {
			t.Fatalf("unexpected temporary containers: %v", byName)
		}
	} else {
		var seen bool
		for name, id := range byName {
			if name != "app" && id == temp {
				seen = true
			}
		}
		if !seen {
			t.Fatalf("missing retained temporary %s in %v", temp, byName)
		}
	}
	if canonical == crashOldID {
		if !oldRunning {
			t.Fatal("original is not running")
		}
	}
	if canonical == crashNewID {
		if !newRunning {
			t.Fatal("replacement is not running")
		}
	}
}
