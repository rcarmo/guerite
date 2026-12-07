package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rcarmo/guerite/go/internal/config"
	"github.com/rcarmo/guerite/go/internal/docker"
	"github.com/rcarmo/guerite/go/internal/state"
)

func fixtureSettings(t *testing.T) config.Settings {
	t.Helper()
	s, err := config.Load(func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatal(err)
	}
	s.StateFile = filepath.Join(t.TempDir(), "state.json")
	s.Timezone = "UTC"
	return s
}

func mockEngine(t *testing.T, body func(http.ResponseWriter, *http.Request, string)) *httptest.Server {
	t.Helper()
	return mockEngineAPI(t, "1.45", body)
}

func mockEngineAPI(t *testing.T, version string, body func(http.ResponseWriter, *http.Request, string)) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/version" {
			fmt.Fprintf(w, `{"ApiVersion":%q}`, version)
			return
		}
		if after, ok := strings.CutPrefix(r.URL.Path, "/v"+version); ok {
			body(w, r, after)
			return
		}
		t.Errorf("unexpected unversioned Engine path %s", r.URL.Path)
		http.NotFound(w, r)
	}))
	t.Cleanup(server.Close)
	return server
}

func fixtureMonitor(t *testing.T, s config.Settings, server *httptest.Server) *Monitor {
	t.Helper()
	s.DockerHost = server.URL
	engine, err := docker.Connect(t.Context(), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(engine.Close)
	m, err := New(s, engine)
	if err != nil {
		t.Fatal(err)
	}
	m.clock = func() time.Time { return time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC) }
	return m
}

func inspectJSON(id, name, image string, running bool, labels map[string]string) docker.Object {
	return docker.Object{"Id": id, "Name": "/" + name, "Image": image, "Created": "2020-01-01T00:00:00Z", "Config": docker.Object{"Image": "test.invalid/repo:stable", "Labels": labels}, "State": docker.Object{"Running": running}}
}

func TestPruneRechecksLiveIdentities(t *testing.T) {
	for _, caseName := range []string{"stable", "canonical-replaced", "temp-image-changed", "temp-protected", "dry-run"} {
		t.Run(caseName, func(t *testing.T) {
			const tempName = "app-guerite-old-abadcafe"
			var mu sync.Mutex
			var ops []string
			oldInspects := 0
			s := fixtureSettings(t)
			s.Notifications = []string{"prune"}
			s.DryRun = caseName == "dry-run"
			server := mockEngine(t, func(w http.ResponseWriter, r *http.Request, path string) {
				mu.Lock()
				defer mu.Unlock()
				ops = append(ops, r.Method+" "+path)
				var reply any
				switch r.Method + " " + path {
				case "GET /containers/json":
					reply = []docker.Object{{"Id": "old-0001"}, {"Id": "new-0001"}}
				case "GET /containers/old-0001/json":
					oldInspects++
					image := "sha256:old"
					if caseName == "temp-image-changed" && oldInspects > 1 {
						image = "sha256:other"
					}
					labels := map[string]string{}
					if caseName == "temp-protected" {
						labels[s.NoRestartLabel] = "yes"
					}
					reply = inspectJSON("old-0001", tempName, image, false, labels)
				case "GET /containers/new-0001/json":
					reply = inspectJSON("new-0001", "app", "sha256:new", true, nil)
				case "GET /containers/app/json":
					id := "new-0001"
					if caseName == "canonical-replaced" {
						id = "new-0002"
					}
					reply = inspectJSON(id, "app", "sha256:new", true, nil)
				case "GET /images/old/json":
					reply = docker.Object{"Id": "sha256:old"}
				case "DELETE /containers/old-0001":
					if r.URL.Query().Get("force") != "True" {
						t.Error("stale remove was not forced")
					}
					w.WriteHeader(204)
					return
				case "POST /images/prune":
					if r.URL.Query().Get("filters") != `{"dangling":["false"]}` {
						t.Error("prune did not include tagged unused images")
					}
					reply = docker.Object{"SpaceReclaimed": 2 << 20, "ImagesDeleted": []docker.Object{{"Deleted": "sha256:old"}}}
				default:
					t.Errorf("unexpected prune operation %s %s", r.Method, path)
					http.NotFound(w, r)
					return
				}
				_ = json.NewEncoder(w).Encode(reply)
			})
			m := fixtureMonitor(t, s, server)
			var logs []string
			m.pruneImages(t.Context(), &logs)
			mu.Lock()
			defer mu.Unlock()
			want := []string{"GET /containers/json", "GET /containers/old-0001/json", "GET /containers/new-0001/json"}
			if caseName == "dry-run" {
				if len(ops) > 0 || len(logs) > 0 {
					t.Fatal("dry-run issued prune effects", ops, logs)
				}
				return
			}
			if caseName != "temp-protected" {
				want = append(want, "GET /containers/old-0001/json", "GET /containers/app/json")
			}
			if caseName == "stable" {
				want = append(want, "DELETE /containers/old-0001", "POST /images/prune")
				if !strings.Contains(strings.Join(logs, "\n"), "Pruned images; reclaimed 2.00 MB\nPruned entries:\nsha256:old") {
					t.Fatal("missing prune result", logs)
				}
			} else {
				want = append(want, "GET /images/old/json")
				if !strings.Contains(strings.Join(logs, "\n"), "protected images: old") {
					t.Fatal("missing protected image result", logs)
				}
			}
			if !reflect.DeepEqual(ops, want) {
				t.Fatalf("operations %q; want %q", ops, want)
			}
		})
	}
}

func TestUpgradePersistsBeforeEffectsAndVerifiesReplacement(t *testing.T) {
	for _, fault := range []string{"none", "wrong-canonical-id", "stop-fails", "unhealthy"} {
		t.Run(fault, func(t *testing.T) {
			s := fixtureSettings(t)
			s.HealthCheckTimeoutSeconds = 3
			const oldID = "old-0001"
			const newID = "new-0001"
			oldName, newName := "app", ""
			oldRunning, newRunning := true, false
			var mu sync.Mutex
			var ops []string
			server := mockEngine(t, func(w http.ResponseWriter, r *http.Request, path string) {
				mu.Lock()
				defer mu.Unlock()
				ops = append(ops, r.Method+" "+path)
				var reply any
				switch r.Method + " " + path {
				case "GET /images/old/json":
					reply = docker.Object{"Id": "sha256:old"}
				case "POST /containers/old-0001/rename":
					if oldName == "app" {
						file, err := os.ReadFile(state.StatePathsFromPrimary(s.StateFile).Upgrades)
						if err != nil || !strings.Contains(string(file), `"in-progress"`) || !strings.Contains(string(file), `"sha256:target"`) {
							t.Error("rename ran without durable journal")
						}
					}
					oldName = r.URL.Query().Get("name")
				case "POST /containers/create":
					var payload map[string]any
					if err := json.NewDecoder(r.Body).Decode(&payload); err != nil || payload["Image"] != "test.invalid/repo:stable" || payload["Healthcheck"] == nil {
						t.Error("replacement lost create configuration")
					}
					newName = r.URL.Query().Get("name")
					reply = docker.Object{"Id": newID}
				case "POST /containers/old-0001/stop":
					if fault == "stop-fails" {
						w.WriteHeader(500)
						fmt.Fprint(w, `{"message":"injected stop failure"}`)
						return
					}
					oldRunning = false
				case "POST /containers/old-0001/start":
					oldRunning = true
				case "POST /containers/new-0001/start":
					newRunning = true
				case "POST /containers/new-0001/rename":
					newName = r.URL.Query().Get("name")
				case "GET /containers/app/json":
					id := newID
					if fault == "wrong-canonical-id" {
						id = "unrelated"
					}
					reply = inspectJSON(id, newName, "sha256:target", newRunning, nil)
				case "GET /containers/new-0001/json":
					c := inspectJSON(newID, newName, "sha256:target", newRunning, nil)
					health := "healthy"
					if fault == "unhealthy" {
						health = "unhealthy"
					}
					c.Object("State")["Health"] = docker.Object{"Status": health}
					reply = c
				case "GET /containers/old-0001/json":
					reply = inspectJSON(oldID, oldName, "sha256:old", oldRunning, nil)
				case "DELETE /containers/old-0001":
					if fault != "none" {
						t.Error("removed old container without proven replacement")
					}
				case "DELETE /containers/new-0001":
					if fault == "none" {
						t.Error("removed successful replacement")
					}
					newName = ""
				default:
					t.Errorf("unexpected replace operation %s %s", r.Method, path)
					http.NotFound(w, r)
					return
				}
				if reply == nil {
					w.WriteHeader(204)
					return
				}
				_ = json.NewEncoder(w).Encode(reply)
			})
			m := fixtureMonitor(t, s, server)
			data := inspectJSON(oldID, "app", "sha256:old", true, nil)
			data.Object("Config")["Healthcheck"] = docker.Object{"Test": []any{"CMD", "true"}}
			var log []string
			ok := m.replace(t.Context(), docker.Container{ID: oldID, Name: "app", ImageID: "sha256:old", Data: data}, "test.invalid/repo:stable", "sha256:target", "update", false, &log)
			mu.Lock()
			defer mu.Unlock()
			prefix := []string{"GET /images/old/json", "POST /containers/old-0001/rename", "POST /containers/create", "GET /containers/new-0001/json", "POST /containers/old-0001/stop", "GET /containers/new-0001/json", "POST /containers/new-0001/start", "GET /containers/new-0001/json", "GET /containers/new-0001/json", "POST /containers/new-0001/rename", "GET /containers/app/json"}
			want := append(prefix, "GET /containers/old-0001/json", "DELETE /containers/old-0001")
			status := "completed"
			if fault != "none" {
				status = "failed"
				var rollback []string
				switch fault {
				case "wrong-canonical-id":
					rollback = append(prefix, "GET /containers/new-0001/json", "POST /containers/new-0001/rename")
				case "stop-fails":
					rollback = append([]string(nil), prefix[:5]...)
				case "unhealthy":
					rollback = append([]string(nil), prefix[:8]...)
				}
				want = append(rollback, "GET /containers/new-0001/json", "DELETE /containers/new-0001", "GET /containers/old-0001/json", "POST /containers/old-0001/rename", "POST /containers/old-0001/start")
				if oldName != "app" || !oldRunning || newName != "" {
					t.Fatal("rollback failed to restore old instance")
				}
			}
			if ok != (fault == "none") || !reflect.DeepEqual(ops, want) {
				t.Fatalf("ok=%v operations=%q; want %q", ok, ops, want)
			}
			snapshot, err := m.store.Load()
			if err != nil || snapshot.Upgrades[oldID].Status != status {
				t.Fatalf("final journal status=%q err=%v", snapshot.Upgrades[oldID].Status, err)
			}
		})
	}
}

func TestEventWakesSerialServiceAndShutdownClosesStream(t *testing.T) {
	ready, deliver, closed := make(chan struct{}), make(chan struct{}), make(chan struct{})
	scans := make(chan struct{}, 2)
	s := fixtureSettings(t)
	server := mockEngine(t, func(w http.ResponseWriter, r *http.Request, path string) {
		switch path {
		case "/containers/json":
			if strings.Contains(r.URL.Query().Get("filters"), s.HealthLabel) {
				scans <- struct{}{}
			}
			fmt.Fprint(w, "[]")
		case "/events":
			w.WriteHeader(200)
			w.(http.Flusher).Flush()
			close(ready)
			select {
			case <-deliver:
			case <-r.Context().Done():
				close(closed)
				return
			}
			fmt.Fprintln(w, `{"Type":"container","Action":"start","Actor":{"Attributes":{"name":"fixture","guerite.health_check":"* * * * *"}}}`)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			close(closed)
		default:
			t.Errorf("unexpected runtime route %s", path)
			http.NotFound(w, r)
		}
	})
	m := fixtureMonitor(t, s, server)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- m.run(ctx) }()
	await := func(ch <-chan struct{}, label string) {
		t.Helper()
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", label)
		}
	}
	await(ready, "event stream")
	await(scans, "first scan")
	close(deliver)
	await(scans, "second scan")
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("shutdown: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("monitor failed to stop")
	}
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("Docker stream is still open")
	}
}

func TestHTTPRoutesRequireAuthAndTriggerOnlyAfterAcceptance(t *testing.T) {
	var m Monitor
	secret := "fixture-token"
	m.settings.HTTPAPIToken = &secret
	m.settings.HTTPAPIMetrics = true
	m.metrics.scans.Add(2)
	wakes := 0
	handler := m.handler(func() { wakes++ })
	for _, tc := range []struct {
		method, path, auth string
		code               int
		body               string
	}{
		{"POST", "/v1/update", "bearer fixture-token", 401, "unauthorized"},
		{"POST", "/v1/update", "Bearer fixture-token", 202, "scheduled"},
		{"GET", "/v1/update", "Bearer fixture-token", 405, "405: Method Not Allowed"},
		{"GET", "/v1/metrics", "", 401, "unauthorized"},
		{"GET", "/v1/metrics", "Bearer fixture-token", 200, "guerite_scans_total 2\nguerite_scans_skipped 0\nguerite_containers_scanned 0\nguerite_containers_updated 0\nguerite_containers_failed 0\n"},
		{"HEAD", "/v1/metrics", "Bearer fixture-token", 200, ""},
		{"GET", "/v1/metrics/", "Bearer fixture-token", 404, "404: Not Found"},
	} {
		r := httptest.NewRequest(tc.method, tc.path, nil)
		r.Header.Set("Authorization", tc.auth)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != tc.code || w.Body.String() != tc.body {
			t.Errorf("%s %s got %d %q", tc.method, tc.path, w.Code, w.Body.String())
		}
	}
	m.settings.HTTPAPIMetrics = false
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest("GET", "/v1/metrics", nil))
	if w.Code != 404 || w.Body.String() != "metrics disabled" || wakes != 1 {
		t.Fatalf("metrics=%d %q wakes=%d", w.Code, w.Body, wakes)
	}
}

func TestStalledUpgradeRefusesChangedReplacement(t *testing.T) {
	for _, mismatch := range []bool{false, true} {
		t.Run(fmt.Sprintf("changed=%v", mismatch), func(t *testing.T) {
			s := fixtureSettings(t)
			s.Notifications = []string{"restart"}
			const oldID = "aaaaaaaaaaaa"
			const newID = "bbbbbbbbbbbb"
			oldName, newName := "app-guerite-old-aaaaaaaa", "app-guerite-new-aaaaaaaa"
			var mu sync.Mutex
			var mutations []string
			server := mockEngine(t, func(w http.ResponseWriter, r *http.Request, path string) {
				mu.Lock()
				defer mu.Unlock()
				var reply any
				switch r.Method + " " + path {
				case "GET /containers/json":
					reply = []docker.Object{{"Id": oldID}, {"Id": newID}}
				case "GET /containers/" + oldID + "/json":
					reply = inspectJSON(oldID, oldName, "sha256:old", false, nil)
				case "GET /containers/" + newID + "/json":
					image := "sha256:target"
					if mismatch {
						image = "sha256:changed"
					}
					reply = inspectJSON(newID, newName, image, false, nil)
				case "GET /containers/app/json":
					http.NotFound(w, r)
					return
				case "DELETE /containers/" + newID:
					mutations = append(mutations, "remove-new")
				case "POST /containers/" + oldID + "/rename":
					mutations = append(mutations, "rename-old")
					oldName = r.URL.Query().Get("name")
				case "POST /containers/" + oldID + "/start":
					mutations = append(mutations, "start-old")
				default:
					t.Errorf("unexpected recovery operation %s %s", r.Method, path)
					http.NotFound(w, r)
					return
				}
				if reply == nil {
					w.WriteHeader(204)
					return
				}
				_ = json.NewEncoder(w).Encode(reply)
			})
			m := fixtureMonitor(t, s, server)
			started := m.clock().Add(-24 * time.Hour)
			m.upgrades[oldID] = state.UpgradeState{BaseName: "app", OriginalImageID: "sha256:old", TargetImageID: "sha256:target", Status: "in-progress", StartedAt: &started}
			var log []string
			m.recover(t.Context(), &log)
			mu.Lock()
			defer mu.Unlock()
			if mismatch {
				if len(mutations) != 0 || m.upgrades[oldID].Status != "failed" {
					t.Fatal("mutated a changed replacement", mutations, m.upgrades)
				}
				if !strings.Contains(strings.Join(log, "\n"), "manual intervention required") {
					t.Fatal("missing intervention notification", log)
				}
			} else {
				if !reflect.DeepEqual(mutations, []string{"remove-new", "rename-old", "start-old"}) || len(m.upgrades) != 0 || oldName != "app" {
					t.Fatal("stalled rollback did not restore old", mutations, m.upgrades)
				}
				if !strings.Contains(strings.Join(log, "\n"), "Rolled back stalled upgrade for app") {
					t.Fatal("missing rollback notification", log)
				}
			}
		})
	}
}
