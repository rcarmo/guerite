package service

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/rcarmo/guerite/go/internal/docker"
	"github.com/rcarmo/guerite/go/internal/state"
)

// Rust's effects suite independently checks prestart running/name/image drift.
func TestReplacementPreflightRejectsUnprovenCreate(t *testing.T) {
	for _, fault := range []string{"wrong-id", "wrong-name", "wrong-image", "already-running", "missing-image", "missing-running-state", "image-changed-after-stop"} {
		t.Run(fault, func(t *testing.T) {
			const id, tempID = "old-fixture", "new-fixture"
			const newTemp = "app-guerite-new-old-fixt"
			s := fixtureSettings(t)
			var mu sync.Mutex
			oldName := "app"
			oldRunning := true
			var mutations []string
			server := mockEngine(t, func(w http.ResponseWriter, r *http.Request, path string) {
				mu.Lock()
				defer mu.Unlock()
				if r.Method != "GET" {
					mutations = append(mutations, r.Method+" "+path)
				}
				var reply docker.Object
				switch r.Method + " " + path {
				case "POST /containers/old-fixture/rename":
					oldName = r.URL.Query().Get("name")
				case "POST /containers/create":
					reply = docker.Object{"Id": tempID}
				case "POST /containers/old-fixture/stop":
					if fault != "image-changed-after-stop" {
						t.Error("old container stopped before replacement proof")
					}
					oldRunning = false
				case "GET /containers/new-fixture/json":
					foundID, name, image := tempID, newTemp, oldImage
					switch fault {
					case "wrong-id":
						foundID = "unrelated"
					case "wrong-name":
						name = "unrelated"
					case "wrong-image":
						image = newImage
					case "missing-image":
						image = ""
					case "image-changed-after-stop":
						if !oldRunning {
							image = newImage
						}
					}
					reply = inspectJSON(foundID, name, image, fault == "already-running", nil)
					if fault == "missing-running-state" {
						delete(reply.Object("State"), "Running")
					}
				case "GET /images/old-image/json":
					if fault != "image-changed-after-stop" {
						t.Error("image read before replacement proof")
					}
					reply = docker.Object{"Id": oldImage}
				case "GET /containers/old-fixture/json":
					reply = inspectJSON(id, oldName, oldImage, oldRunning, nil)
				case "POST /containers/old-fixture/start":
					if oldName != "app" {
						t.Error("old start before canonical name was restored")
					}
					oldRunning = true
				default:
					if r.Method == "GET" {
						t.Errorf("unexpected inspect: %s", path)
					}
					w.WriteHeader(500)
					_ = json.NewEncoder(w).Encode(docker.Object{"message": "unexpected action"})
					return
				}
				if reply == nil {
					w.WriteHeader(204)
					return
				}
				_ = json.NewEncoder(w).Encode(reply)
			})
			m := fixtureMonitor(t, s, server)
			var log []string
			c := docker.Container{ID: id, Name: "app", ImageID: oldImage, Data: inspectJSON(id, "app", oldImage, true, nil)}
			if m.replace(t.Context(), c, fixtureRef, oldImage, "recreate", true, &log) {
				t.Fatal("committed an unproven replacement")
			}
			mu.Lock()
			defer mu.Unlock()
			// No stop, start, delete or rename of the unproven replacement.
			want := []string{"POST /containers/old-fixture/rename", "POST /containers/create"}
			if fault == "image-changed-after-stop" {
				want = append(want, "POST /containers/old-fixture/stop")
			}
			want = append(want, "POST /containers/old-fixture/rename", "POST /containers/old-fixture/start")
			if !slices.Equal(mutations, want) || oldName != "app" || !oldRunning {
				t.Fatalf("mutations %v; want %v; old name %q, running=%v", mutations, want, oldName, oldRunning)
			}
			if !strings.Contains(strings.Join(log, "\n"), "manual intervention") && !strings.Contains(strings.Join(log, "\n"), "check container state manually") {
				t.Fatal("no intervention notification", log)
			}
		})
	}
}

func TestPruneHoldsForUnresolvedUpgradeJournal(t *testing.T) {
	for _, status := range []string{"failed", "in-progress"} {
		for _, unknownImage := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/missing-image=%v", status, unknownImage), func(t *testing.T) {
				s := fixtureSettings(t)
				s.Notifications = []string{"prune"}
				server := mockEngine(t, func(w http.ResponseWriter, r *http.Request, path string) {
					t.Errorf("prune must hold before engine reads or effects: %s %s", r.Method, path)
					fmt.Fprint(w, "[]")
				})
				m := fixtureMonitor(t, s, server)
				record := state.UpgradeState{Status: status, BaseName: "app", OriginalImageID: oldImage, TargetImageID: newImage}
				if unknownImage {
					record.TargetImageID = ""
				}
				m.upgrades["old-fixture"] = record
				var log []string
				m.pruneImages(t.Context(), &log)
				if len(log) != 1 || !strings.Contains(log[0], "unresolved upgrade") {
					t.Fatalf("prune hold not reported: %v", log)
				}
			})
		}
	}
}

func TestMissingOldContainerRetainsUnresolvedJournal(t *testing.T) {
	for _, cause := range []string{"same image", "wrong ID", "no canonical container", "valid manual upgrade"} {
		t.Run(cause, func(t *testing.T) {
			s := fixtureSettings(t)
			s.Notifications = []string{"restart", "prune"}
			const missing = "old-fixture"
			const current = "new-fixture"
			server := mockEngine(t, func(w http.ResponseWriter, r *http.Request, path string) {
				var reply docker.Object
				switch path {
				case "/containers/old-fixture/json":
					w.WriteHeader(404)
					reply = docker.Object{"message": "old is gone"}
				case "/containers/app/json":
					id, image := current, newImage
					if cause == "wrong ID" {
						id = "not-selected"
					}
					if cause == "same image" {
						image = oldImage
					}
					reply = inspectJSON(id, "app", image, true, nil)
				case "/images/old-image/json":
					reply = docker.Object{"Id": oldImage}
				case "/images/new-image/json":
					reply = docker.Object{"Id": newImage}
				default:
					t.Errorf("unexpected request %s %s", r.Method, path)
					http.NotFound(w, r)
					return
				}
				_ = json.NewEncoder(w).Encode(reply)
			})
			m := fixtureMonitor(t, s, server)
			m.upgrades[missing] = state.UpgradeState{Status: "failed", BaseName: "app", OriginalImageID: oldImage, TargetImageID: newImage}
			m.policy.RegisterRestartFailure(missing, "app", m.clock(), state.RestartPolicy{HealthBackoffSeconds: 60, RetryLimit: 3}, state.Update)
			var log []string
			m.checkManual(t.Context(), &log)
			m.checkManual(t.Context(), &log)
			if len(log) != 1 || !strings.Contains(log[0], "manual intervention") {
				t.Fatal("manual reminder was not emitted exactly once", log)
			}
			known := map[string]docker.Container{"app": {ID: current, Name: "app", ImageID: newImage}}
			if cause == "no canonical container" {
				known = map[string]docker.Container{"app": {ID: current, Name: "app-guerite-new-abcdef"}}
			}
			m.reconcile(t.Context(), known, &log)
			if cause == "valid manual upgrade" {
				if len(m.upgrades) != 0 || !m.policy.RestartAllowed(missing, "app", m.clock()) || len(log) != 2 || !strings.Contains(log[1], "Detected manual upgrade") {
					t.Fatal("did not reconcile proven upgrade", m.upgrades, log)
				}
			} else {
				if len(m.upgrades) != 1 || m.policy.RestartAllowed(missing, "app", m.clock()) {
					t.Fatal("discarded unresolved journal or retries", m.upgrades, log)
				}
				m.pruneImages(t.Context(), &log)
				if len(log) != 2 || !strings.Contains(log[1], "unresolved upgrade") {
					t.Fatal("prune lost image protection", log)
				}
			}
		})
	}
}
