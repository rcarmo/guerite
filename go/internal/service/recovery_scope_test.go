package service

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/rcarmo/guerite/go/internal/docker"
	"github.com/rcarmo/guerite/go/internal/state"
)

func TestOrphanRecoveryRespectsContainerFilters(t *testing.T) {
	for _, reason := range []string{"foreign scope", "excluded base", "not included"} {
		t.Run(reason, func(t *testing.T) {
			s := fixtureSettings(t)
			scope := "team-a"
			s.Scope = &scope
			labels := map[string]string{s.ScopeLabel: scope}
			switch reason {
			case "foreign scope":
				labels[s.ScopeLabel] = "team-b"
			case "excluded base":
				s.ExcludeContainers = []string{"app"}
			case "not included":
				s.IncludeContainers = []string{"other"}
			}
			server := mockEngine(t, func(w http.ResponseWriter, r *http.Request, path string) {
				if r.Method != "GET" {
					t.Errorf("recovery mutated out-of-scope container: %s %s", r.Method, path)
					http.NotFound(w, r)
					return
				}
				switch path {
				case "/containers/json":
					_ = json.NewEncoder(w).Encode([]docker.Object{{"Id": "abc12345"}})
				case "/containers/abc12345/json":
					_ = json.NewEncoder(w).Encode(inspectJSON("abc12345", "app-guerite-old-abc12345", oldImage, true, labels))
				case "/containers/app/json":
					http.NotFound(w, r)
				default:
					t.Errorf("unexpected request %s", path)
					http.NotFound(w, r)
				}
			})
			m := fixtureMonitor(t, s, server)
			m.upgrades["prior-upgrade"] = state.UpgradeState{Status: "completed"}
			var log []string
			m.recover(t.Context(), &log)
		})
	}
}

func TestStalledRollbackDoesNotRemoveForeignReplacement(t *testing.T) {
	s := fixtureSettings(t)
	scope := "team-a"
	s.Scope = &scope
	server := mockEngine(t, func(w http.ResponseWriter, r *http.Request, path string) {
		if r.Method != "GET" {
			t.Errorf("rollback mutated foreign replacement: %s %s", r.Method, path)
			http.NotFound(w, r)
			return
		}
		var obj any
		switch path {
		case "/containers/json":
			obj = []docker.Object{{"Id": "old"}, {"Id": "new"}}
		case "/containers/old/json":
			obj = inspectJSON("old", "app-guerite-old-abc12345", oldImage, false, map[string]string{s.ScopeLabel: scope})
		case "/containers/new/json":
			obj = inspectJSON("new", "app-guerite-new-abc12345", newImage, false, map[string]string{s.ScopeLabel: "team-b"})
		default:
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(obj)
	})
	m := fixtureMonitor(t, s, server)
	var log []string
	if m.stalled(t.Context(), "app", "old", state.UpgradeState{OriginalImageID: oldImage, TargetImageID: newImage}, &log, false) {
		t.Fatal("claimed successful rollback across scope boundary")
	}
}
