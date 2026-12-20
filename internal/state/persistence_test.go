package state

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
)

func storeFixture(t *testing.T) StateStore {
	t.Helper()
	return StateStore{Paths: StatePathsFromPrimary(filepath.Join(t.TempDir(), "state.json"))}
}

func putFixture(t *testing.T, path, value string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(value), 0600); err != nil {
		t.Fatal(err)
	}
}

func getFixture(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(data))
}

func TestLegacyPersistenceContract(t *testing.T) {
	s := storeFixture(t)
	for name, path := range map[string]string{"legacy_state.json": s.Paths.HealthBackoff, "legacy_state_known.json": s.Paths.KnownContainers, "legacy_state_upgrade.json": s.Paths.Upgrades} {
		data, err := os.ReadFile("testdata/" + name)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.Load()
	if err != nil {
		t.Fatal(err)
	}
	when := time.Date(2026, 1, 1, 23, 34, 5, 123456000, time.UTC)
	if !got.HealthBackoff["a"].Equal(when) || !reflect.DeepEqual(got.Known, KnownContainers{IDs: []string{"a", "b"}, Names: []string{"web"}}) {
		t.Fatalf("Go read Python state: %+v", got)
	}
	upgrade := got.Upgrades["a"]
	if upgrade.Status != "in-progress" || upgrade.BaseName != "web" || upgrade.OriginalImageID != "image:old" || upgrade.TargetImageID != "image:new" || upgrade.StartedAt == nil || !upgrade.StartedAt.Equal(when) {
		t.Fatalf("Go read Python's upgrade: %+v", upgrade)
	}
	snapshot := Snapshot{
		HealthBackoff: map[string]time.Time{"b": when},
		Known:         KnownContainers{IDs: []string{"b", "b"}, Names: []string{"web"}},
		Upgrades:      map[string]UpgradeState{"b": {Status: "failed", BaseName: "web", StartedAt: &when}},
	}
	if err := s.SaveAll(snapshot); err != nil {
		t.Fatal(err)
	}
	iso := "2026-01-01T23:34:05.123456+00:00"
	for path, want := range map[string]string{
		s.Paths.HealthBackoff:   `{"b":"` + iso + `"}`,
		s.Paths.KnownContainers: `{"container_ids":["b"],"container_names":["web"]}`,
	} {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var got, w any
		if err = json.Unmarshal(data, &got); err != nil {
			t.Fatal(err)
		}
		if err = json.Unmarshal([]byte(want), &w); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, w) {
			t.Fatalf("%s: got %s want %s", path, data, want)
		}
	}
	raw, err := os.ReadFile(s.Paths.Upgrades)
	if err != nil {
		t.Fatal(err)
	}
	var upgrades map[string]map[string]any
	if err = json.Unmarshal(raw, &upgrades); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"status": "failed", "base_name": "web", "started_at": iso}
	if len(upgrades) != 1 || !reflect.DeepEqual(upgrades["b"], want) {
		t.Fatalf("upgrade wire format: %s", raw)
	}
}

func TestStateLoadKeepsValidSiblingsAndEntries(t *testing.T) {
	s := storeFixture(t)
	putFixture(t, s.Paths.HealthBackoff, `{"ok":"2026-01-01T00:00:00+00:00","naive":"2026-01-01T00:00:00","bad":7,"leap":"2026-01-01T00:00:60Z"}`)
	putFixture(t, s.Paths.KnownContainers, `{"container_ids":["id",null,"id",7],"container_names":[]}`)
	putFixture(t, s.Paths.Upgrades, `{"missing":{"STATUS":"failed","started_at":false},"bad-object":[],"bad-status":{"status":null},"bad-time":{"started_at":"2026-01-01T00:00:00"},"valid":{"status":"failed","original_image_id":null}}`)
	got, err := s.Load()
	if err == nil || !strings.Contains(err.Error(), "ignored 3 invalid entries") || !strings.Contains(err.Error(), "ignored 2 invalid entries") {
		t.Fatalf("missing diagnostics: %v", err)
	}
	if len(got.HealthBackoff) != 1 || got.HealthBackoff["ok"].IsZero() || !reflect.DeepEqual(got.Known.IDs, []string{"id"}) {
		t.Fatalf("discarded valid health/known state: %+v", got)
	}
	if len(got.Upgrades) != 2 || got.Upgrades["missing"].Status != "unknown" || got.Upgrades["valid"].Status != "failed" {
		t.Fatalf("wrong upgrade state: %+v", got.Upgrades)
	}
	putFixture(t, s.Paths.HealthBackoff, "[")
	got, err = s.Load()
	if err == nil || len(got.HealthBackoff) != 0 || got.Upgrades["valid"].Status != "failed" {
		t.Fatalf("malformed file hid other files: %+v / %v", got, err)
	}
}

func TestStateSavePreservesAbsentHealthAndClearsExisting(t *testing.T) {
	s := storeFixture(t)
	if _, err := s.Load(); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveUpgrades(map[string]UpgradeState{"a": {Status: "in-progress"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(s.Paths.KnownContainers); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("journal-only write touched known containers: %v", err)
	}
	if err := s.SaveAll(Snapshot{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(s.Paths.HealthBackoff); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("empty flush should not create a primary: %v", err)
	}
	putFixture(t, s.Paths.HealthBackoff, `{"old":"2026-01-01T00:00:00Z"}`)
	if err := s.SaveAll(Snapshot{}); err != nil {
		t.Fatal(err)
	}
	if got := getFixture(t, s.Paths.HealthBackoff); got != `{}` {
		t.Fatalf("stale state not cleared: %s", got)
	}
	for _, path := range []string{s.Paths.HealthBackoff, s.Paths.KnownContainers, s.Paths.Upgrades} {
		info, err := os.Lstat(path)
		if err != nil {
			t.Fatal(err)
		}
		if runtime.GOOS != "windows" && info.Mode().Perm() != 0600 {
			t.Fatalf("%s is not private: %o", path, info.Mode().Perm())
		}
	}
}

func TestStateAliasesAreRefusedBeforeJournalIO(t *testing.T) {
	s := storeFixture(t)
	putFixture(t, s.Paths.HealthBackoff, `{"old":"2026-01-01T00:00:00Z"}`)
	if err := os.Link(s.Paths.HealthBackoff, s.Paths.Upgrades); err != nil {
		t.Skipf("hard links unavailable: %v", err)
	}
	if got, err := s.Load(); err == nil || len(got.HealthBackoff) != 0 {
		t.Fatalf("aliased state was read: %+v / %v", got, err)
	}
	if err := s.SaveUpgrades(nil); err == nil {
		t.Fatal("an aliased journal was accepted")
	}
	if got := getFixture(t, s.Paths.HealthBackoff); !strings.Contains(got, `"old"`) {
		t.Fatalf("original bytes changed: %s", got)
	}
	if err := s.SaveAll(Snapshot{}); err == nil {
		t.Fatal("aliased file set was replaced")
	}
	if _, err := os.Stat(s.Paths.KnownContainers); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("alias preflight allowed unrelated writes: %v", err)
	}
}

func TestStateStoreRefusesSymlinkTarget(t *testing.T) {
	s := storeFixture(t)
	target := filepath.Join(t.TempDir(), "other.json")
	putFixture(t, target, `{"other":"2026-01-01T00:00:00Z"}`)
	if err := os.Symlink(target, s.Paths.Upgrades); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if err := s.SaveUpgrades(nil); err == nil || !strings.Contains(err.Error(), "symbolic link") {
		t.Fatalf("symlink not rejected: %v", err)
	}
	if got := getFixture(t, target); !strings.Contains(got, `"other"`) {
		t.Fatalf("target was modified: %s", got)
	}
}

func TestStateWritesContinueAfterIndependentFailure(t *testing.T) {
	s := storeFixture(t)
	putFixture(t, s.Paths.HealthBackoff, `{"old":"2026-01-01T00:00:00Z"}`)
	err := s.SaveAll(Snapshot{
		HealthBackoff: map[string]time.Time{"invalid": time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)},
		Known:         KnownContainers{IDs: []string{"b"}},
		Upgrades:      map[string]UpgradeState{"b": {Status: "failed"}},
	})
	if err == nil || !strings.Contains(err.Error(), "out of Python's range") {
		t.Fatalf("rejected state was not reported: %v", err)
	}
	got, err := s.Load()
	if err != nil || len(got.HealthBackoff) != 1 || got.HealthBackoff["old"].IsZero() || got.Upgrades["b"].Status != "failed" || !reflect.DeepEqual(got.Known.IDs, []string{"b"}) {
		t.Fatalf("failed save changed the original or prevented sibling saves: %+v / %v", got, err)
	}
}

func TestAtomicStateWriteFailureDoesNotReplaceDestination(t *testing.T) {
	s := storeFixture(t)
	putFixture(t, s.Paths.Upgrades, `{"old":{}}`)
	if err := replaceStateJSON(s.Paths.Upgrades, make(chan struct{})); err == nil {
		t.Fatal("encoder failure was ignored")
	}
	if got := getFixture(t, s.Paths.Upgrades); got != `{"old":{}}` {
		t.Fatalf("encoder failure changed destination: %s", got)
	}
	files, err := os.ReadDir(filepath.Dir(s.Paths.Upgrades))
	if err != nil || len(files) != 1 {
		t.Fatalf("temporary file leaked: %v / %v", files, err)
	}
}

func TestExplicitHealthSaveDoesNotFlushSiblings(t *testing.T) {
	s := storeFixture(t)
	if err := s.SaveHealth(nil); err != nil {
		t.Fatal(err)
	}
	if got := getFixture(t, s.Paths.HealthBackoff); got != `{}` {
		t.Fatalf("explicit empty health save: %s", got)
	}
	for _, sibling := range []string{s.Paths.KnownContainers, s.Paths.Upgrades} {
		if _, err := os.Stat(sibling); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("explicit health save touched %s: %v", sibling, err)
		}
	}
}
