package state

import (
	"os"
	"path/filepath"
	"testing"
)

func TestExpectedStatePathDerivation(t *testing.T) {
	for _, tc := range []struct{ input, want string }{
		{"state.json", "state_expected.json"},
		{"/tmp/.json", "/tmp/.json_expected.json"},
		{"/tmp/state", "/tmp/state_expected.json"},
		{"/tmp/archive.json/state.json", "/tmp/archive.json/state_expected.json"},
	} {
		got, err := ExpectedStatePathFromPrimary(tc.input)
		if err != nil || got != tc.want {
			t.Fatalf("%q => %q, %v; want %q", tc.input, got, err, tc.want)
		}
	}
}

func TestExpectedStateStoreRoundTripAndRestart(t *testing.T) {
	primary := filepath.Join(t.TempDir(), "state.json")
	store, err := NewExpectedStateStore(primary)
	if err != nil {
		t.Fatal(err)
	}
	missing, err := store.Load()
	if err != nil || missing.Version != ExpectedStateVersion || len(missing.Targets) != 0 {
		t.Fatalf("missing load: %+v, %v", missing, err)
	}
	journal := NewExpectedJournal()
	at := int64(42)
	journal.Targets["memento"] = ExpectedTargetState{Condition: ExpectedStopped, OutageStartedAt: &at, AlertClaimed: true}
	journal.PendingNotifications = append(journal.PendingNotifications, ExpectedNotice{ID: "memento:outage:42", Title: "down", Body: "stopped"})
	if err := store.Save(journal); err != nil {
		t.Fatal(err)
	}
	got, err := store.Load()
	if err != nil || got.Targets["memento"].Condition != ExpectedStopped || len(got.PendingNotifications) != 1 {
		t.Fatalf("round trip: %+v, %v", got, err)
	}
}

func TestExpectedStateStoreRejectsAliasesAndMalformedState(t *testing.T) {
	root := t.TempDir()
	primary := filepath.Join(root, "state.json")
	store, err := NewExpectedStateStore(primary)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(store.peers[0], []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(store.peers[0], store.Path); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Load(); err == nil {
		t.Fatal("hard-link alias accepted")
	}
	if err := os.Remove(store.Path); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(store.Path, []byte(`not-json`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Load(); err == nil {
		t.Fatal("malformed sidecar accepted")
	}
}

func TestExpectedStateStoreRejectsUnknownFieldsAndConditions(t *testing.T) {
	primary := filepath.Join(t.TempDir(), "state.json")
	store, err := NewExpectedStateStore(primary)
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{
		`{"version":1,"targets":{},"pending_notifications":[],"notification_progress":{},"unknown":true}`,
		`{"version":1,"targets":{"memento":{"condition":"invented"}},"pending_notifications":[],"notification_progress":{}}`,
	} {
		if err := os.WriteFile(store.Path, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := store.Load(); err == nil {
			t.Fatalf("accepted invalid journal %s", raw)
		}
	}
}
