package state

import (
	"path/filepath"
	"testing"
)

func BenchmarkExpectedStateStoreLoad(b *testing.B) {
	store, err := NewExpectedStateStore(filepath.Join(b.TempDir(), "state.json"))
	if err != nil {
		b.Fatal(err)
	}
	journal := NewExpectedJournal()
	for _, name := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
		at := int64(1)
		journal.Targets[name] = ExpectedTargetState{Condition: ExpectedStopped, OutageStartedAt: &at, AlertClaimed: true}
	}
	if err := store.Save(journal); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		loaded, err := store.Load()
		if err != nil || len(loaded.Targets) != len(journal.Targets) {
			b.Fatal(err)
		}
	}
}
