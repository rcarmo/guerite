package service

import (
	"fmt"
	"testing"

	"github.com/rcarmo/guerite/internal/docker"
)

func TestDetectionHistoryBoundedUnderChurn(t *testing.T) {
	m, err := New(fixtureSettings(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	const live = 16
	containers := make([]docker.Container, live)
	for i := range containers {
		containers[i].Name = fmt.Sprintf("service-%d", i)
	}
	for scan := range 1500 {
		for i := range containers {
			containers[i].ID = fmt.Sprintf("%06d-%02d", scan, i)
		}
		m.scan(t.Context(), scanAt, containers)
	}
	snapshot, err := m.store.Load()
	if err != nil || len(snapshot.Known.IDs) != live || len(snapshot.Known.Names) != live {
		t.Fatalf("unexpected persisted history: IDs=%d names=%d err=%v", len(snapshot.Known.IDs), len(snapshot.Known.Names), err)
	}
	m.knownDirty = false
	m.trackDetected(containers)
	if m.knownDirty {
		t.Fatal("unchanged inventory triggers a redundant write")
	}
	for i := range 2 * maxRememberedNames {
		name := fmt.Sprintf("temporary-%d", i)
		m.trackDetected([]docker.Container{{ID: name, Name: name}})
	}
	if len(m.knownNames) > maxRememberedNames || len(m.pending) != 0 {
		t.Fatal("name history grew past the limit or detection queued with alerting disabled")
	}
}

func BenchmarkTrackStableInventory(b *testing.B) {
	containers := []docker.Container{{ID: "id", Name: "workload"}}
	m := Monitor{knownIDs: map[string]bool{}, knownNames: map[string]bool{}}
	m.trackDetected(containers)
	b.ReportAllocs()
	for b.Loop() {
		m.trackDetected(containers)
	}
}
