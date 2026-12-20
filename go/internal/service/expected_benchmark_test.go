package service

import (
	"testing"

	"github.com/rcarmo/guerite/go/internal/config"
	"github.com/rcarmo/guerite/go/internal/docker"
	"github.com/rcarmo/guerite/go/internal/state"
)

func BenchmarkMergeExpectedTargets(b *testing.B) {
	cfg := config.DefaultExpectedContainersConfig()
	cfg.Targets = []config.ExpectedContainer{{Name: "memento"}, {Name: "cache"}}
	journal := state.NewExpectedJournal()
	journal.Targets["retained"] = state.ExpectedTargetState{LabelNotify: boolPointer(true)}
	containers := []docker.Container{
		{ID: "memento-id", Name: "memento", Data: docker.Object{"Config": docker.Object{"Labels": map[string]any{}}}},
		{ID: "worker-id", Name: "worker", Data: docker.Object{"Config": docker.Object{"Labels": map[string]any{config.ExpectedNotifyLabel: "true"}}}},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if targets := mergeExpectedTargets(cfg, journal, containers); len(targets) != 4 {
			b.Fatalf("targets=%d", len(targets))
		}
	}
}

func BenchmarkCloneExpectedJournal(b *testing.B) {
	journal := state.NewExpectedJournal()
	for _, name := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
		at := int64(1)
		journal.Targets[name] = state.ExpectedTargetState{Condition: state.ExpectedStopped, OutageStartedAt: &at, AlertClaimed: true}
	}
	journal.PendingNotifications = append(journal.PendingNotifications, state.ExpectedNotice{ID: "a:outage:1"})
	journal.NotificationProgress["a:outage:1"] = state.ExpectedDeliveryProgress{Pushover: true}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if clone := cloneExpectedJournal(journal); len(clone.Targets) != len(journal.Targets) {
			b.Fatal("clone lost targets")
		}
	}
}
