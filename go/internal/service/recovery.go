package service

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/rcarmo/guerite/go/internal/docker"
	"github.com/rcarmo/guerite/go/internal/state"
)

func (m *Monitor) recover(ctx context.Context, log *[]string) {
	if len(m.upgrades) == 0 || m.settings.DryRun {
		return
	}
	notify := m.wants("restart")
	m.recoverOrphans(ctx, log, notify)
	for _, id := range keys(m.upgrades) {
		record := m.upgrades[id]
		if record.Status != "in-progress" || record.StartedAt == nil || m.clock().Sub(*record.StartedAt) <= seconds(m.settings.UpgradeStallTimeoutSeconds) {
			continue
		}
		name := state.ResolveStalledRecoveryBase(id, record.BaseName, nil)
		if live, err := m.docker.Inspect(ctx, id); err == nil {
			name = state.ResolveStalledRecoveryBase(id, record.BaseName, &live.Name)
			if live.ID != id || !m.matchesContainerFilters(live, name) {
				continue
			}
		}
		if !m.matchesNameFilters(name) {
			continue
		}
		ok := m.stalled(ctx, name, id, record, log, notify)
		record.Status = "failed"
		if err := m.track(id, record); err != nil {
			slog.Warn("Could not record stalled upgrade", "error", err)
		}
		if ok {
			m.updateLog(log, notify, "Rolled back stalled upgrade for %s", name)
			m.policy.ClearRestartFailure(id, name)
			delete(m.upgrades, id)
		} else {
			m.updateLog(log, notify, "Stalled upgrade for %s could not be rolled back; manual intervention required", name)
		}
	}
}

func (m *Monitor) recoverOrphans(ctx context.Context, log *[]string, notify bool) {
	rows, err := m.docker.List(ctx, true, "")
	if err != nil {
		return
	}
	names := map[string]bool{}
	old := map[string]int{}
	replacement := map[string]int{}
	for _, c := range rows {
		names[c.Name] = true
		if p := state.ParseRecoveryName(c.Name); p != nil {
			switch p.Kind {
			case state.RecoveryOld:
				old[p.BaseName]++
			case state.RecoveryNew:
				replacement[p.BaseName]++
			}
		}
	}
	for _, c := range rows {
		p := state.ParseRecoveryName(c.Name)
		if p == nil || names[p.BaseName] {
			continue
		}
		eligible := p.Kind == state.RecoveryOld && old[p.BaseName] == 1 && c.Running() || p.Kind == state.RecoveryNew && old[p.BaseName] == 0 && replacement[p.BaseName] == 1
		if eligible && m.promote(ctx, c, p.BaseName, string(p.Kind), log, notify) {
			names[p.BaseName] = true
		}
	}
}

func (m *Monitor) stalled(ctx context.Context, name, oldID string, record state.UpgradeState, log *[]string, notify bool) bool {
	rows, err := m.docker.List(ctx, true, "")
	if err != nil || name == "" || !m.matchesNameFilters(name) {
		return false
	}
	var old, newRows []docker.Container
	var canonical docker.Container
	for _, c := range rows {
		if c.Name == name {
			canonical = c
			continue
		}
		if p := state.ParseRecoveryName(c.Name); p != nil && p.BaseName == name {
			switch p.Kind {
			case state.RecoveryOld:
				old = append(old, c)
			case state.RecoveryNew:
				newRows = append(newRows, c)
			}
		}
	}
	if len(old) > 1 || len(newRows) > 1 {
		return false
	}
	if canonical.ID != "" && !m.matchesContainerFilters(canonical, name) {
		return false
	}
	if len(old) == 0 && len(newRows) == 0 {
		return canonical.ID != "" || m.settings.Scope == nil
	}
	if len(old) > 0 {
		if old[0].ID != oldID || noRestart(old[0], m.settings) {
			return false
		}
		live, err := m.prove(ctx, oldID, old[0].Name)
		if err != nil || !m.matchesContainerFilters(live, name) || noRestart(live, m.settings) || record.OriginalImageID != "" && live.ImageID != record.OriginalImageID {
			return false
		}
	}
	if len(old) == 0 && canonical.ID == "" {
		c := newRows[0]
		return (record.TargetImageID == "" || c.ImageID == record.TargetImageID) && m.promote(ctx, c, name, "new", log, notify)
	}
	if canonical.ID != "" {
		live, err := m.docker.Inspect(ctx, name)
		if err != nil || live.ID != canonical.ID || live.Name != name || !live.Running() || !m.matchesContainerFilters(live, name) {
			return false
		}
	}
	for _, c := range newRows {
		live, err := m.prove(ctx, c.ID, c.Name)
		if err != nil || !m.matchesContainerFilters(live, name) || noRestart(live, m.settings) || record.TargetImageID != "" && live.ImageID != record.TargetImageID || m.docker.Remove(ctx, c.ID, true) != nil {
			return false
		}
	}
	return len(old) == 0 || canonical.ID != "" || m.promote(ctx, old[0], name, "old", log, notify)
}

func (m *Monitor) promote(ctx context.Context, c docker.Container, name, kind string, log *[]string, notify bool) bool {
	if !m.matchesContainerFilters(c, name) || noRestart(c, m.settings) {
		return false
	}
	live, err := m.prove(ctx, c.ID, c.Name)
	if err != nil || !m.matchesContainerFilters(live, name) || live.ImageID == "" || live.ImageID != c.ImageID || noRestart(live, m.settings) {
		return false
	}
	if _, err := m.docker.Inspect(ctx, name); !docker.NotFound(err) {
		return false
	}
	if err := m.docker.Rename(ctx, c.ID, name); err != nil {
		return false
	}
	if err := m.docker.Start(ctx, c.ID); err != nil {
		slog.Warn("Promoted container but start failed", "name", name, "error", err)
		return false
	}
	m.updateLog(log, notify, "Promoted %s container %s to %s", kind, c.Name, name)
	return true
}

func (m *Monitor) checkManual(ctx context.Context, log *[]string) {
	for _, id := range keys(m.upgrades) {
		record := m.upgrades[id]
		if record.Status != "failed" || m.warned[id] {
			continue
		}
		name := state.ResolveManualRecoveryBase(id, record.BaseName, "")
		if c, err := m.docker.Inspect(ctx, id); err == nil && c.ID == id {
			name = state.ResolveManualRecoveryBase(id, record.BaseName, c.Name)
		}
		original, target := record.OriginalImageID, record.TargetImageID
		if original == "" {
			original = "unknown"
		}
		if target == "" {
			target = "unknown"
		}
		message := fmt.Sprintf("Upgrade failed for %s; manual intervention may be required. Original: %s, Target: %s", name, original, target)
		slog.Warn(message)
		m.updateLog(log, m.wants("restart"), "%s", message)
		m.warned[id] = true
		// Absence of the old container is not proof the upgrade is safe to
		// forget. Keep image protection until reconcile sees a replacement.
	}
}

func (m *Monitor) reconcile(ctx context.Context, known map[string]docker.Container, log *[]string) {
	for _, id := range keys(m.upgrades) {
		record := m.upgrades[id]
		if record.Status != "failed" {
			continue
		}
		c, err := m.docker.Inspect(ctx, id)
		if err == nil && c.ID != id {
			continue
		}
		if err != nil {
			if !docker.NotFound(err) {
				continue
			}
			current := known[record.BaseName]
			if current.ID == "" || current.Name == "" || current.Name != record.BaseName {
				continue
			}
			c, err = m.docker.Inspect(ctx, record.BaseName)
			if err != nil || c.ID != current.ID || c.Name != current.Name || !c.Running() {
				continue
			}
		}
		if c.ID == "" || c.Name == "" || base(c) != c.Name || !m.matchesContainerFilters(c, c.Name) {
			continue
		}
		if record.BaseName == "" {
			record.BaseName = base(c)
			if err := m.track(id, record); err != nil {
				slog.Warn("Could not backfill upgrade name", "error", err)
			}
		}
		image := m.image(ctx, c).String("Id")
		if image == "" || !state.ManualUpgradeResolved(&image, record.OriginalImageID, record.TargetImageID) {
			continue
		}
		name := state.ResolveManualRecoveryBase(id, record.BaseName, c.Name)
		m.updateLog(log, m.wants("restart"), "Detected manual upgrade for %s; clearing failed upgrade state", name)
		delete(m.upgrades, id)
		delete(m.warned, id)
		m.policy.ClearRestartFailure(id, c.ID, name)
	}
}

func (m *Monitor) pruneImages(ctx context.Context, log *[]string) {
	if m.settings.DryRun {
		return
	}
	notify := m.wants("prune")
	// The daemon prunes globally and cannot exclude an image named only in
	// our journal. Hold while an upgrade may still need either image.
	for _, id := range keys(m.upgrades) {
		record := m.upgrades[id]
		if record.Status == "failed" || record.Status == "in-progress" {
			name := state.ResolveManualRecoveryBase(id, record.BaseName, "")
			m.updateLog(log, notify, "Skipping prune while unresolved upgrade for %s may need its images", name)
			return
		}
	}
	rows, err := m.docker.List(ctx, true, "")
	if err != nil {
		m.updateLog(log, notify, "Skipping prune; could not list containers: %v", err)
		return
	}
	byName := map[string]docker.Container{}
	for _, c := range rows {
		byName[c.Name] = c
	}
	protected := map[string]bool{}
	unproven := false
	for _, c := range rows {
		if !strings.Contains(c.Name, "-guerite-old-") && !strings.Contains(c.Name, "-guerite-new-") && !strings.Contains(c.Name, "-guerite-failed-") {
			continue
		}
		p := state.ParseRecoveryName(c.Name)
		created, parseErr := time.Parse(time.RFC3339Nano, c.Data.String("Created"))
		if p != nil && m.matchesContainerFilters(c, p.BaseName) && parseErr == nil && m.clock().Sub(created) >= seconds(m.settings.RollbackGraceSeconds) && !noRestart(c, m.settings) {
			canonical := byName[p.BaseName]
			if canonical.ID != "" && canonical.ID != c.ID {
				// Confirm live temp and canonical identities just before removal.
				temp, tempErr := m.prove(ctx, c.ID, c.Name)
				current, currentErr := m.docker.Inspect(ctx, p.BaseName)
				_, tempStateKnown := temp.Data.Object("State")["Running"].(bool)
				if tempErr == nil && tempStateKnown && temp.ImageID != "" && temp.ImageID == c.ImageID && currentErr == nil && current.ID == canonical.ID && current.Name == p.BaseName && current.Running() && m.matchesContainerFilters(temp, p.BaseName) && m.matchesContainerFilters(current, p.BaseName) && !noRestart(temp, m.settings) && m.docker.Remove(ctx, c.ID, true) == nil {
					running := ""
					if temp.Running() {
						running = "running "
					}
					m.updateLog(log, notify, "Removed stale %srollback container %s", running, c.Name)
					continue
				}
			}
		}
		if id := m.image(ctx, c).String("Id"); id != "" {
			protected[id] = true
		} else {
			unproven = true
		}
	}
	if len(protected) > 0 || unproven {
		var short []string
		for id := range protected {
			short = append(short, state.ShortContainerID(id))
		}
		if unproven {
			short = append(short, "unknown")
		}
		sort.Strings(short)
		m.updateLog(log, notify, "Skipping prune while rollback containers exist; protected images: %s", strings.Join(short, ", "))
		return
	}
	result, err := m.docker.PruneImages(ctx, m.settings.PruneTimeoutSeconds)
	if err != nil {
		m.updateLog(log, notify, "Image prune failed: %v", err)
		return
	}
	message := "Pruned images"
	if n, ok := result["SpaceReclaimed"].(json.Number); ok {
		if bytes, err := n.Float64(); err == nil {
			unit, divisor := "MB", float64(1<<20)
			if bytes >= 1<<30 {
				unit, divisor = "GB", 1<<30
			}
			message += fmt.Sprintf("; reclaimed %.2f %s", bytes/divisor, unit)
		}
	}
	m.updateLog(log, notify, "%s", message)
	var labels []string
	if entries, ok := result["ImagesDeleted"].([]any); ok {
		for _, entry := range entries {
			label, _ := entry.(string)
			if label == "" {
				o := docker.AsObject(entry)
				label = o.String("Untagged")
				if label == "" {
					label = o.String("Deleted")
				}
			}
			if label != "" {
				labels = append(labels, label)
			}
		}
	}
	if len(labels) > 0 {
		n := min(5, len(labels))
		message = "Pruned entries:\n" + strings.Join(labels[:n], "\n")
		if n < len(labels) {
			message += fmt.Sprintf("\n(+%d more)", len(labels)-n)
		}
		m.updateLog(log, notify, "%s", message)
	}
}
