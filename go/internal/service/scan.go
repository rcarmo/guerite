// Package service runs one serial monitor loop. Events only request a scan;
// they never invoke container effects directly.
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/rcarmo/guerite/go/internal/config"
	"github.com/rcarmo/guerite/go/internal/docker"
	"github.com/rcarmo/guerite/go/internal/schedule"
	"github.com/rcarmo/guerite/go/internal/state"
)

type Metrics struct{ scans, skipped, scanned, updated, failed atomic.Int64 }

func (m *Metrics) Text() string {
	return fmt.Sprintf("guerite_scans_total %d\nguerite_scans_skipped %d\nguerite_containers_scanned %d\nguerite_containers_updated %d\nguerite_containers_failed %d\n", m.scans.Load(), m.skipped.Load(), m.scanned.Load(), m.updated.Load(), m.failed.Load())
}

type Monitor struct {
	settings                                                      config.Settings
	docker                                                        *docker.Client
	store                                                         state.StateStore
	policy                                                        state.MonitorState
	prune                                                         schedule.Prune
	metrics                                                       Metrics
	title                                                         string
	clock                                                         func() time.Time
	upgrades                                                      map[string]state.UpgradeState
	warned, backoffWarned, created, knownIDs, knownNames, pending map[string]bool
	knownInitialized                                              bool
	lastDetect                                                    time.Time
	expectedConfig                                                config.ExpectedContainersConfig
	expectedStore                                                 state.ExpectedStateStore
	expectedJournal                                               state.ExpectedJournal
	expectedDisabled                                              bool
	expectedNext                                                  time.Time
}

func New(settings config.Settings, engine *docker.Client) (*Monitor, error) {
	store := state.StateStore{Paths: state.StatePathsFromPrimary(settings.StateFile)}
	if err := store.Paths.ValidateDistinct(); err != nil {
		return nil, err
	}
	snapshot, err := store.Load()
	if err != nil {
		if snapshot.Upgrades == nil {
			return nil, err // unsafe paths fail before any state is loaded
		}
		slog.Warn("Some state could not be loaded", "error", err)
	}
	expectedConfig, err := config.ParseExpectedContainers(settings.ExpectedContainers)
	if err != nil {
		return nil, err
	}
	expectedStore, expectedStoreErr := state.NewExpectedStateStore(settings.StateFile)
	expectedDisabled := expectedStoreErr != nil
	expectedJournal := state.NewExpectedJournal()
	if !expectedDisabled {
		loaded, loadErr := expectedStore.Load()
		if loadErr != nil {
			expectedDisabled = true
			slog.Warn("Expected-container monitoring disabled", "error", loadErr)
		} else {
			expectedJournal = loaded
		}
	} else {
		slog.Warn("Expected-container monitoring disabled", "error", expectedStoreErr)
	}
	hostname, _ := os.Hostname()
	m := &Monitor{settings: settings, docker: engine, store: store, clock: func() time.Time { return time.Now().UTC() }, title: "Guerite on " + hostname,
		upgrades: snapshot.Upgrades, warned: map[string]bool{}, backoffWarned: map[string]bool{}, created: map[string]bool{}, knownIDs: set(snapshot.Known.IDs), knownNames: set(snapshot.Known.Names), pending: map[string]bool{},
		expectedConfig: expectedConfig, expectedStore: expectedStore, expectedJournal: expectedJournal, expectedDisabled: expectedDisabled}
	m.knownInitialized = len(m.knownIDs)+len(m.knownNames) > 0
	for id, until := range snapshot.HealthBackoff {
		m.policy.DeferHealth(id, until)
	}
	return m, nil
}

func set(items []string) map[string]bool {
	out := make(map[string]bool, len(items))
	for _, item := range items {
		out[item] = true
	}
	return out
}
func keys[V any](items map[string]V) []string {
	out := make([]string, 0, len(items))
	for key := range items {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}
func (m *Monitor) labels() []string {
	s := m.settings
	return []string{s.UpdateLabel, s.RestartLabel, s.RecreateLabel, s.HealthLabel}
}
func (m *Monitor) selectContainers(ctx context.Context) []docker.Container {
	var selected []docker.Container
	idx := map[string]int{}
	for _, label := range m.labels() {
		if label == "" {
			continue
		}
		rows, err := m.docker.List(ctx, false, label)
		if err != nil {
			slog.Warn("Could not list monitored containers", "label", label, "error", err)
			continue
		}
		for _, c := range rows {
			if _, found := c.Labels()[label]; !found {
				continue
			}
			if i, ok := idx[c.ID]; ok {
				selected[i] = c
			} else {
				idx[c.ID] = len(selected)
				selected = append(selected, c)
			}
		}
	}
	return slices.DeleteFunc(selected, func(c docker.Container) bool {
		return !m.matchesContainerFilters(c, c.Name)
	})
}

// Recovery supplies the logical original name, not a transient -guerite-old
// or -guerite-new name. Scope still comes from the actual container labels.
func (m *Monitor) matchesContainerFilters(c docker.Container, name string) bool {
	s := m.settings
	scope, hasScope := c.Labels()[s.ScopeLabel]
	if s.Scope != nil && (!hasScope || scope != *s.Scope) {
		return false
	}
	return m.matchesNameFilters(name)
}

func (m *Monitor) matchesNameFilters(name string) bool {
	s := m.settings
	return (len(s.IncludeContainers) == 0 || slices.Contains(s.IncludeContainers, name)) && !slices.Contains(s.ExcludeContainers, name)
}

func base(c docker.Container) string { return state.StripRecoverySuffix(c.Name) }
func project(c docker.Container) string {
	value, ok := c.Labels()["com.docker.compose.project"]
	if !ok {
		return ""
	}
	return ":" + value
}
func dependencies(c docker.Container, label string) map[string]bool {
	result := map[string]bool{}
	for _, value := range strings.Split(c.Labels()[label], ",") {
		if dep := strings.TrimSpace(value); dep != "" {
			result[state.StripRecoverySuffix(dep)] = true
		}
	}
	for _, value := range c.Data.Object("HostConfig").Strings("Links") {
		dep, _, _ := strings.Cut(value, ":")
		if dep = strings.TrimLeft(dep, "/"); dep != "" {
			result[state.StripRecoverySuffix(dep)] = true
		}
	}
	return result
}

func ordered(containers []docker.Container, label string) []docker.Container {
	groups := map[string][]docker.Container{}
	var projects []string
	for _, c := range containers {
		p := project(c)
		if _, seen := groups[p]; !seen {
			projects = append(projects, p)
		}
		groups[p] = append(groups[p], c)
	}
	out := make([]docker.Container, 0, len(containers))
	for _, p := range projects {
		group := groups[p]
		byName := map[string]docker.Container{}
		for _, c := range group {
			byName[base(c)] = c
		}
		names := keys(byName)
		done := map[string]bool{}
		var sorted []docker.Container
		for len(done) < len(names) {
			before := len(done)
			for _, name := range names {
				if done[name] {
					continue
				}
				ready := true
				for dep := range dependencies(byName[name], label) {
					if _, exists := byName[dep]; exists && !done[dep] {
						ready = false
						break
					}
				}
				if ready {
					sorted = append(sorted, byName[name])
					done[name] = true
				}
			}
			if before == len(done) {
				sorted = sorted[:0]
				for _, name := range names {
					sorted = append(sorted, byName[name])
				}
				break
			}
		}
		out = append(out, sorted...)
	}
	return out
}

func (m *Monitor) entries(containers []docker.Container) []schedule.Entry {
	var entries []schedule.Entry
	for _, c := range containers {
		labels := c.Labels()
		for _, key := range m.labels() {
			if expr, ok := labels[key]; ok {
				entries = append(entries, schedule.Entry{Name: c.Name, Label: key, Expression: expr})
			}
		}
	}
	return entries
}

func (m *Monitor) wants(event string) bool { return slices.Contains(m.settings.Notifications, event) }
func (m *Monitor) updateLog(log *[]string, enabled bool, format string, args ...any) {
	if enabled {
		*log = append(*log, fmt.Sprintf(format, args...))
	}
}

func (m *Monitor) scan(ctx context.Context, now time.Time, containers []docker.Container) {
	m.metrics.scans.Add(1)
	due, err := m.prune.Due(optional(m.settings.PruneCron), now)
	if err != nil {
		slog.Warn("Invalid prune schedule", "error", err)
	}
	containers = ordered(containers, m.settings.DependsLabel)
	for _, c := range containers {
		if !m.knownIDs[c.ID] && !m.knownNames[c.Name] && m.knownInitialized && !m.created[c.ID] {
			m.pending[c.Name] = true
		}
		m.knownIDs[c.ID] = true
		m.knownNames[c.Name] = true
		delete(m.created, c.ID)
	}
	m.knownInitialized = true
	var log []string
	m.recover(ctx, &log)
	m.checkManual(ctx, &log)
	m.metrics.scanned.Add(int64(len(containers)))
	if len(containers) == 0 {
		m.metrics.skipped.Add(1)
	}
	byName := map[string]docker.Container{}
	for _, c := range containers {
		byName[base(c)] = c
	}
	m.reconcile(ctx, byName, &log)
	rolling := map[string]bool{}
	for _, c := range containers {
		if ctx.Err() != nil {
			break
		}
		if m.settings.RollingRestart && rolling[project(c)] {
			continue
		}
		blocked := false
		for dep := range dependencies(c, m.settings.DependsLabel) {
			if d, ok := byName[dep]; ok && (!d.Running() || unhealthy(d)) {
				blocked = true
				break
			}
		}
		if !blocked && m.act(ctx, c, now, &log) {
			rolling[project(c)] = true
		}
	}
	if due && ctx.Err() == nil {
		m.pruneImages(ctx, &log)
	}
	if len(log) > 0 {
		m.notify(ctx, strings.Join(log, "\n"), false)
	}
	if len(m.pending) > 0 && m.wants("detect") && (m.lastDetect.IsZero() || now.Sub(m.lastDetect) >= time.Minute) {
		m.notify(ctx, "New monitored containers: "+strings.Join(keys(m.pending), ", "), false)
		clear(m.pending)
		m.lastDetect = now
	}
	if err := errors.Join(m.store.SaveUpgrades(m.upgrades), m.store.SaveKnown(state.KnownContainers{IDs: keys(m.knownIDs), Names: keys(m.knownNames)})); err != nil {
		slog.Warn("Could not persist monitor state", "error", err)
	}
}

func unhealthy(c docker.Container) bool {
	status := c.Health()
	return status != "" && status != "healthy" && status != "starting"
}
func enabled(labels map[string]string, key string, fallback bool) bool {
	if key != "" {
		switch strings.ToLower(strings.TrimSpace(labels[key])) {
		case "true", "yes", "on", "1":
			return true
		case "false", "no", "off", "0":
			return false
		}
	}
	return fallback
}
func noRestart(c docker.Container, s config.Settings) bool {
	labels := c.Labels()
	return enabled(labels, s.NoRestartLabel, s.NoRestart) || enabled(labels, s.MonitorOnlyLabel, s.MonitorOnly)
}
func optional(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}
func seconds(n int64) time.Duration {
	const maxSeconds = int64((1<<63 - 1) / time.Second)
	return time.Duration(min(max(n, -maxSeconds), maxSeconds)) * time.Second
}

func (m *Monitor) image(ctx context.Context, c docker.Container) docker.Object {
	if c.ImageID == "" {
		return nil
	}
	image, err := m.docker.Image(ctx, strings.TrimPrefix(c.ImageID, "sha256:"))
	if err != nil {
		return nil
	}
	return image
}
func (m *Monitor) reference(ctx context.Context, c docker.Container) string {
	for _, tag := range m.image(ctx, c).Strings("RepoTags") {
		if tag != "" && tag != "<none>:<none>" {
			return tag
		}
	}
	ref := c.Data.Object("Config").String("Image")
	if strings.HasPrefix(ref, "sha256:") {
		return ""
	}
	return ref
}

func (m *Monitor) act(ctx context.Context, c docker.Container, now time.Time, log *[]string) (updated bool) {
	s := m.settings
	name := base(c)
	labels := c.Labels()
	if name != c.Name || !m.policy.ActionAllowed(name, now, s.ActionCooldownSeconds) {
		return false
	}
	update, restart, recreate, health := schedule.Matches(labels[s.UpdateLabel], now), schedule.Matches(labels[s.RestartLabel], now), schedule.Matches(labels[s.RecreateLabel], now), schedule.Matches(labels[s.HealthLabel], now)
	if !update && !restart && !recreate && !health {
		_, hasUpdate := labels[s.UpdateLabel]
		_, hasRecreate := labels[s.RecreateLabel]
		switch m.policy.PendingRetryAction(c.ID, name, now, hasUpdate, hasRecreate) {
		case state.Update:
			update = true
		case state.Recreate:
			recreate = true
		}
	}
	if _, swarm := labels["com.docker.swarm.service.id"]; swarm && (update || recreate || health) {
		m.updateLog(log, m.wants("restart") || m.wants("recreate") || m.wants("update") || m.wants("health"), "Skipping swarm-managed container %s; secrets/configs not safely restorable", c.Name)
		return false
	}
	if health && len(c.Data.Object("Config").Object("Healthcheck")) == 0 {
		health = false
	}
	startedAt := c.Data.Object("State").String("StartedAt")
	started, err := time.Parse(time.RFC3339Nano, startedAt)
	if err != nil {
		started, err = time.Parse("2006-01-02T15:04:05", startedAt)
	}
	recent := health && err == nil && now.Sub(started) < seconds(s.HealthBackoffSeconds)
	bad := health && !recent && unhealthy(c)
	if !update && !restart && !recreate && !bad {
		return false
	}
	ref := m.reference(ctx, c)
	if ref == "" {
		return false
	}
	defer m.policy.ClearInFlight(name)
	m.hook(ctx, c, s.PreCheckLabel, "pre-check", "", log)
	if update && !enabled(labels, s.NoPullLabel, s.NoPull) {
		notify := m.wants("update")
		old := m.image(ctx, c).String("Id")
		pulled, err := m.docker.Pull(ctx, ref)
		if err != nil {
			m.updateLog(log, notify, "Failed to pull %s for %s", ref, c.Name)
			if notify {
				m.metrics.failed.Add(1)
			}
		} else if id := pulled.String("Id"); id != "" {
			current := m.image(ctx, c).String("Id")
			if current != "" && id != current {
				m.policy.MarkAction(name, now)
				m.updateLog(log, notify, "Found new %s image", ref)
				switch {
				case s.DryRun:
				case noRestart(c, s):
					m.updateLog(log, notify, "Update available for %s but no-restart enabled", c.Name)
				case !m.policy.RestartAllowed(c.ID, name, now):
					m.backoff(ctx, c, log, notify)
				default:
					if m.replace(ctx, c, ref, id, "update", notify, log) {
						if old != "" && old != id {
							if err := m.docker.RemoveImage(ctx, old); err != nil {
								m.updateLog(log, notify, "Failed to remove image (%s): %v", state.ShortContainerID(old), err)
							} else {
								m.updateLog(log, notify, "Removing image (%s)", state.ShortContainerID(old))
							}
						}
						m.metrics.updated.Add(1)
						return true
					}
					m.metrics.failed.Add(1)
				}
			}
		}
	}
	if recreate && !bad {
		if !m.policy.RestartAllowed(c.ID, name, now) {
			m.backoff(ctx, c, log, m.wants("restart") || m.wants("recreate") || m.wants("update") || m.wants("health"))
			return false
		}
		m.policy.MarkAction(name, now)
		if s.DryRun || noRestart(c, s) {
			return false
		}
		notify := m.wants("recreate")
		id := m.image(ctx, c).String("Id")
		m.updateLog(log, notify, "Recreating %s (scheduled recreate) (%s)", c.Name, ref)
		if m.replace(ctx, c, ref, id, "recreate", notify, log) {
			m.metrics.updated.Add(1)
			return true
		}
		m.metrics.failed.Add(1)
		return false
	}
	if bad && !m.policy.HealthAllowed(c.ID, now) || recent {
		return false
	}
	if restart && !bad {
		m.policy.MarkAction(name, now)
		if s.DryRun || noRestart(c, s) {
			return false
		}
		_ = m.image(ctx, c)
		if err := m.docker.Restart(ctx, c.ID); err != nil {
			m.updateLog(log, m.wants("restart"), "Failed to restart %s: %v", c.Name, err)
			m.metrics.failed.Add(1)
			m.failure(c, c.Name, "restart", err, m.wants("restart"), log)
			return false
		}
		m.policy.ClearRestartFailure(c.ID, c.Name)
		m.updateLog(log, m.wants("restart"), "Restarted %s (scheduled restart) (%s)", c.Name, ref)
		m.metrics.updated.Add(1)
		return true
	}
	if bad {
		notify := m.wants("health") || m.wants("health_check")
		if !m.policy.RestartAllowed(c.ID, name, now) {
			m.backoff(ctx, c, log, m.wants("restart") || m.wants("recreate") || m.wants("update") || m.wants("health"))
			return false
		}
		m.policy.MarkAction(name, now)
		if s.DryRun || noRestart(c, s) {
			return false
		}
		id := m.image(ctx, c).String("Id")
		if m.replace(ctx, c, ref, id, "health", notify, log) {
			m.policy.DeferHealth(c.ID, now.Add(seconds(s.HealthBackoffSeconds)))
			if err := m.store.SaveHealth(m.policy.HealthBackoff()); err != nil {
				slog.Warn("Could not persist health state", "error", err)
			}
			m.updateLog(log, notify, "Restarted %s after failed health check (%s)", c.Name, ref)
			m.metrics.updated.Add(1)
			updated = true
		} else if notify {
			m.updateLog(log, true, "Failed to restart %s", c.Name)
			m.metrics.failed.Add(1)
		}
	}
	m.hook(ctx, c, s.PostCheckLabel, "post-check", "", log)
	return updated
}
