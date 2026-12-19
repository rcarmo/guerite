package service

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/rcarmo/guerite/go/internal/config"
	"github.com/rcarmo/guerite/go/internal/docker"
	"github.com/rcarmo/guerite/go/internal/state"
)

type expectedTarget struct {
	config.ExpectedContainer
	Explicit bool
}

type expectedObservation struct {
	Condition state.ExpectedCondition
	Container docker.Container
	Detail    string
	Hold      bool
}

func (m *Monitor) expectedDue(now time.Time) bool {
	return !m.expectedDisabled && (m.expectedNext.IsZero() || !now.Before(m.expectedNext))
}

func (m *Monitor) expectedNextWake() (time.Time, bool) {
	if m.expectedDisabled || m.expectedNext.IsZero() {
		return time.Time{}, false
	}
	return m.expectedNext, true
}

func (m *Monitor) reconcileExpected(ctx context.Context, now time.Time) {
	if !m.expectedDue(now) {
		return
	}
	m.expectedNext = now.Add(m.expectedConfig.PollInterval())
	containers, err := m.docker.List(ctx, true, "")
	if err != nil {
		slog.Warn("Expected-container Docker listing failed; state held", "error", err)
		m.deliverExpectedNotices(ctx)
		return
	}
	for _, target := range mergeExpectedTargets(m.expectedConfig, m.expectedJournal, containers) {
		if ctx.Err() != nil {
			return
		}
		observed := m.observeExpected(containers, target.Name)
		if err := m.reconcileOneExpected(ctx, now.UTC(), target, observed); err != nil {
			slog.Warn("Could not reconcile expected container", "name", target.Name, "error", err)
		}
	}
	m.deliverExpectedNotices(ctx)
}

func mergeExpectedTargets(cfg config.ExpectedContainersConfig, journal state.ExpectedJournal, containers []docker.Container) []expectedTarget {
	all := make(map[string]expectedTarget, len(cfg.Targets)+len(journal.Targets))
	explicit := make(map[string]bool, len(cfg.Targets))
	for _, target := range cfg.Targets {
		all[target.Name] = expectedTarget{ExpectedContainer: target, Explicit: true}
		explicit[target.Name] = true
	}
	for name, entry := range journal.Targets {
		if explicit[name] || entry.LabelNotify == nil && entry.LabelRestart == nil {
			continue
		}
		all[name] = expectedTarget{ExpectedContainer: config.ExpectedContainer{Name: name}}
	}
	for _, c := range containers {
		labels := c.Labels()
		_, notify := labels[config.ExpectedNotifyLabel]
		_, restart := labels[config.ExpectedRestartLabel]
		if explicit[c.Name] || !notify && !restart {
			continue
		}
		all[c.Name] = expectedTarget{ExpectedContainer: config.ExpectedContainer{Name: c.Name}}
	}
	names := make([]string, 0, len(all))
	for name := range all {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]expectedTarget, 0, len(names))
	for _, name := range names {
		out = append(out, all[name])
	}
	return out
}

func (m *Monitor) observeExpected(containers []docker.Container, name string) expectedObservation {
	matches := make([]docker.Container, 0, 1)
	for _, c := range containers {
		if c.Name == name {
			matches = append(matches, c)
		}
	}
	switch len(matches) {
	case 0:
		return expectedObservation{Condition: state.ExpectedMissing}
	case 1:
		c := matches[0]
		labels := c.Labels()
		for _, key := range []string{config.ExpectedNotifyLabel, config.ExpectedRestartLabel} {
			if _, exists := labels[key]; exists {
				if _, valid := expectedLabelValue(labels[key]); !valid {
					return expectedObservation{Condition: state.ExpectedUnknown, Hold: true, Detail: fmt.Sprintf("invalid boolean label %s", key)}
				}
			}
		}
		if c.ID == "" {
			return expectedObservation{Condition: state.ExpectedUnknown, Hold: true, Detail: "Docker inspect missing container ID"}
		}
		if !c.Running() {
			return expectedObservation{Condition: state.ExpectedStopped, Container: c}
		}
		switch c.Health() {
		case "", "healthy":
			return expectedObservation{Condition: state.ExpectedHealthy, Container: c}
		case "starting":
			return expectedObservation{Condition: state.ExpectedPending, Container: c}
		default:
			return expectedObservation{Condition: state.ExpectedUnhealthy, Container: c}
		}
	default:
		return expectedObservation{Condition: state.ExpectedAmbiguous, Hold: true, Detail: "multiple containers have the exact configured name"}
	}
}

func expectedLabelValue(value string) (bool, bool) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "1", "true", "yes", "on":
		return true, true
	case "0", "false", "no", "off":
		return false, true
	default:
		return false, false
	}
}

func (m *Monitor) reconcileOneExpected(ctx context.Context, now time.Time, target expectedTarget, observed expectedObservation) error {
	entry := m.expectedJournal.Targets[target.Name]
	if observed.Container.ID != "" {
		labels := observed.Container.Labels()
		if value, present := labels[config.ExpectedNotifyLabel]; present {
			parsed, _ := expectedLabelValue(value)
			entry.LabelNotify, entry.NotificationOverride = boolPointer(parsed), boolPointer(parsed)
		} else {
			entry.LabelNotify, entry.NotificationOverride = nil, nil
		}
		if value, present := labels[config.ExpectedRestartLabel]; present {
			parsed, _ := expectedLabelValue(value)
			entry.LabelRestart, entry.RestartOverride = boolPointer(parsed), boolPointer(parsed)
		} else {
			entry.LabelRestart, entry.RestartOverride = nil, nil
		}
	}
	if target.Maintenance {
		entry.Condition = state.ExpectedMaintenance
		return m.saveExpectedTarget(target.Name, entry, nil)
	}
	if observed.Hold {
		slog.Warn("Expected container held", "name", target.Name, "error", observed.Detail)
		return nil
	}
	if observed.Condition == state.ExpectedHealthy || observed.Condition == state.ExpectedPending {
		entry.Condition = observed.Condition
		if observed.Condition == state.ExpectedPending {
			return m.saveExpectedTarget(target.Name, entry, nil)
		}
		return m.finishExpectedRecovery(target, entry)
	}

	nowSeconds := now.Unix()
	if entry.OutageStartedAt == nil || !observed.Condition.IsOutage() {
		entry.OutageStartedAt = &nowSeconds
		entry.AttemptCount = 0
		entry.LastAttemptAt = nil
		entry.NextAttemptAt = nil
		entry.AttemptInFlight = nil
		entry.AlertClaimed = false
		entry.RecoveryClaimed = false
		entry.ExhaustionClaimed = false
	}
	entry.Condition = observed.Condition
	if observed.Container.ID != "" {
		entry.ContainerID = &observed.Container.ID
	} else {
		entry.ContainerID = nil
	}

	started := nowSeconds
	if entry.OutageStartedAt != nil {
		started = *entry.OutageStartedAt
	}
	age := time.Duration(maxInt64(0, nowSeconds-started)) * time.Second
	grace := m.expectedConfig.Grace(target.ExpectedContainer)
	if age >= grace && !entry.AlertClaimed && m.expectedNotificationsEnabled(entry, target) {
		entry.AlertClaimed = true
		notice := state.ExpectedNotice{
			ID: fmt.Sprintf("%s:outage:%d", target.Name, started), Title: fmt.Sprintf("Guerite expected container %s", target.Name),
			Body: fmt.Sprintf("Expected container %s is %s.", target.Name, expectedConditionLabel(observed.Condition)),
		}
		if err := m.saveExpectedTarget(target.Name, entry, &notice); err != nil {
			return err
		}
	}
	return m.maybeStartExpected(ctx, now, target, observed, entry)
}

func (m *Monitor) finishExpectedRecovery(target expectedTarget, entry state.ExpectedTargetState) error {
	old := m.expectedJournal.Targets[target.Name]
	if old.OutageStartedAt == nil && !old.AlertClaimed {
		entry.ContainerID = nil
		entry.AttemptInFlight = nil
		return m.saveExpectedTarget(target.Name, entry, nil)
	}
	outage := int64(0)
	if old.OutageStartedAt != nil {
		outage = *old.OutageStartedAt
	}
	shouldNotify := m.expectedNotificationsEnabled(entry, target) && old.AlertClaimed && !old.RecoveryClaimed
	entry.Condition = state.ExpectedHealthy
	entry.OutageStartedAt = nil
	entry.ContainerID = nil
	entry.AttemptInFlight = nil
	entry.AttemptCount = 0
	entry.LastAttemptAt = nil
	entry.NextAttemptAt = nil
	entry.ExhaustionClaimed = false
	entry.RecoveryClaimed = true
	if shouldNotify {
		notice := state.ExpectedNotice{ID: fmt.Sprintf("%s:recovered:%d", target.Name, outage), Title: fmt.Sprintf("Guerite expected container %s", target.Name), Body: fmt.Sprintf("Expected container %s recovered and is running/healthy.", target.Name)}
		return m.saveExpectedTarget(target.Name, entry, &notice)
	}
	return m.saveExpectedTarget(target.Name, entry, nil)
}

func (m *Monitor) expectedNotificationsEnabled(entry state.ExpectedTargetState, target expectedTarget) bool {
	if !m.wants("restart") && !m.wants("all") {
		return false
	}
	if entry.NotificationOverride != nil {
		return *entry.NotificationOverride
	}
	return target.Explicit
}

func (m *Monitor) expectedRestartGranted(entry state.ExpectedTargetState, target expectedTarget) bool {
	if entry.RestartOverride != nil {
		return *entry.RestartOverride
	}
	return target.Explicit && target.Recover
}

func (m *Monitor) maybeStartExpected(ctx context.Context, now time.Time, target expectedTarget, observed expectedObservation, entry state.ExpectedTargetState) error {
	if entry.AttemptInFlight != nil {
		switch observed.Condition {
		case state.ExpectedStopped, state.ExpectedMissing, state.ExpectedUnhealthy:
			entry.AttemptInFlight = nil
		default:
			return m.saveExpectedTarget(target.Name, entry, nil)
		}
	}
	if observed.Condition != state.ExpectedStopped || now.Sub(time.Unix(*entry.OutageStartedAt, 0)) < m.expectedConfig.Grace(target.ExpectedContainer) {
		return m.saveExpectedTarget(target.Name, entry, nil)
	}
	if !m.expectedRestartGranted(entry, target) || target.NoRestart || m.settings.DryRun || m.settings.MonitorOnly || m.settings.NoRestart || noRestart(observed.Container, m.settings) {
		return m.saveExpectedTarget(target.Name, entry, nil)
	}
	if entry.AttemptCount >= m.expectedConfig.StartAttemptLimit {
		if !entry.ExhaustionClaimed {
			entry.ExhaustionClaimed = true
			if m.expectedNotificationsEnabled(entry, target) {
				started := int64(0)
				if entry.OutageStartedAt != nil {
					started = *entry.OutageStartedAt
				}
				notice := state.ExpectedNotice{ID: fmt.Sprintf("%s:exhausted:%d", target.Name, started), Title: fmt.Sprintf("Guerite expected container %s", target.Name), Body: fmt.Sprintf("Expected container %s remains stopped after %d start attempts; recovery exhausted.", target.Name, entry.AttemptCount)}
				return m.saveExpectedTarget(target.Name, entry, &notice)
			}
		}
		return m.saveExpectedTarget(target.Name, entry, nil)
	}
	if entry.NextAttemptAt != nil && now.Unix() < *entry.NextAttemptAt {
		return m.saveExpectedTarget(target.Name, entry, nil)
	}
	if err := m.authorizeExpectedStart(ctx, observed.Container, target.Name); err != nil {
		slog.Warn("Expected-container start authorisation failed; held", "name", target.Name, "error", err)
		return m.saveExpectedTarget(target.Name, entry, nil)
	}

	previous := entry
	entry.AttemptCount++
	last, next := now.Unix(), now.Unix()+m.expectedConfig.StartBackoffSeconds
	entry.LastAttemptAt, entry.NextAttemptAt = &last, &next
	entry.AttemptInFlight = &state.ExpectedStartAttempt{ContainerID: observed.Container.ID, StartedAt: now.Unix(), ContainerName: observed.Container.Name}
	if err := m.saveExpectedTarget(target.Name, entry, nil); err != nil {
		return err
	}
	startCtx, cancel := context.WithTimeout(ctx, time.Duration(m.expectedConfig.StartTimeoutSeconds)*time.Second)
	startErr := m.docker.Start(startCtx, observed.Container.ID)
	cancel()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return m.observeExpectedStartResult(ctx, target, previous, startErr, entry)
}

func (m *Monitor) authorizeExpectedStart(ctx context.Context, original docker.Container, name string) error {
	live, err := m.docker.Inspect(ctx, original.ID)
	if err != nil {
		return err
	}
	if live.ID != original.ID || live.Name != name || live.ImageID == "" || live.ImageID != original.ImageID || live.Running() {
		return fmt.Errorf("expected container identity or stopped state changed before start")
	}
	return nil
}

func (m *Monitor) observeExpectedStartResult(ctx context.Context, target expectedTarget, previous state.ExpectedTargetState, startErr error, attempted state.ExpectedTargetState) error {
	attempt := attempted.AttemptInFlight
	if attempt == nil {
		return nil
	}
	proofCtx, cancel := context.WithTimeout(ctx, min(10*time.Second, time.Duration(m.expectedConfig.StartTimeoutSeconds)*time.Second))
	defer cancel()
	live, err := m.docker.Inspect(proofCtx, attempt.ContainerID)
	if err == nil && live.ID == attempt.ContainerID && live.Name == attempt.ContainerName {
		obs := m.observeExpected([]docker.Container{live}, target.Name)
		if obs.Condition == state.ExpectedHealthy {
			return m.finishExpectedRecovery(target, attempted)
		}
		if obs.Condition == state.ExpectedPending {
			attempted.Condition = state.ExpectedPending
			return m.saveExpectedTarget(target.Name, attempted, nil)
		}
		attempted.Condition = obs.Condition
		if obs.Condition == state.ExpectedStopped {
			attempted.AttemptInFlight = nil
		}
	}
	if err != nil {
		if docker.NotFound(err) {
			attempted.Condition = state.ExpectedMissing
			attempted.AttemptInFlight = nil
		} else {
			attempted.Condition = state.ExpectedAPIError
		}
	}
	if ctx.Err() != nil {
		return m.saveExpectedTarget(target.Name, previous, nil)
	}
	detail := string(attempted.Condition)
	if startErr != nil {
		detail = startErr.Error()
	} else if err != nil {
		detail = err.Error()
	}
	if m.expectedNotificationsEnabled(attempted, target) {
		started := int64(0)
		if attempted.OutageStartedAt != nil {
			started = *attempted.OutageStartedAt
		}
		notice := state.ExpectedNotice{ID: fmt.Sprintf("%s:attempt:%d:%d", target.Name, started, attempted.AttemptCount), Title: fmt.Sprintf("Guerite expected container %s", target.Name), Body: fmt.Sprintf("Expected container %s start attempt %d failed: %s.", target.Name, attempted.AttemptCount, detail)}
		return m.saveExpectedTarget(target.Name, attempted, &notice)
	}
	return m.saveExpectedTarget(target.Name, attempted, nil)
}

func expectedConditionLabel(c state.ExpectedCondition) string {
	switch c {
	case state.ExpectedAPIError:
		return "Docker API error"
	case state.ExpectedPending:
		return "health check starting"
	default:
		return string(c)
	}
}

func boolPointer(value bool) *bool { return &value }
func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func (m *Monitor) saveExpectedTarget(name string, entry state.ExpectedTargetState, notice *state.ExpectedNotice) error {
	next := cloneExpectedJournal(m.expectedJournal)
	next.Targets[name] = entry
	if notice != nil && !slices.ContainsFunc(next.PendingNotifications, func(p state.ExpectedNotice) bool { return p.ID == notice.ID }) {
		next.PendingNotifications = append(next.PendingNotifications, *notice)
	}
	if err := m.expectedStore.Save(next); err != nil {
		return err
	}
	m.expectedJournal = next
	return nil
}

func cloneExpectedJournal(j state.ExpectedJournal) state.ExpectedJournal {
	next := j
	next.Targets = make(map[string]state.ExpectedTargetState, len(j.Targets))
	for name, value := range j.Targets {
		next.Targets[name] = value
	}
	next.PendingNotifications = append([]state.ExpectedNotice(nil), j.PendingNotifications...)
	next.NotificationProgress = make(map[string]state.ExpectedDeliveryProgress, len(j.NotificationProgress))
	for name, value := range j.NotificationProgress {
		next.NotificationProgress[name] = value
	}
	return next
}

func (m *Monitor) deliverExpectedNotices(ctx context.Context) {
	if m.expectedDisabled || (!m.wants("restart") && !m.wants("all")) {
		return
	}
	for _, notice := range m.expectedJournal.PendingNotifications {
		if ctx.Err() != nil {
			return
		}
		progress := m.expectedJournal.NotificationProgress[notice.ID]
		progress.Pushover = progress.Pushover || m.deliverExpectedPushover(ctx, notice)
		progress.Webhook = progress.Webhook || m.deliverExpectedWebhook(ctx, notice)
		next := cloneExpectedJournal(m.expectedJournal)
		if progress.Pushover && progress.Webhook {
			next.PendingNotifications = slices.DeleteFunc(next.PendingNotifications, func(p state.ExpectedNotice) bool { return p.ID == notice.ID })
			delete(next.NotificationProgress, notice.ID)
		} else {
			next.NotificationProgress[notice.ID] = progress
		}
		if err := m.expectedStore.Save(next); err != nil {
			slog.Warn("Could not persist expected notification progress", "id", notice.ID, "error", err)
			return
		}
		m.expectedJournal = next
	}
}

func (m *Monitor) deliverExpectedPushover(ctx context.Context, notice state.ExpectedNotice) bool {
	if m.settings.PushoverToken == nil || m.settings.PushoverUser == nil {
		return true
	}
	form := url.Values{"token": {*m.settings.PushoverToken}, "user": {*m.settings.PushoverUser}, "title": {notice.Title}, "message": {notice.Body}}
	return postNotice(ctx, m.settings.PushoverAPI, "application/x-www-form-urlencoded", []byte(form.Encode()), true)
}

func (m *Monitor) deliverExpectedWebhook(ctx context.Context, notice state.ExpectedNotice) bool {
	if m.settings.WebhookURL == nil {
		return true
	}
	body, err := json.Marshal(struct {
		Title   string `json:"title"`
		Message string `json:"message"`
	}{notice.Title, notice.Body})
	return err == nil && postNotice(ctx, *m.settings.WebhookURL, "application/json", body, false)
}
