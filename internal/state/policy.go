// Package state holds the monitor's decisions and state without Docker or I/O.
package state

import (
	"maps"
	"math"
	"sync"
	"time"
)

// MonitorState owns one monitor's in-memory restart policy. Its zero value is
// ready to use. As with other types containing a mutex, do not copy it after use.
type MonitorState struct {
	mu            sync.Mutex
	healthBackoff map[string]time.Time
	restarts      map[string]restartState
	lastAction    map[string]time.Time
	inFlight      map[string]bool
}

type restartState struct {
	count  int64
	until  time.Time
	action Action
}

// Action is the retry intent saved when a restart operation fails.
type Action string

const (
	Update   Action = "update"
	Recreate Action = "recreate"
)

// HealthAllowed permits a health restart at or after the container's deadline.
func (s *MonitorState) HealthAllowed(containerID string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	until, found := s.healthBackoff[containerID]
	return !found || !now.Before(until)
}

// DeferHealth records a health deadline by container ID, not logical name.
func (s *MonitorState) DeferHealth(containerID string, until time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.healthBackoff == nil {
		s.healthBackoff = make(map[string]time.Time)
	}
	s.healthBackoff[containerID] = until
}

// RestartAllowed requires both the container-ID and logical-name deadlines to pass.
func (s *MonitorState) RestartAllowed(containerID, baseName string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.restartAllowedLocked(containerID, baseName, now)
}

func (s *MonitorState) restartAllowedLocked(containerID, baseName string, now time.Time) bool {
	for _, key := range [...]string{containerID, baseName} {
		if record, found := s.restarts[key]; found && now.Before(record.until) {
			return false
		}
	}
	return true
}

// ActionAllowed checks in-flight work before the per-name cooldown. The clock
// is supplied by the caller so all decisions in a scan share the same instant.
func (s *MonitorState) ActionAllowed(baseName string, now time.Time, cooldownSeconds int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inFlight[baseName] {
		return false
	}
	last, found := s.lastAction[baseName]
	if !found {
		return true
	}
	// Use seconds over Python's datetime range. time.Time.Sub saturates at
	// about 292 years and can incorrectly shorten a large positive cooldown.
	elapsed := float64(now.Unix()-last.Unix()) + float64(now.Nanosecond()-last.Nanosecond())/1e9
	return elapsed >= float64(cooldownSeconds)
}

// MarkAction records both the last action time and an in-flight operation.
func (s *MonitorState) MarkAction(baseName string, when time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lastAction == nil {
		s.lastAction = make(map[string]time.Time)
		s.inFlight = make(map[string]bool)
	}
	s.lastAction[baseName] = when
	s.inFlight[baseName] = true
}

// ClearInFlight releases the operation but leaves its cooldown in place.
func (s *MonitorState) ClearInFlight(baseName string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.inFlight, baseName)
}

// RestartPolicy contains the two Python settings used to defer a failed restart.
type RestartPolicy struct {
	HealthBackoffSeconds int64
	RetryLimit           int64
}

// RestartFailure describes the stored result. Callers handle notifications.
type RestartFailure struct {
	Count             int64
	DelaySeconds      int64
	BackoffUntil      time.Time
	ReachedRetryLimit bool
}

// RegisterRestartFailure counts failures under the original name if present.
// The retry-limit floor is applied after the per-attempt cap and may exceed it.
func (s *MonitorState) RegisterRestartFailure(containerID, originalName string, now time.Time, policy RestartPolicy, action Action) RestartFailure {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := originalName
	if key == "" {
		key = containerID
	}
	count := s.restarts[key].count
	if count < math.MaxInt64 {
		count++
	}
	delay := min(saturatingMultiply(policy.HealthBackoffSeconds, count), 3600)
	reached := count >= policy.RetryLimit
	if reached {
		delay = max(delay, saturatingMultiply(policy.HealthBackoffSeconds, policy.RetryLimit))
	}
	until := boundedDeadline(now, delay)
	if s.restarts == nil {
		s.restarts = make(map[string]restartState)
	}
	for _, key := range [...]string{containerID, originalName} {
		if key == "" {
			continue
		}
		record := s.restarts[key]
		record.count = count
		record.until = until
		if action != "" {
			record.action = action
		}
		s.restarts[key] = record
	}
	return RestartFailure{Count: count, DelaySeconds: delay, BackoffUntil: until, ReachedRetryLimit: reached}
}

// PendingRetryAction returns the stored intent only if its opt-in label still
// exists and both restart deadlines have passed. Removing a label clears the
// intent under both keys but leaves failure counts and deadlines untouched.
func (s *MonitorState) PendingRetryAction(containerID, baseName string, now time.Time, hasUpdateLabel, hasRecreateLabel bool) Action {
	if containerID == "" {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	action := s.restarts[containerID].action
	if action == "" {
		action = s.restarts[baseName].action
	}
	var labeled bool
	switch action {
	case Update:
		labeled = hasUpdateLabel
	case Recreate:
		labeled = hasRecreateLabel
	default:
		return ""
	}
	if !labeled {
		for _, key := range [...]string{containerID, baseName} {
			if record, found := s.restarts[key]; key != "" && found {
				record.action = ""
				s.restarts[key] = record
			}
		}
		return ""
	}
	if !s.restartAllowedLocked(containerID, baseName, now) {
		return ""
	}
	return action
}

func saturatingMultiply(a, b int64) int64 {
	if a == 0 || b == 0 {
		return 0
	}
	if a == math.MinInt64 && b == -1 {
		return math.MaxInt64
	}
	v := a * b
	if v/b == a {
		return v
	}
	if (a < 0) == (b < 0) {
		return math.MaxInt64
	}
	return math.MinInt64
}

var (
	firstDatetime = time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)
	lastDatetime  = time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC)
)

func boundedDeadline(now time.Time, delaySeconds int64) time.Time {
	// In Python's datetime range, use whole seconds without a time.Duration
	// conversion. Keep the Rust overflow safeguard: a huge positive deferral
	// must not wrap into the past and let a restart through.
	seconds := now.Unix()
	if delaySeconds < firstDatetime.Unix()-seconds {
		return firstDatetime
	}
	if delaySeconds > lastDatetime.Unix()-seconds {
		return lastDatetime
	}
	until := time.Unix(seconds+delaySeconds, int64(now.Nanosecond())).UTC()
	if until.After(lastDatetime) {
		return lastDatetime
	}
	return until
}

// ClearRestartFailure removes retry intent and deadlines for the supplied identities.
func (s *MonitorState) ClearRestartFailure(identities ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range identities {
		delete(s.restarts, id)
	}
}

// HealthBackoff returns an independent snapshot for persistence.
func (s *MonitorState) HealthBackoff() map[string]time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.healthBackoff)
}

// RestartDeadline returns the active deadline, preferring the ID's record.
func (s *MonitorState) RestartDeadline(containerID, baseName string, now time.Time) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range [...]string{containerID, baseName} {
		if record, ok := s.restarts[id]; ok && now.Before(record.until) {
			return record.until
		}
	}
	return time.Time{}
}
