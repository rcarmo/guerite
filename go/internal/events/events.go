// Package events contains Docker event policy, without stream or Docker I/O.
package events

import (
	"strings"
	"time"

	"github.com/rcarmo/guerite/go/internal/config"
	"github.com/rcarmo/guerite/go/internal/state"
)

// Event represents the fields used from a Docker container event. Label
// values are not interpreted when deciding whether to wake the monitor.
type Event struct {
	Type   string `json:"Type"`
	Action string `json:"Action"`
	ID     string `json:"id"`
	Actor  struct {
		Attributes map[string]string `json:"Attributes"`
	} `json:"Actor"`
}

// Monitored matches Python's event-type, action and label-presence checks.
func Monitored(event Event, settings config.Settings) bool {
	if event.Type != "container" {
		return false
	}
	switch event.Action {
	case "create", "destroy", "die", "kill", "pause", "rename", "restart", "start", "stop", "unpause", "update":
	default:
		return false
	}
	for _, key := range [...]string{settings.UpdateLabel, settings.RestartLabel, settings.RecreateLabel, settings.HealthLabel} {
		if _, present := event.Actor.Attributes[key]; present {
			return true
		}
	}
	return false
}

// WakeDecision returns the same display name, logical name and cooldown
// decision as Python's listener for a monitored event.
func WakeDecision(event Event, settings config.Settings, monitor *state.MonitorState, now time.Time) (display, base string, wake bool) {
	if !Monitored(event, settings) {
		return "", "", false
	}
	for _, key := range [...]string{"name", "container", "com.docker.compose.service"} {
		if display = event.Actor.Attributes[key]; display != "" {
			break
		}
	}
	if display == "" {
		if event.ID == "" {
			display = "unknown"
		} else {
			display = state.ShortContainerID(event.ID)
		}
	}
	tail := display[strings.LastIndexByte(display, '/')+1:]
	base = state.StripRecoverySuffix(tail)
	return display, base, monitor.ActionAllowed(base, now, settings.ActionCooldownSeconds)
}

// ReconnectBackoff records consecutive stream disconnects. The zero value
// starts at five seconds. Call Received only for a decoded event object,
// including an uninteresting one; opening a stream does not prove recovery.
type ReconnectBackoff struct{ next time.Duration }

func (b *ReconnectBackoff) Received() { b.next = 5 * time.Second }

func (b *ReconnectBackoff) Disconnected() time.Duration {
	if b.next == 0 {
		b.Received()
	}
	delay := b.next
	b.next = min(2*delay, 60*time.Second)
	return delay
}
