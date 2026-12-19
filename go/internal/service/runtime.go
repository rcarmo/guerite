package service

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/rcarmo/guerite/go/internal/config"
	"github.com/rcarmo/guerite/go/internal/docker"
	"github.com/rcarmo/guerite/go/internal/events"
	"github.com/rcarmo/guerite/go/internal/schedule"
)

func wait(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func Run(ctx context.Context, s config.Settings) error {
	retries, delay := max(0, s.DockerConnectRetries), min(300, max(1, s.DockerConnectBackoffSeconds))
	var engine *docker.Client
	for try := int64(0); ; try++ {
		var err error
		engine, err = docker.Connect(ctx, s.DockerHost)
		if err == nil {
			break
		}
		if try >= retries {
			return fmt.Errorf("unable to connect to Docker after %d attempts: %w", try+1, err)
		}
		slog.Warn("Unable to connect to Docker", "retry_seconds", delay, "error", err)
		if !wait(ctx, seconds(delay)) {
			return ctx.Err()
		}
		delay = min(300, delay*2)
	}
	defer engine.Close()
	m, err := New(s, engine)
	if err != nil {
		return err
	}
	return m.run(ctx)
}

func (m *Monitor) run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s := m.settings
	loc, err := schedule.Location(s.Timezone)
	if err != nil {
		slog.Warn("Invalid timezone; using UTC", "timezone", s.Timezone)
	}
	wake := make(chan string, 1)
	signal := func(source string) {
		select {
		case wake <- source:
		default:
		}
	}
	if s.HTTPAPIEnabled {
		address := net.JoinHostPort(s.HTTPAPIHost, strconv.FormatInt(s.HTTPAPIPort, 10))
		listener, err := net.Listen("tcp", address)
		if err != nil {
			return fmt.Errorf("HTTP API: %w", err)
		}
		server := &http.Server{Handler: m.handler(func() { signal("HTTP API") }), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 32768}
		done := make(chan struct{})
		go func() {
			defer close(done)
			if err := server.Serve(listener); err != nil && err != http.ErrServerClosed {
				slog.Error("HTTP API stopped", "error", err)
				cancel()
			}
		}()
		defer func() {
			shutdown, end := context.WithTimeout(context.Background(), 5*time.Second)
			defer end()
			_ = server.Shutdown(shutdown)
			_ = server.Close()
			<-done
		}()
		slog.Info("HTTP API listening", "address", listener.Addr())
	}
	eventDone := make(chan struct{})
	go func() { defer close(eventDone); m.listen(ctx, func() { signal("docker event") }) }()
	defer func() { cancel(); <-eventDone }()
	first := true
	reason := "startup"
	for ctx.Err() == nil {
		now := m.clock().In(loc)
		m.reconcileExpected(ctx, now.UTC())
		if ctx.Err() != nil {
			break
		}
		selected := m.selectContainers(ctx)
		if ctx.Err() != nil {
			break
		}
		entries := m.entries(selected)
		slog.Info("Running checks", "source", reason)
		if first {
			var summary []string
			for _, item := range schedule.Summary(entries, now, 10) {
				summary = append(summary, item.Render(now))
			}
			if prune, err := m.prune.Next(optional(s.PruneCron), now); err != nil {
				slog.Warn("Invalid prune schedule", "error", err)
			} else if !prune.IsZero() {
				summary = append(summary, schedule.Human(prune, now)+" (prune)")
			}
			if len(summary) > 0 {
				slog.Info("Upcoming checks", "schedule", strings.Join(summary, "; "))
				if m.wants("startup") {
					m.notify(ctx, "Starting Guerite, checks scheduled for:\n"+strings.Join(summary, "\n"), true)
				}
			} else {
				slog.Info("No upcoming checks found")
			}
			first = false
		}
		m.scan(ctx, now, selected)
		if s.RunOnce {
			slog.Info("Run-once enabled; exiting after single cycle")
			return nil
		}
		next := schedule.NextWakeup(entries, now, 5*time.Minute)
		delay := seconds(max(1, int64(math.Ceil(next.At.Sub(m.clock()).Seconds()))))
		if expectedAt, ok := m.expectedNextWake(); ok {
			expectedDelay := seconds(max(1, int64(math.Ceil(expectedAt.Sub(m.clock()).Seconds()))))
			if expectedDelay < delay {
				delay = expectedDelay
			}
		}
		slog.Info("Next check", "at", next.At, "in", delay, "container", next.Name, "label", next.Label)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case reason = <-wake:
		case <-timer.C:
			reason = "schedule"
		}
		timer.Stop()
	}
	return ctx.Err()
}

func (m *Monitor) listen(ctx context.Context, wake func()) {
	m.listenWithWait(ctx, wake, wait)
}

func (m *Monitor) listenWithWait(ctx context.Context, wake func(), retryWait func(context.Context, time.Duration) bool) {
	var backoff events.ReconnectBackoff
	for ctx.Err() == nil {
		// Use a separately negotiated client, as the Python listener does.
		engine, err := docker.Connect(ctx, m.settings.DockerHost)
		if err == nil {
			err = engine.Events(ctx, func(event events.Event) {
				backoff.Received()
				if _, _, ok := events.WakeDecision(event, m.settings, &m.policy, m.clock()); ok {
					wake()
				}
			})
			engine.Close()
		}
		if ctx.Err() != nil {
			return
		}
		delay := backoff.Disconnected()
		slog.Debug("Docker event stream disconnected", "in", delay, "error", err)
		if !retryWait(ctx, delay) {
			return
		}
	}
}

func (m *Monitor) handler(trigger func()) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		respond := func(code int, text string) {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.Header().Set("Content-Length", strconv.Itoa(len(text)))
			w.WriteHeader(code)
			if r.Method != http.MethodHead {
				_, _ = io.WriteString(w, text)
			}
		}
		// Match aiohttp's decoded path and explicit method table; do not
		// redirect or normalize paths with a ServeMux.
		switch r.URL.Path {
		case "/v1/update":
			if r.Method != http.MethodPost {
				w.Header().Set("Allow", "POST")
				respond(405, "405: Method Not Allowed")
				return
			}
		case "/v1/metrics":
			if r.Method != http.MethodGet && r.Method != http.MethodHead {
				w.Header().Set("Allow", "GET,HEAD")
				respond(405, "405: Method Not Allowed")
				return
			}
			if !m.settings.HTTPAPIMetrics {
				respond(404, "metrics disabled")
				return
			}
		default:
			respond(404, "404: Not Found")
			return
		}
		if secret := optional(m.settings.HTTPAPIToken); secret != "" {
			token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			if !ok || subtle.ConstantTimeCompare([]byte(token), []byte(secret)) != 1 {
				respond(401, "unauthorized")
				return
			}
		}
		if r.URL.Path == "/v1/update" {
			trigger()
			respond(202, "scheduled")
			return
		}
		respond(200, m.metrics.Text())
	})
}

func (m *Monitor) notify(ctx context.Context, message string, pushoverOnly bool) {
	s := m.settings
	if s.PushoverToken != nil && s.PushoverUser != nil {
		form := url.Values{"token": {*s.PushoverToken}, "user": {*s.PushoverUser}, "title": {m.title}, "message": {message}}
		postNotice(ctx, s.PushoverAPI, "application/x-www-form-urlencoded", []byte(form.Encode()), true)
	}
	if !pushoverOnly && s.WebhookURL != nil {
		body, _ := json.Marshal(struct {
			Title   string `json:"title"`
			Message string `json:"message"`
		}{m.title, message})
		postNotice(ctx, *s.WebhookURL, "application/json", body, false)
	}
}

func postNotice(ctx context.Context, endpoint, contentType string, body []byte, secure bool) bool {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || u.User != nil || u.Scheme != "https" && (secure || u.Scheme != "http") {
		slog.Warn("Invalid notification endpoint")
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(body))
	if err != nil {
		slog.Warn("Invalid notification request")
		return false
	}
	req.Header.Set("Content-Type", contentType)
	client := http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		slog.Warn("Notification request failed")
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		slog.Warn("Notification rejected", "status", resp.StatusCode)
		return false
	}
	return true
}
