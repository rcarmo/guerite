package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rcarmo/guerite/go/internal/docker"
)

func TestHTTPAPIWakesIdleRuntimeAndCancels(t *testing.T) {
	// Use a private loopback port. A missing trigger leaves scans at one for
	// the entire test (the monitor's default wait is five minutes).
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	_ = listener.Close()
	s := fixtureSettings(t)
	s.HTTPAPIEnabled = true
	s.HTTPAPIMetrics = true
	s.HTTPAPIHost = "127.0.0.1"
	s.HTTPAPIPort = int64(port)
	token := "fixture-secret"
	s.HTTPAPIToken = &token
	server := mockEngine(t, func(w http.ResponseWriter, r *http.Request, path string) {
		switch path {
		case "/containers/json":
			fmt.Fprint(w, "[]")
		case "/events":
			w.WriteHeader(200)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		default:
			t.Errorf("unexpected route %s", path)
			http.NotFound(w, r)
		}
	})
	s.DockerHost = server.URL
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, s) }()
	host := fmt.Sprintf("http://127.0.0.1:%d", port)
	client := &http.Client{Timeout: 250 * time.Millisecond}
	defer client.CloseIdleConnections()
	request := func(method, path, bearer string) (int, string, error) {
		req, err := http.NewRequestWithContext(ctx, method, host+path, nil)
		if err != nil {
			return 0, "", err
		}
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		res, err := client.Do(req)
		if err != nil {
			return 0, "", err
		}
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		return res.StatusCode, string(body), err
	}
	waitScans := func(expected int) {
		t.Helper()
		prefix := fmt.Sprintf("guerite_scans_total %d\n", expected)
		for wait(ctx, 10*time.Millisecond) {
			status, body, err := request("GET", "/v1/metrics", token)
			if err == nil && status == 200 && strings.HasPrefix(body, prefix) {
				return
			}
		}
		t.Fatalf("did not observe %d scans", expected)
	}
	waitScans(1)
	if status, body, err := request("POST", "/v1/update", "not-a-token"); err != nil || status != 401 || body != "unauthorized" {
		t.Fatalf("unexpected unauthorised response %d %q %v", status, body, err)
	}
	waitScans(1)
	if status, body, err := request("POST", "/v1/update", token); err != nil || status != 202 || body != "scheduled" {
		t.Fatalf("unexpected trigger response %d %q %v", status, body, err)
	}
	waitScans(2)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("shutdown %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("service failed to stop")
	}
	if conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 200*time.Millisecond); err == nil {
		conn.Close()
		t.Fatal("HTTP listener still accepts connections")
	}
}

func TestDetectBatchesOnlyNewNamesAcrossScans(t *testing.T) {
	var mu sync.Mutex
	var notices []string
	notifier := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var notice struct{ Message string }
		if err := json.NewDecoder(r.Body).Decode(&notice); err != nil {
			t.Error(err)
		}
		mu.Lock()
		notices = append(notices, notice.Message)
		mu.Unlock()
		w.WriteHeader(204)
	}))
	defer notifier.Close()
	s := fixtureSettings(t)
	s.Notifications = []string{"detect"}
	s.WebhookURL = &notifier.URL
	m, err := New(s, nil)
	if err != nil {
		t.Fatal(err)
	}
	m.scan(t.Context(), scanAt, []docker.Container{{ID: "first", Name: "original"}})
	m.scan(t.Context(), scanAt.Add(time.Second), []docker.Container{{ID: "second", Name: "original"}})
	m.scan(t.Context(), scanAt.Add(2*time.Second), []docker.Container{{ID: "third", Name: "beta"}})
	m.scan(t.Context(), scanAt.Add(3*time.Second), []docker.Container{{ID: "fourth", Name: "zulu"}, {ID: "fifth", Name: "alpha"}})
	m.scan(t.Context(), scanAt.Add(61*time.Second), []docker.Container{{ID: "sixth", Name: "zulu"}})
	mu.Lock()
	if len(notices) != 1 || notices[0] != "New monitored containers: beta" {
		t.Errorf("before cooldown boundary: %v", notices)
	}
	mu.Unlock()
	m.scan(t.Context(), scanAt.Add(62*time.Second), nil)
	m.scan(t.Context(), scanAt.Add(122*time.Second), nil)
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(notices, []string{"New monitored containers: beta", "New monitored containers: alpha, zulu"}) {
		t.Fatalf("notifications: %v", notices)
	}
	loaded, err := m.store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(loaded.Known.Names, []string{"alpha", "beta", "original", "zulu"}) || len(loaded.Known.IDs) != 6 {
		t.Fatalf("persisted names and IDs: %+v", loaded.Known)
	}
}

func TestLifecycleHookFailureNotificationAndDryRun(t *testing.T) {
	var mu sync.Mutex
	var ops []string
	s := fixtureSettings(t)
	s.LifecycleHooksEnabled = true
	server := mockEngine(t, func(w http.ResponseWriter, r *http.Request, path string) {
		mu.Lock()
		defer mu.Unlock()
		ops = append(ops, r.Method+" "+path)
		switch path {
		case "/containers/fixture/exec":
			fmt.Fprint(w, `{"Id":"exec-id"}`)
		case "/exec/exec-id/start":
			w.WriteHeader(200)
		case "/exec/exec-id/json":
			fmt.Fprint(w, `{"Running":false,"ExitCode":7}`)
		default:
			t.Errorf("unexpected hook route %s", path)
			http.NotFound(w, r)
		}
	})
	m := fixtureMonitor(t, s, server)
	data := fixtureJSON(t, fmt.Sprintf(`{"Config":{"Labels":{%q:"broken",%q:"2"}}}`, s.PreUpdateLabel, s.PreUpdateTimeoutLabel))
	c := docker.Container{ID: "fixture", Name: "app", Data: data}
	var log []string
	m.hook(t.Context(), c, s.PreUpdateLabel, "pre-update", s.PreUpdateTimeoutLabel, &log)
	m.settings.DryRun = true
	m.hook(t.Context(), c, s.PreUpdateLabel, "pre-update", s.PreUpdateTimeoutLabel, &log)
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(ops, []string{"POST /containers/fixture/exec", "POST /exec/exec-id/start", "GET /exec/exec-id/json"}) || !slices.Equal(log, []string{"pre-update hook failed for app (exit 7)"}) {
		t.Fatalf("effects %v, notices %v", ops, log)
	}
}

func TestEventListenerReconnectsAfterEOFAndResetsOnTraffic(t *testing.T) {
	var attempts atomic.Int32
	var requests sync.Mutex
	server := mockEngine(t, func(w http.ResponseWriter, r *http.Request, path string) {
		if path != "/events" {
			t.Errorf("unexpected event route %s", path)
			http.NotFound(w, r)
			return
		}
		attempt := attempts.Add(1)
		switch attempt {
		case 1:
			return // EOF before any decoded event
		case 2:
			fmt.Fprintln(w, `{"Type":"network","Action":"connect","Actor":{"Attributes":{}}}`)
			return // A decoded, unmonitored event still proves the stream recovered.
		case 3:
			fmt.Fprintln(w, `{"Type":"container","Action":"start","Actor":{"Attributes":{"name":"fixture","guerite.restart":"yes"}}}`)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		default:
			t.Errorf("unexpected fourth event connection")
		}
	})

	s := fixtureSettings(t)
	m := fixtureMonitor(t, s, server)
	ctx, cancel := context.WithCancel(t.Context())
	wakes := make(chan struct{}, 1)
	var waits []time.Duration
	go m.listenWithWait(ctx, func() {
		select {
		case wakes <- struct{}{}:
		default:
		}
		cancel()
	}, func(ctx context.Context, delay time.Duration) bool {
		requests.Lock()
		waits = append(waits, delay)
		requests.Unlock()
		return ctx.Err() == nil
	})

	select {
	case <-wakes:
	case <-time.After(3 * time.Second):
		t.Fatal("recovered event listener did not deliver a monitored event")
	}
	requests.Lock()
	defer requests.Unlock()
	if attempts.Load() != 3 {
		t.Fatalf("event connections=%d, want 3", attempts.Load())
	}
	if !reflect.DeepEqual(waits, []time.Duration{5 * time.Second, 5 * time.Second}) {
		t.Fatalf("reconnect delays=%v; decoded traffic should reset the second delay", waits)
	}
}
