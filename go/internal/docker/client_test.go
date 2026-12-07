package docker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rcarmo/guerite/go/internal/events"
)

func TestPullSendAuthToEngineAndDecodeProgress(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("DOCKER_CONFIG", dir)
	encoded := base64.StdEncoding.EncodeToString([]byte("fixture:synthetic"))
	config := fmt.Sprintf(`{"auths":{"https://registry.invalid":{"auth":%q},"not-used.invalid":{"auth":"don't decode this"}}}`, encoded)
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.EscapedPath() {
		case "/version":
			fmt.Fprint(w, `{"ApiVersion":"1.45"}`)
		case "/v1.45/images/create":
			if r.Method != "POST" || r.URL.Query().Get("fromImage") != "registry.invalid/repo" || r.URL.Query().Get("tag") != "stable" {
				t.Error("wrong pull request")
			}
			decoded, err := base64.URLEncoding.DecodeString(r.Header.Get("X-Registry-Auth"))
			var auth registryAuth
			if err != nil || json.Unmarshal(decoded, &auth) != nil || auth.Username != "fixture" || auth.Password != "synthetic" || auth.ServerAddress != "registry.invalid" {
				t.Error("wrong registry auth")
			}
			fmt.Fprintln(w, `{"status":"Pulling"}`)
			fmt.Fprintln(w, `{"status":"Done"}`)
		case "/v1.45/images/registry.invalid%2Frepo:stable/json":
			if r.Header.Get("X-Registry-Auth") != "" {
				t.Error("auth leaked to image inspection")
			}
			fmt.Fprint(w, `{"Id":"sha256:target"}`)
		default:
			t.Error("unexpected Engine route", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client, err := Connect(t.Context(), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	image, err := client.Pull(t.Context(), "registry.invalid/repo:stable")
	if err != nil || image.String("Id") != "sha256:target" {
		t.Fatalf("pull = %v, %v", image, err)
	}
}

func TestPullStreamErrorDoesNotInspectTag(t *testing.T) {
	t.Setenv("DOCKER_CONFIG", t.TempDir())
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/version":
			fmt.Fprint(w, `{"ApiVersion":"1.45"}`)
		case "/v1.45/images/create":
			fmt.Fprintln(w, `{"error":"synthetic pull failure"}`)
		default:
			t.Error("pull error was ignored")
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client, err := Connect(t.Context(), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if image, err := client.Pull(t.Context(), "repo:stable"); err == nil || image != nil || !strings.Contains(err.Error(), "synthetic pull failure") {
		t.Fatal("wrong pull error")
	}
}

func TestEventStreamDecodesAndCancels(t *testing.T) {
	ended := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/version" {
			fmt.Fprint(w, `{"ApiVersion":"1.45"}`)
			return
		}
		if r.URL.Path != "/v1.45/events" {
			t.Error("unexpected stream route")
		}
		fmt.Fprintln(w, `{"Type":"container","Action":"start","Actor":{"Attributes":{"name":"fixture","guerite.restart":"* * * * *"}}}`)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		close(ended)
	}))
	defer server.Close()
	client, err := Connect(t.Context(), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	seen := false
	err = client.Events(ctx, func(event events.Event) { seen = event.Actor.Attributes["name"] == "fixture"; cancel() })
	if !seen || err == nil || err == io.EOF {
		t.Fatalf("stream saw=%v err=%v", seen, err)
	}
	select {
	case <-ended:
	case <-time.After(time.Second):
		t.Fatal("stream remained open after cancellation")
	}
}

func TestHookPollsAndAcceptsTemporaryFailureExit(t *testing.T) {
	for _, exit := range []int{0, 75, 4} {
		t.Run(fmt.Sprint(exit), func(t *testing.T) {
			polls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method + " " + r.URL.Path {
				case "GET /version":
					fmt.Fprint(w, `{"ApiVersion":"1.45"}`)
				case "POST /v1.45/containers/abc/exec":
					var request struct{ Cmd []string }
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil || strings.Join(request.Cmd, " ") != "sh -c fixture" {
						t.Error("incorrect hook command")
					}
					fmt.Fprint(w, `{"Id":"exec-id"}`)
				case "POST /v1.45/exec/exec-id/start":
					var request struct{ Detach bool }
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil || !request.Detach {
						t.Error("exec must not hijack the stream")
					}
					w.WriteHeader(200)
				case "GET /v1.45/exec/exec-id/json":
					polls++
					if polls == 1 {
						fmt.Fprint(w, `{"Running":true,"ExitCode":null}`)
						return
					}
					fmt.Fprintf(w, `{"Running":false,"ExitCode":%d}`, exit)
				default:
					t.Error("unexpected hook request", r.Method, r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			client, err := Connect(t.Context(), server.URL)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			err = client.Hook(ctx, "abc", "fixture")
			if exit == 4 {
				if code, ok := err.(*ExitError); !ok || code.Code != exit {
					t.Fatalf("hook error: %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}
