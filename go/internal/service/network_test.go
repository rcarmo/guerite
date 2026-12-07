package service

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/rcarmo/guerite/go/internal/docker"
)

func TestNetworkPlanPreservesPriorityAndNegotiatedLimits(t *testing.T) {
	tests := []struct {
		name     string
		api      int
		networks string
		want     string
	}{
		{"nonzero priority on old API", 47, `{"main":{"GwPriority":2}}`, "requires Docker API 1.48"},
		{"legacy name for priority", 48, `{"main":{"GatewayPriority":-4}}`, ""},
		{"malformed priority", 48, `{"main":{"GwPriority":2.5}}`, "invalid gateway priority"},
		{"multiple networks on old API", 43, `{"main":{},"peer":{}}`, "requires Docker API 1.44"},
		{"old endpoint MAC", 24, `{"main":{"MacAddress":"02:00:00:00:11:02"}}`, "requires Docker API 1.25"},
		{"old driver options", 31, `{"main":{"DriverOpts":{"opaque":"value"}}}`, "requires Docker API 1.32"},
		{"wrong IP family", 48, `{"main":{"IPAMConfig":{"IPv4Address":"2001:db8::4"}}}`, "invalid IPv4Address"},
		{"malformed aliases", 48, `{"main":{"Aliases":{"app":"value"}}}`, "malformed Aliases"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p, err := planNetworks(fixtureJSON(t, `{"NetworkSettings":{"Networks":`+tc.networks+`}}`), tc.api)
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("error = %v; want %q", err, tc.want)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := p.endpoints.Object("main")["GwPriority"]; got != int64(-4) {
				t.Fatalf("priority = %v", got)
			}
		})
	}
	p, err := planNetworks(fixtureJSON(t, `{"HostConfig":{"NetworkMode":"none"},"NetworkSettings":{"Networks":{"none":{}}}}`), 56)
	if err != nil || len(p.endpoints) != 0 || p.isolatedMode != "none" {
		t.Fatalf("none plan = %+v, %v", p, err)
	}
	if err := p.verify(fixtureJSON(t, `{"HostConfig":{"NetworkMode":"host"}}`)); err == nil {
		t.Fatal("wrong isolated mode accepted")
	}
	p, err = planNetworks(fixtureJSON(t, `{"NetworkSettings":{"Networks":{"main":{"IPAddress":"198.18.11.20","GlobalIPv6Address":"2001:db8::20"}}}}`), 56)
	if err != nil || len(p.endpoints.Object("main")) != 0 {
		t.Fatalf("dynamically assigned addresses must not become static: %+v, %v", p, err)
	}
}

func TestReplacementNetworkContract(t *testing.T) {
	for _, fault := range []string{"none", "network-start-failure", "wrong-id", "mac-drift", "wrong-ipv4", "wrong-ipv6", "alias-loss", "priority-loss", "late-peer-loss"} {
		t.Run(fault, func(t *testing.T) {
			old := fixtureJSON(t, `{"HostConfig":{"NetworkMode":"main"},"NetworkSettings":{"Networks":{
		"main":{"NetworkID":"net-A","Aliases":["alpha"],"MacAddress":"02:00:00:00:11:01","IPAMConfig":{"IPv4Address":"198.18.11.2","IPv6Address":"2001:db8::4"},"GwPriority":7},
		"peer":{"NetworkID":"net-B","Aliases":["beta"],"GwPriority":-1}
		}}}`)
			liveJSON := `{"Networks":{"main":{"NetworkID":"net-A","Aliases":["alpha","implicit"],"IPAddress":"198.18.11.2","GlobalIPv6Address":"2001:db8:0::4","MacAddress":"02:00:00:00:11:01","GwPriority":7},"peer":{"NetworkID":"net-B","Aliases":["beta"],"GwPriority":-1}}}`
			s := fixtureSettings(t)
			var mu sync.Mutex
			var mutations []string
			oldRunning, newRunning := true, false
			oldName, newName := "app", "app-guerite-new-old"
			server := mockEngineAPI(t, "1.56", func(w http.ResponseWriter, r *http.Request, path string) {
				mu.Lock()
				defer mu.Unlock()
				if r.Method != "GET" {
					mutations = append(mutations, r.Method+" "+path)
				}
				var reply docker.Object
				switch r.Method + " " + path {
				case "POST /containers/old/rename":
					oldName = r.URL.Query().Get("name")
				case "POST /containers/create":
					var payload docker.Object
					if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
						t.Error(err)
					}
					endpoints := payload.Object("NetworkingConfig").Object("EndpointsConfig")
					expected := fixtureJSON(t, `{"main":{"Aliases":["alpha"],"MacAddress":"02:00:00:00:11:01","IPAMConfig":{"IPv4Address":"198.18.11.2","IPv6Address":"2001:db8::4"},"GwPriority":7},"peer":{"Aliases":["beta"],"GwPriority":-1}}`)
					if !equalJSON(endpoints, expected) {
						t.Errorf("create endpoints = %#v; want %#v", endpoints, expected)
					}
					reply = docker.Object{"Id": "replacement"}
				case "POST /containers/old/stop":
					oldRunning = false
				case "POST /containers/replacement/start":
					if oldRunning {
						t.Error("replacement started before original stopped")
					}
					if fault == "network-start-failure" {
						w.WriteHeader(500)
						_, _ = w.Write([]byte(`{"message":"IP address already allocated"}`))
						return
					}
					newRunning = true
				case "POST /containers/replacement/rename":
					newName = r.URL.Query().Get("name")
				case "GET /containers/app/json", "GET /containers/replacement/json":
					reply = inspectJSON("replacement", newName, oldImage, newRunning, nil)
					if newRunning {
						n := fixtureJSON(t, liveJSON)
						main := n.Object("Networks").Object("main")
						switch fault {
						case "wrong-id":
							main["NetworkID"] = "other-network"
						case "mac-drift":
							main["MacAddress"] = "02:00:00:00:11:20"
						case "wrong-ipv4":
							delete(main, "IPAddress")
						case "wrong-ipv6":
							main["GlobalIPv6Address"] = "2001:db8::9"
						case "alias-loss":
							delete(main, "Aliases")
						case "priority-loss":
							main["GwPriority"] = 0.
						case "late-peer-loss":
							if newName == "app" {
								delete(n.Object("Networks"), "peer")
							}
						}
						reply["NetworkSettings"] = n
					}
				case "GET /images/old-image/json":
					reply = docker.Object{"Id": oldImage}
				case "GET /containers/old/json":
					reply = inspectJSON("old", oldName, oldImage, oldRunning, nil)
				case "POST /containers/old/start":
					oldRunning = true
				case "DELETE /containers/replacement":
					newRunning = false
				case "DELETE /containers/old":
					if fault != "none" {
						t.Error("deleted original without network proof")
					}
				default:
					t.Errorf("unexpected Docker call %s %s", r.Method, path)
					http.NotFound(w, r)
					return
				}
				if reply == nil {
					w.WriteHeader(204)
					return
				}
				_ = json.NewEncoder(w).Encode(reply)
			})
			m := fixtureMonitor(t, s, server)
			var log []string
			ok := m.replace(t.Context(), docker.Container{ID: "old", Name: "app", ImageID: oldImage, Data: old}, fixtureRef, oldImage, "recreate", true, &log)
			mu.Lock()
			defer mu.Unlock()
			want := []string{"POST /containers/old/rename", "POST /containers/create", "POST /containers/old/stop", "POST /containers/replacement/start"}
			if fault == "none" {
				want = append(want, "POST /containers/replacement/rename", "DELETE /containers/old")
			} else {
				if fault == "late-peer-loss" {
					want = append(want, "POST /containers/replacement/rename", "POST /containers/replacement/rename")
				}
				want = append(want, "DELETE /containers/replacement", "POST /containers/old/rename", "POST /containers/old/start")
				if !oldRunning || oldName != "app" || !strings.Contains(strings.Join(log, "\n"), "Rolled back app") {
					t.Fatal("old not restored", log)
				}
			}
			if ok != (fault == "none") || !slices.Equal(mutations, want) {
				t.Fatalf("success=%v effects=%q, want %q", ok, mutations, want)
			}
		})
	}
}
