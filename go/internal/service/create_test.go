package service

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"testing"

	"github.com/rcarmo/guerite/go/internal/docker"
)

func fixtureJSON(t *testing.T, data string) docker.Object {
	t.Helper()
	var out docker.Object
	if err := json.Unmarshal([]byte(data), &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestCreatePreservesVolumeIdentityAndOptions(t *testing.T) {
	attrs := fixtureJSON(t, `{
	  "Config":{"Volumes":{"/data":{},"/cache":{},"/existing":{}}},
	  "HostConfig":{"Binds":["existing-volume:/existing:ro"],"AutoRemove":false,"Memory":0,"Mounts":[]},
	  "Mounts":[
	    {"Type":"volume","Name":"anonymous.id","Destination":"/data","Mode":"rw,nocopy","RW":true},
	    {"Type":"volume","Name":"shared-cache","Destination":"/cache","Mode":"ro","RW":false},
	    {"Type":"volume","Name":"existing-volume","Destination":"/existing","RW":false}
	  ]}`)
	body, err := createBody(docker.Container{Data: attrs}, fixtureRef, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := fixtureJSON(t, `{"Binds":["existing-volume:/existing:ro"],"AutoRemove":false,"Memory":0,"Mounts":[
	  {"Type":"volume","Source":"shared-cache","Target":"/cache","ReadOnly":true},
	  {"Type":"volume","Source":"anonymous.id","Target":"/data","ReadOnly":false,"VolumeOptions":{"NoCopy":true}}
	]}`)
	if !equalJSON(body["HostConfig"], want) {
		t.Fatalf("host config = %#v; want %#v", body["HostConfig"], want)
	}
	if got := attrs.Object("HostConfig")["Mounts"].([]any); len(got) != 0 {
		t.Fatal("rewrote inspect data", got)
	}
}

func TestUnsafeVolumePlansFailClosed(t *testing.T) {
	cases := map[string]string{
		"missing inspect source":                 `{"Config":{"Volumes":{"/data":{}}}}`,
		"missing name":                           `{"Mounts":[{"Type":"volume","Destination":"/data"}]}`,
		"wrong name":                             `{"Mounts":[{"Type":"volume","Name":"trusted","Destination":"/data"}],"HostConfig":{"Mounts":[{"Type":"volume","Source":"other","Target":"/data"}]}}`,
		"bind removes nocopy":                    `{"Mounts":[{"Type":"volume","Name":"trusted","Destination":"/data","Mode":"nocopy"}],"HostConfig":{"Binds":["trusted:/data:rw"]}}`,
		"conflicting readonly":                   `{"Mounts":[{"Type":"volume","Name":"trusted","Destination":"/data","Mode":"ro","RW":true}]}`,
		"proven volume overridden by bind kind":  `{"Mounts":[{"Type":"volume","Name":"trusted","Destination":"/data"}],"HostConfig":{"Mounts":[{"Type":"bind","Source":"/path","Target":"/data"}]}}`,
		"unknown option on reconstructed volume": `{"Mounts":[{"Type":"volume","Name":"trusted","Destination":"/data","Mode":"z"}]}`,
		"duplicate inspect target":               `{"Mounts":[{"Type":"volume","Name":"trusted","Destination":"/data"},{"Type":"volume","Name":"other","Destination":"/data"}]}`,
		"duplicate host target across forms":     `{"Mounts":[{"Type":"volume","Name":"trusted","Destination":"/data"}],"HostConfig":{"Binds":["trusted:/data"],"Mounts":[{"Type":"volume","Source":"trusted","Target":"/data"}]}}`,
		"not an array":                           `{"Mounts":{"Type":"volume"}}`,
		"host config not an object":              `{"HostConfig":true}`,
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			attrs := fixtureJSON(t, data)
			if _, err := createBody(docker.Container{Data: attrs}, fixtureRef, nil); err == nil {
				t.Fatal("accepted unsafe mount plan")
			}
		})
	}
}

func TestUnsafeVolumePlanNeverRenamesOrWritesJournal(t *testing.T) {
	s := fixtureSettings(t)
	server := mockEngine(t, func(w http.ResponseWriter, r *http.Request, path string) {
		t.Errorf("unexpected Engine request %s %s", r.Method, path)
		http.NotFound(w, r)
	})
	m := fixtureMonitor(t, s, server)
	c := docker.Container{ID: "id-app", Name: "app", ImageID: oldImage, Data: fixtureJSON(t, `{"Config":{"Volumes":{"/data":{}}}}`)}
	var log []string
	if m.replace(t.Context(), c, fixtureRef, newImage, "update", true, &log) || len(m.upgrades) != 0 {
		t.Fatal("entered lifecycle without a safe mount plan")
	}
	if len(log) == 0 || !strings.Contains(log[0], "missing inspect volume source") {
		t.Fatal("missing actionable failure", log)
	}
}

func TestPythonCreateParity(t *testing.T) {
	py := os.Getenv("GUERITE_PYTHON")
	if py == "" {
		t.Skip("set GUERITE_PYTHON to the Python oracle interpreter")
	}
	fixtures := map[string]string{
		"sparse":                                 `{}`,
		"explicit false zero and empty values":   `{"Config":{"Hostname":"app","OpenStdin":false,"Tty":false,"Env":[],"NetworkDisabled":false,"StopTimeout":0,"User":"","Labels":{},"ExposedPorts":{}},"HostConfig":{"ReadonlyRootfs":false,"Memory":0,"Binds":[],"CpuCount":null}}`,
		"process, health and passthrough":        `{"Config":{"Hostname":"app","WorkingDir":"/srv","Cmd":["serve","--test"],"Entrypoint":["/entry"],"OpenStdin":true,"Tty":true,"Env":["KEY=value"],"Healthcheck":{"Test":["CMD","true"],"Interval":1000000000,"Retries":2},"StopSignal":"SIGTERM","Shell":["sh","-c"]},"HostConfig":{"CpuShares":50,"Runtime":"runc","Binds":["/daemon-dir:/app:ro"]}}`,
		"protocol ports":                         `{"Config":{"ExposedPorts":{"8080/tcp":{},"5353/udp":{},"3030/sctp":{},"9090":{}},"OpenStdin":false,"Tty":false}}`,
		"network with links and static identity": `{"Config":{"OpenStdin":false,"Tty":false},"NetworkSettings":{"Networks":{"test-net":{"Aliases":["app"],"Links":["db:dbalias","console"],"IPAMConfig":{"IPv4Address":"192.0.2.2","IPv6Address":"2001:db8::7","LinkLocalIPs":["169.254.1.1"]},"DriverOpts":{"example":"test"},"MacAddress":"02:42:00:00:00:10"}}}}`,
		"empty endpoint options":                 `{"NetworkSettings":{"Networks":{"test-net":{"Aliases":[],"Links":[],"MacAddress":"","DriverOpts":{},"IPAMConfig":{"IPv4Address":"","IPv6Address":""}}}}}`,
	}
	for name, data := range fixtures {
		t.Run(name, func(t *testing.T) {
			attrs := fixtureJSON(t, data)
			req, _ := json.Marshal(docker.Object{"command": "build", "attrs": attrs, "image": fixtureRef})
			cmd := exec.CommandContext(t.Context(), py, "../../../rust/create-config/tests/python_oracle.py")
			cmd.Env = append(os.Environ(), "PYTHONDONTWRITEBYTECODE=1")
			cmd.Stdin = bytes.NewReader(req)
			output, err := cmd.Output()
			if err != nil {
				if exit, ok := err.(*exec.ExitError); ok {
					t.Fatalf("oracle: %v\n%s", err, exit.Stderr)
				}
				t.Fatal(err)
			}
			expected := fixtureJSON(t, string(output)).Object("engine")
			// SDK omits Shell from older APIs; Engine still accepts the inspect field.
			if shell := attrs.Object("Config")["Shell"]; shell != nil {
				expected["Shell"] = shell
			}
			for k, v := range expected.Object("Healthcheck") {
				if v == nil {
					delete(expected.Object("Healthcheck"), k)
				}
			}
			for k, v := range expected {
				if v == nil {
					delete(expected, k)
				}
			}
			// The Rust oracle also normalizes the Python SDK's repeated protocol
			// suffix for already-qualified ports. Compare the source port keys.
			if ports := attrs.Object("Config").Object("ExposedPorts"); ports != nil {
				qualified := docker.Object{}
				for key, value := range ports {
					if !strings.Contains(key, "/") {
						key += "/tcp"
					}
					qualified[key] = value
				}
				expected["ExposedPorts"] = qualified
			}
			if env, ok := expected["Env"].([]any); ok && len(env) == 0 {
				delete(expected, "Env")
			}
			network, err := planNetworks(attrs, 45)
			if err != nil {
				t.Fatal(err)
			}
			actual, err := createBody(docker.Container{Data: attrs}, fixtureRef, network.endpoints)
			if err != nil {
				t.Fatal(err)
			}
			if !equalJSON(actual, expected) {
				got, _ := json.Marshal(actual)
				want, _ := json.Marshal(expected)
				t.Errorf("got %s\nwant %s", got, want)
			}
		})
	}
}

func equalJSON(a, b any) bool {
	var x, y any
	left, err := json.Marshal(a)
	if err != nil {
		return false
	}
	right, err := json.Marshal(b)
	return err == nil && json.Unmarshal(left, &x) == nil && json.Unmarshal(right, &y) == nil && reflect.DeepEqual(x, y)
}
