package service

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rcarmo/guerite/go/internal/config"
	"github.com/rcarmo/guerite/go/internal/docker"
	"github.com/rcarmo/guerite/go/internal/state"
)

const (
	fixtureRef = "test.invalid/app:stable"
	oldImage   = "sha256:old-image"
	newImage   = "sha256:new-image"
	allMinutes = "* * * * *"
)

var scanAt = time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC)

type workload struct {
	name                         string
	labels                       map[string]string
	stopped, healthcheck, recent bool
	health                       string
}

func scheduled(name string, actions ...string) workload {
	labels := make(map[string]string, len(actions))
	for _, action := range actions {
		labels["guerite."+action] = allMinutes
	}
	return workload{name: name, labels: labels}
}

func (w workload) label(key, value string) workload { w.labels[key] = value; return w }
func (w workload) unhealthy(recent bool) workload {
	w.healthcheck = true
	w.health = "unhealthy"
	w.recent = recent
	return w
}

type scanCase struct {
	name                      string
	env                       map[string]string
	workloads                 []workload
	newImage                  bool
	pullFails                 bool
	wantSelected, wantEffects []string
	updated, failed           int64
}

func scanCases() []scanCase {
	one := func(action string, env map[string]string, effects ...string) scanCase {
		return scanCase{env: env, workloads: []workload{scheduled("app", action)}, wantSelected: []string{"app"}, wantEffects: effects}
	}
	cases := []scanCase{
		{name: "opt-in requires a scheduling label", workloads: []workload{scheduled("app").label("guerite.scope", "prod")}},
		{name: "label presence selects but invalid cron never acts", workloads: []workload{scheduled("app").label("guerite.restart", "bad cron")}, wantSelected: []string{"app"}},
		{name: "schedule does not match current time", workloads: []workload{scheduled("app").label("guerite.restart", "5 * * * *")}, wantSelected: []string{"app"}},
		{name: "scope then include then exclude", env: map[string]string{"GUERITE_SCOPE": "prod", "GUERITE_INCLUDE_CONTAINERS": "api,aux,dev", "GUERITE_EXCLUDE_CONTAINERS": "aux"},
			workloads: []workload{scheduled("api", "restart").label("guerite.scope", "prod"), scheduled("aux", "restart").label("guerite.scope", "prod"), scheduled("db", "restart").label("guerite.scope", "prod"), scheduled("dev", "restart").label("guerite.scope", "dev"), scheduled("no_scope", "restart")}, wantSelected: []string{"api"}, wantEffects: []string{"restart:id-api"}, updated: 1},
		{name: "multiple labels select once", workloads: []workload{scheduled("app", "update", "restart")}, wantSelected: []string{"app"}, wantEffects: []string{"pull", "restart:id-app"}, updated: 1},
		{name: "swarm skips update even with restart due", workloads: []workload{scheduled("app", "update", "restart").label("com.docker.swarm.service.id", "swarm-id")}, wantSelected: []string{"app"}},
		{name: "swarm allows plain restart", workloads: []workload{scheduled("app", "restart").label("com.docker.swarm.service.id", "swarm-id")}, wantSelected: []string{"app"}, wantEffects: []string{"restart:id-app"}, updated: 1},
		{name: "per-label no-restart false overrides global true", env: map[string]string{"GUERITE_NO_RESTART": "true"}, workloads: []workload{scheduled("app", "restart").label("guerite.no_restart", " OFF ")}, wantSelected: []string{"app"}, wantEffects: []string{"restart:id-app"}, updated: 1},
		{name: "invalid mode uses global value", env: map[string]string{"GUERITE_NO_RESTART": "true"}, workloads: []workload{scheduled("app", "restart").label("guerite.no_restart", "invalid")}, wantSelected: []string{"app"}},
		{name: "monitor only overrides no restart false", workloads: []workload{scheduled("app", "restart").label("guerite.monitor_only", "yes").label("guerite.no_restart", "false")}, wantSelected: []string{"app"}},
		{name: "label no-pull false overrides global true", env: map[string]string{"GUERITE_NO_PULL": "true"}, workloads: []workload{scheduled("app", "update").label("guerite.no_pull", "false")}, wantSelected: []string{"app"}, wantEffects: []string{"pull"}},
		{name: "ignored unmanaged dependency", workloads: []workload{scheduled("app", "restart").label("guerite.depends_on", "db"), {name: "db", stopped: true}}, wantSelected: []string{"app"}, wantEffects: []string{"restart:id-app"}, updated: 1},
		{name: "unhealthy dependency blocks downstream", workloads: []workload{scheduled("api", "restart").label("guerite.depends_on", "db"), scheduled("db").label("guerite.update", "bad").unhealthy(false)}, wantSelected: []string{"db", "api"}},
		{name: "rolling restart takes prerequisite first and suppresses peer", env: map[string]string{"GUERITE_ROLLING_RESTART": "true"}, workloads: []workload{scheduled("api", "restart").label("guerite.depends_on", "db").label("com.docker.compose.project", "p"), scheduled("db", "restart").label("com.docker.compose.project", "p"), scheduled("solo", "restart").label("com.docker.compose.project", "other")}, wantSelected: []string{"api", "db", "solo"}, wantEffects: []string{"restart:id-db", "restart:id-solo"}, updated: 2},
		{name: "healthy prerequisite orders both without rolling", workloads: []workload{scheduled("api", "restart").label("guerite.depends_on", "db"), scheduled("db", "restart")}, wantSelected: []string{"api", "db"}, wantEffects: []string{"restart:id-db", "restart:id-api"}, updated: 2},
		{name: "health grace suppresses restart in same scan", workloads: []workload{scheduled("app", "health_check", "restart").unhealthy(true)}, wantSelected: []string{"app"}},
		{name: "health check without configured test", workloads: []workload{scheduled("app", "health_check")}, wantSelected: []string{"app"}},
		{name: "health beats due scheduled restart", workloads: []workload{scheduled("app", "health_check", "restart").unhealthy(false)}, wantSelected: []string{"app"}, wantEffects: replaceEffects(false), updated: 1},
		{name: "recreate beats due scheduled restart", workloads: []workload{scheduled("app", "recreate", "restart")}, wantSelected: []string{"app"}, wantEffects: replaceEffects(false), updated: 1},
		{name: "update beats recreate and restart", workloads: []workload{scheduled("app", "update", "recreate", "restart")}, newImage: true, wantSelected: []string{"app"}, wantEffects: replaceEffects(true), updated: 1},
		{name: "failed pull counts as failure with notifications", workloads: []workload{scheduled("app", "update")}, pullFails: true, wantSelected: []string{"app"}, wantEffects: []string{"pull"}, failed: 1},
		{name: "failed pull falls through to restart", workloads: []workload{scheduled("app", "update", "restart")}, pullFails: true, wantSelected: []string{"app"}, wantEffects: []string{"pull", "restart:id-app"}, failed: 1, updated: 1},
	}
	for _, item := range []struct {
		name, action string
		env          map[string]string
		pull         bool
		effects      []string
	}{
		{"dry-run blocks restart", "restart", map[string]string{"GUERITE_DRY_RUN": "yes"}, false, nil},
		{"dry-run can pull but never replaces", "update", map[string]string{"GUERITE_DRY_RUN": "true"}, true, []string{"pull"}},
		{"monitor-only can pull but never replaces", "update", map[string]string{"GUERITE_MONITOR_ONLY": "true"}, true, []string{"pull"}},
		{"no-restart can pull but never replaces", "update", map[string]string{"GUERITE_NO_RESTART": "1"}, true, []string{"pull"}},
		{"no-pull blocks image retrieval", "update", map[string]string{"GUERITE_NO_PULL": "true"}, false, nil},
		{"unchanged image does not replace", "update", nil, false, []string{"pull"}},
	} {
		c := one(item.action, item.env, item.effects...)
		c.name = item.name
		c.newImage = item.pull
		cases = append(cases, c)
	}
	return cases
}

func replaceEffects(upgrade bool) []string {
	effects := []string{"rename:id-app:app-guerite-old-id-app", "create:app-guerite-new-id-app", "stop:id-app", "start:replacement", "rename:replacement:app", "remove:id-app"}
	if upgrade {
		return append(append([]string{"pull"}, effects...), "remove-image:"+oldImage)
	}
	return effects
}

type scanOutcome struct {
	Selected []string
	Metrics  map[string]int64
}

type scanEvidence struct {
	Effects, Notices []string
	Containers       map[string][3]string // name, immutable image ID, state
	Known            state.KnownContainers
	Health           map[string]time.Time
	Upgrades         map[string]state.UpgradeState
}

// scenarioEngine models the data the Docker SDK and Go client both observe.
// Every mutation is compared with the ordered, independent expected transcript.
func scenarioEngine(t *testing.T, c scanCase) (string, string, func() scanEvidence) {
	t.Helper()
	var mu sync.Mutex
	var effects, notices []string
	containers := map[string]docker.Object{}
	var order []string
	for _, w := range c.workloads {
		data := inspectJSON("id-"+w.name, w.name, oldImage, !w.stopped, w.labels)
		data.Object("Config")["Image"] = fixtureRef
		data["HostConfig"] = docker.Object{}
		if w.healthcheck {
			data.Object("Config")["Healthcheck"] = docker.Object{"Test": []string{"CMD", "true"}}
		}
		if w.health != "" {
			data.Object("State")["Health"] = docker.Object{"Status": w.health}
		}
		if w.recent {
			data.Object("State")["StartedAt"] = scanAt.Add(-time.Second).Format(time.RFC3339)
		}
		containers["id-"+w.name] = data
		order = append(order, "id-"+w.name)
	}
	find := func(id string) docker.Object {
		if row := containers[id]; row != nil {
			return row
		}
		for _, row := range containers {
			if row.String("Name") == "/"+id {
				return row
			}
		}
		return nil
	}
	var pulled bool
	server := mockEngine(t, func(w http.ResponseWriter, r *http.Request, path string) {
		mu.Lock()
		defer mu.Unlock()
		respond := func(body any) { _ = json.NewEncoder(w).Encode(body) }
		method := r.Method
		switch method + " " + path {
		case "GET /containers/json":
			var filters map[string][]string
			if raw := r.URL.Query().Get("filters"); raw != "" {
				if err := json.Unmarshal([]byte(raw), &filters); err != nil {
					t.Error(err)
				}
			}
			rows := []docker.Object{}
			for _, id := range order {
				row := containers[id]
				if row == nil {
					continue
				}
				if !row.Object("State").Bool("Running") && !slices.Contains([]string{"1", "true", "True"}, r.URL.Query().Get("all")) {
					continue
				}
				labels, _ := row.Object("Config")["Labels"].(map[string]string)
				filter := filters["label"]
				if len(filter) > 0 {
					if _, ok := labels[filter[0]]; !ok {
						continue
					}
				}
				rows = append(rows, docker.Object{"Id": id})
			}
			respond(rows)
			return
		case "POST /images/create":
			effects = append(effects, "pull")
			if q := r.URL.Query(); q.Get("fromImage") != "test.invalid/app" || q.Get("tag") != "stable" {
				t.Error("bad pull coordinates")
			}
			if c.pullFails {
				w.WriteHeader(500)
				respond(docker.Object{"message": "injected pull failure"})
				return
			}
			pulled = true
			respond(docker.Object{"status": "complete"})
			return
		case "POST /containers/create":
			name := r.URL.Query().Get("name")
			effects = append(effects, "create:"+name)
			var body docker.Object
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.String("Image") != fixtureRef {
				t.Error("bad replacement body")
			}
			id := "replacement"
			image := oldImage
			if pulled && c.newImage {
				image = newImage
			}
			row := inspectJSON(id, name, image, false, nil)
			row.Object("Config")["Labels"] = containers["id-app"].Object("Config")["Labels"]
			if body.Object("Healthcheck") != nil {
				row.Object("State")["Health"] = docker.Object{"Status": "healthy"}
			}
			containers[id] = row
			order = append(order, id)
			respond(docker.Object{"Id": id})
			return
		}
		if after, ok := strings.CutPrefix(path, "/images/"); ok {
			if method == "DELETE" {
				effects = append(effects, "remove-image:"+after)
				respond([]any{})
				return
			}
			if ref, ok := strings.CutSuffix(after, "/json"); ok && method == "GET" {
				image := oldImage
				switch ref {
				case fixtureRef:
					if pulled && c.newImage {
						image = newImage
					}
				case "old-image", oldImage:
				case "new-image", newImage:
					image = newImage
				default:
					t.Errorf("unexpected image inspect %s", ref)
				}
				respond(docker.Object{"Id": image, "RepoTags": []string{fixtureRef}})
				return
			}
		}
		if after, ok := strings.CutPrefix(path, "/containers/"); ok {
			id, op, _ := strings.Cut(after, "/")
			row := find(id)
			if row == nil {
				w.WriteHeader(404)
				respond(docker.Object{"message": "not found"})
				return
			}
			switch method + " " + op {
			case "GET json":
				respond(row)
				return
			case "POST restart", "POST start", "POST stop":
				effects = append(effects, op+":"+id)
				row.Object("State")["Running"] = op != "stop"
			case "POST rename":
				name := r.URL.Query().Get("name")
				effects = append(effects, op+":"+id+":"+name)
				row["Name"] = "/" + name
			case "DELETE ":
				effects = append(effects, "remove:"+id)
				delete(containers, id)
			default:
				t.Errorf("unexpected container request %s %s", method, path)
				http.NotFound(w, r)
				return
			}
			w.WriteHeader(204)
			return
		}
		t.Errorf("unexpected engine request %s %s", method, path)
		http.NotFound(w, r)
	})
	notifier := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/notice" || r.Header.Get("Content-Type") != "application/json" {
			t.Error("bad webhook request")
		}
		var body struct{ Title, Message string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || !strings.HasPrefix(body.Title, "Guerite on ") {
			t.Error("bad webhook payload")
		}
		mu.Lock()
		notices = append(notices, body.Message)
		mu.Unlock()
		w.WriteHeader(204)
	})
	noticesHTTP := httptest.NewServer(notifier)
	t.Cleanup(noticesHTTP.Close)
	return server.URL, noticesHTTP.URL, func() scanEvidence {
		mu.Lock()
		defer mu.Unlock()
		rows := map[string][3]string{}
		for id, row := range containers {
			status := "stopped"
			if row.Object("State").Bool("Running") {
				status = "running"
			}
			rows[id] = [3]string{row.String("Name"), row.String("Image"), status}
		}
		return scanEvidence{Effects: slices.Clone(effects), Notices: slices.Clone(notices), Containers: rows}
	}
}

func runScanCase(t *testing.T, c scanCase, python string) (scanOutcome, scanEvidence) {
	t.Helper()
	host, notice, snapshot := scenarioEngine(t, c)
	env := map[string]string{
		"DOCKER_HOST": host, "DOCKER_CONFIG": t.TempDir(), "GUERITE_WEBHOOK_URL": notice + "/notice", "GUERITE_STATE_FILE": filepath.Join(t.TempDir(), "state.json"),
		"GUERITE_NOTIFICATIONS": "update,restart,recreate,health,prune,detect", "GUERITE_TZ": "UTC",
	}
	for k, v := range c.env {
		env[k] = v
	}
	t.Setenv("DOCKER_CONFIG", env["DOCKER_CONFIG"])
	var result scanOutcome
	if python != "" {
		root, err := filepath.Abs("../../..")
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), python, "testdata/scan_oracle.py", host, scanAt.Format(time.RFC3339))
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + t.TempDir(), "PYTHONPATH=" + root, "PYTHONDONTWRITEBYTECODE=1", "LANG=C.UTF-8"}
		for k, v := range env {
			cmd.Env = append(cmd.Env, k+"="+v)
		}
		output, err := cmd.Output()
		if err != nil {
			if exit, ok := err.(*exec.ExitError); ok {
				t.Fatalf("Python scan: %v\n%s", err, exit.Stderr)
			}
			t.Fatal(err)
		}
		if err := json.Unmarshal(output, &result); err != nil {
			t.Fatalf("Python summary: %s (%v)", output, err)
		}
	} else {
		s, err := config.Load(func(k string) (string, bool) { v, ok := env[k]; return v, ok })
		if err != nil {
			t.Fatal(err)
		}
		engine, err := docker.Connect(t.Context(), host)
		if err != nil {
			t.Fatal(err)
		}
		defer engine.Close()
		m, err := New(s, engine)
		if err != nil {
			t.Fatal(err)
		}
		m.clock = func() time.Time { return scanAt }
		selected := m.selectContainers(t.Context())
		for _, row := range selected {
			result.Selected = append(result.Selected, row.Name)
		}
		m.scan(t.Context(), scanAt, selected)
		result.Metrics = map[string]int64{"scans_total": m.metrics.scans.Load(), "scans_skipped": m.metrics.skipped.Load(), "containers_scanned": m.metrics.scanned.Load(), "containers_updated": m.metrics.updated.Load(), "containers_failed": m.metrics.failed.Load()}
	}
	evidence := snapshot()
	store := state.StateStore{Paths: state.StatePathsFromPrimary(env["GUERITE_STATE_FILE"])}
	saved, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	evidence.Known = saved.Known
	evidence.Known.IDs = append([]string{}, evidence.Known.IDs...)
	evidence.Known.Names = append([]string{}, evidence.Known.Names...)
	slices.Sort(evidence.Known.IDs)
	slices.Sort(evidence.Known.Names)
	evidence.Health = saved.HealthBackoff
	evidence.Upgrades = saved.Upgrades
	for id, upgrade := range evidence.Upgrades {
		if upgrade.StartedAt == nil || upgrade.StartedAt.IsZero() {
			t.Fatal("missing upgrade clock", id)
		}
		// Python records wall time for the journal, distinct from the scan tick.
		upgrade.StartedAt = nil
		evidence.Upgrades[id] = upgrade
	}
	if !slices.Equal(result.Selected, c.wantSelected) || !slices.Equal(evidence.Effects, c.wantEffects) {
		t.Fatalf("selected %v, effects %v; want %v, %v", result.Selected, evidence.Effects, c.wantSelected, c.wantEffects)
	}
	if result.Metrics["scans_total"] != 1 || result.Metrics["containers_scanned"] != int64(len(c.wantSelected)) || result.Metrics["containers_failed"] != c.failed || result.Metrics["containers_updated"] != c.updated {
		t.Fatalf("metrics = %v", result.Metrics)
	}
	if !slices.Equal(evidence.Known.Names, sortCopy(c.wantSelected)) {
		t.Fatalf("persisted names %v, expected %v", evidence.Known.Names, c.wantSelected)
	}
	return result, evidence
}

func sortCopy(x []string) []string { out := slices.Clone(x); slices.Sort(out); return out }

func TestScanDecisionMatrix(t *testing.T) {
	for _, c := range scanCases() {
		t.Run(c.name, func(t *testing.T) { runScanCase(t, c, "") })
	}
}

func TestPythonScanParity(t *testing.T) {
	python := os.Getenv("GUERITE_PYTHON")
	if python == "" {
		t.Skip("set GUERITE_PYTHON to the Python oracle interpreter")
	}
	for _, c := range scanCases() {
		t.Run(c.name, func(t *testing.T) {
			goScan, goEvidence := runScanCase(t, c, "")
			pythonScan, pythonEvidence := runScanCase(t, c, python)
			if !slices.Equal(goScan.Selected, pythonScan.Selected) || !reflect.DeepEqual(goScan.Metrics, pythonScan.Metrics) || !reflect.DeepEqual(goEvidence, pythonEvidence) {
				t.Errorf("Go: %+v %+v\nPython: %+v %+v", goScan, goEvidence, pythonScan, pythonEvidence)
			}
		})
	}
}

func TestScanCooldownBoundary(t *testing.T) {
	c := scanCase{workloads: []workload{scheduled("app", "restart")}}
	host, _, snapshot := scenarioEngine(t, c)
	s := fixtureSettings(t)
	s.ActionCooldownSeconds = 120
	engine, err := docker.Connect(t.Context(), host)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	m, err := New(s, engine)
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		offset   time.Duration
		restarts int
	}{{0, 1}, {time.Second, 1}, {119 * time.Second, 1}, {120 * time.Second, 2}} {
		tick := scanAt.Add(step.offset)
		m.scan(t.Context(), tick, m.selectContainers(t.Context()))
		if effects := snapshot().Effects; len(effects) != step.restarts {
			t.Fatalf("cooldown boundary %s: effects %v, want %d restarts", step.offset, effects, step.restarts)
		}
	}
}
