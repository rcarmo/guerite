package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/rcarmo/guerite/go/internal/docker"
	"github.com/rcarmo/guerite/go/internal/state"
)

func (m *Monitor) hook(ctx context.Context, c docker.Container, key, phase, timeoutKey string, log *[]string) {
	if !m.settings.LifecycleHooksEnabled || m.settings.DryRun {
		return
	}
	label := c.Labels()
	cmd := label[key]
	if cmd == "" {
		return
	}
	secondsLimit := m.settings.HookTimeoutSeconds
	if n, err := strconv.ParseInt(strings.TrimSpace(label[timeoutKey]), 10, 64); timeoutKey != "" && err == nil && n > 0 {
		secondsLimit = n
	}
	ctx, cancel := context.WithTimeout(ctx, seconds(secondsLimit))
	defer cancel()
	if err := m.docker.Hook(ctx, c.ID, cmd); err != nil {
		var exit *docker.ExitError
		if errors.As(err, &exit) {
			m.updateLog(log, true, "%s hook failed for %s (exit %d)", phase, c.Name, exit.Code)
		} else {
			m.updateLog(log, true, "%s hook failed for %s: %v", phase, c.Name, err)
		}
	}
}

func (m *Monitor) backoff(ctx context.Context, c docker.Container, log *[]string, notify bool) {
	until := m.policy.RestartDeadline(c.ID, base(c), m.clock())
	m.backoffUntil(c.Name, c.ID, until, log, notify)
}
func (m *Monitor) backoffUntil(name, id string, until time.Time, log *[]string, notify bool) {
	if notify && !until.IsZero() && !m.backoffWarned[id] {
		m.backoffWarned[id] = true
		m.updateLog(log, true, "Recreate for %s deferred until %s after repeated failures", name, until.Format("2006-01-02T15:04:05.999999-07:00"))
	}
}
func (m *Monitor) failure(c docker.Container, name, action string, err error, notify bool, log *[]string) {
	record := m.policy.RegisterRestartFailure(c.ID, name, m.clock(), state.RestartPolicy{HealthBackoffSeconds: m.settings.HealthBackoffSeconds, RetryLimit: m.settings.RestartRetryLimit}, state.Action(action))
	slog.Warn("Container action failed", "action", action, "container", name, "error", err)
	m.updateLog(log, notify, "Failed to restart %s: %v", name, err)
	m.backoffUntil(name, c.ID, record.BackoffUntil, log, notify)
}

func (m *Monitor) track(id string, upgrade state.UpgradeState) error {
	m.upgrades[id] = upgrade
	return m.store.SaveUpgrades(m.upgrades)
}

func endpoint(o docker.Object) docker.Object {
	out := docker.Object{}
	if aliases := o.Strings("Aliases"); len(aliases) > 0 {
		out["Aliases"] = aliases
	}
	if opts := o.Object("DriverOpts"); len(opts) > 0 {
		out["DriverOpts"] = opts
	}
	if mac := o.String("MacAddress"); mac != "" {
		out["MacAddress"] = mac
	}
	ipam := docker.Object{}
	for _, key := range []string{"IPv4Address", "IPv6Address"} {
		if value := o.Object("IPAMConfig").String(key); value != "" {
			ipam[key] = value
		}
	}
	if ips := o.Object("IPAMConfig")["LinkLocalIPs"]; ips != nil {
		ipam["LinkLocalIPs"] = ips
	}
	if len(ipam) > 0 {
		out["IPAMConfig"] = ipam
	}
	links := map[string]string{}
	for name, alias := range o.Object("Links") {
		if value, ok := alias.(string); ok {
			links[name] = value
		}
	}
	for _, link := range o.Strings("Links") {
		name, alias, found := strings.Cut(link, ":")
		if !found {
			alias = name
		}
		links[name] = alias
	}
	if len(links) > 0 {
		items := make([]string, 0, len(links))
		for _, name := range keys(links) {
			items = append(items, name+":"+links[name])
		}
		out["Links"] = items
	}
	return out
}

func createBody(c docker.Container, ref string, networks docker.Object) (docker.Object, error) {
	body := docker.Object{"Image": ref}
	cfg := c.Data.Object("Config")
	body["AttachStdout"], body["AttachStderr"] = true, true
	body["NetworkDisabled"], body["Tty"], body["OpenStdin"] = false, false, false
	body["StdinOnce"], body["AttachStdin"] = cfg.Bool("OpenStdin"), cfg.Bool("OpenStdin")
	for _, key := range []string{"Cmd", "Domainname", "Entrypoint", "Env", "Healthcheck", "Hostname", "Labels", "MacAddress", "NetworkDisabled", "ExposedPorts", "Shell", "OpenStdin", "StopSignal", "StopTimeout", "Tty", "User", "Volumes", "WorkingDir"} {
		if v := cfg[key]; v != nil {
			body[key] = v
		}
	}
	if len(cfg.Strings("Env")) == 0 {
		delete(body, "Env")
	}
	host, err := preserveVolumes(c.Data)
	if err != nil {
		return nil, err
	}
	if host != nil {
		body["HostConfig"] = host
		if runtime := host["Runtime"]; runtime != nil {
			body["Runtime"] = runtime
		}
	}
	if ports := docker.AsObject(body["ExposedPorts"]); ports != nil {
		qualified := docker.Object{}
		for key := range ports {
			if !strings.Contains(key, "/") {
				key += "/tcp"
			}
			qualified[key] = docker.Object{}
		}
		body["ExposedPorts"] = qualified
	}
	if len(networks) > 0 {
		values := docker.Object{}
		for name, net := range networks {
			values[name] = endpoint(docker.AsObject(net))
		}
		body["NetworkingConfig"] = docker.Object{"EndpointsConfig": values}
	}
	return body, nil
}

func short8(id string) string { return id[:min(8, len(id))] }
func (m *Monitor) prove(ctx context.Context, id, name string) (docker.Container, error) {
	live, err := m.docker.Inspect(ctx, id)
	if err != nil {
		return docker.Container{}, err
	}
	if live.ID != id || live.Name != name {
		return docker.Container{}, fmt.Errorf("container %s no longer has expected identity %s", state.ShortContainerID(id), name)
	}
	return live, nil
}
func (m *Monitor) proveImage(ctx context.Context, id, name, image string) (docker.Container, error) {
	live, err := m.prove(ctx, id, name)
	if err != nil {
		return docker.Container{}, err
	}
	if image == "" || live.ImageID != image {
		return docker.Container{}, fmt.Errorf("container %s no longer has the expected image", state.ShortContainerID(id))
	}
	return live, nil
}

func runningMatches(c docker.Container, want bool) bool {
	running, known := c.Data.Object("State")["Running"].(bool)
	return known && running == want
}

func (m *Monitor) removeProven(ctx context.Context, id, name, image string, force bool) error {
	live, err := m.proveImage(ctx, id, name, image)
	if err != nil {
		return err
	}
	if !force && !runningMatches(live, false) {
		return errors.New("old container is not proven stopped")
	}
	return m.docker.Remove(ctx, id, force)
}

func (m *Monitor) replace(ctx context.Context, c docker.Container, ref, target, action string, notify bool, log *[]string) bool {
	name := base(c)
	if name == "" || c.ID == "" {
		return false
	}
	networks := c.Data.Object("NetworkSettings").Object("Networks")
	body, planErr := createBody(c, ref, networks)
	if planErr != nil {
		m.failure(c, name, action, planErr, notify, log)
		return false
	}
	oldName, newName := name+"-guerite-old-"+short8(c.ID), name+"-guerite-new-"+short8(c.ID)
	expectedImage := target
	if expectedImage == "" {
		expectedImage = c.ImageID
	}
	journal := action == "update" && target != ""
	var record state.UpgradeState
	if journal {
		old := m.image(ctx, c).String("Id")
		started := m.clock()
		record = state.UpgradeState{Status: "in-progress", BaseName: name, OriginalImageID: old, TargetImageID: target, StartedAt: &started}
		prior, exists := m.upgrades[c.ID]
		if err := m.track(c.ID, record); err != nil {
			if exists {
				m.upgrades[c.ID] = prior
			} else {
				delete(m.upgrades, c.ID)
			}
			slog.Error("Refusing upgrade without a persisted journal", "error", err)
			return false
		}
	}
	mounts, _ := c.Data["Mounts"].([]any)
	for _, raw := range mounts {
		mount := docker.AsObject(raw)
		if driver := mount.String("Driver"); mount.String("Type") == "volume" && driver != "" && driver != "local" {
			m.updateLog(log, notify, "Volume driver %s for %s at %s", driver, c.Name, mount.String("Destination"))
		}
	}
	var oldRenamed, promoted, unprovenReplacement bool
	var newID string
	var healthFailed bool
	verifyStoppedReplacement := func() error {
		item, err := m.proveImage(ctx, newID, newName, expectedImage)
		if err != nil || !runningMatches(item, false) {
			unprovenReplacement = true
			return errors.New("replacement identity, image or stopped state could not be verified before start")
		}
		return nil
	}
	operation := func() error {
		m.hook(ctx, c, m.settings.PreUpdateLabel, "pre-update", m.settings.PreUpdateTimeoutLabel, log)
		if err := m.docker.Rename(ctx, c.ID, oldName); err != nil {
			return err
		}
		oldRenamed = true
		var err error
		newID, err = m.docker.Create(ctx, newName, body)
		if err != nil {
			return err
		}
		if newID == c.ID {
			newID = ""
			return errors.New("Docker returned the old container ID for a replacement")
		}
		if err := verifyStoppedReplacement(); err != nil {
			return err
		}
		if notify {
			image := m.image(ctx, c).String("Id")
			display := "unknown"
			if image != "" {
				display = state.ShortContainerID(image)
			}
			m.updateLog(log, true, "Stopping container %s (%s)", name, display)
		}
		if err := m.docker.Stop(ctx, c.ID, m.settings.StopTimeoutSeconds); err != nil {
			slog.Warn("Could not stop old container", "name", name, "error", err)
			return err
		}
		if err := m.attachNetworks(ctx, newID, networks); err != nil {
			return err
		}
		if err := verifyStoppedReplacement(); err != nil {
			return err
		}
		if err := m.docker.Start(ctx, newID); err != nil {
			return err
		}
		if len(c.Data.Object("Config").Object("Healthcheck")) > 0 {
			status, ok := m.waitHealthy(ctx, newID, newName)
			if !ok {
				healthFailed = true
				return fmt.Errorf("new container unhealthy after recreate (status=%s)", status)
			}
		}
		ready, err := m.proveImage(ctx, newID, newName, expectedImage)
		if err != nil || !runningMatches(ready, true) {
			return errors.New("replacement was not proven running before promotion")
		}
		if err := m.docker.Rename(ctx, newID, name); err != nil {
			return err
		}
		promoted = true
		live, err := m.docker.Inspect(ctx, name)
		if err != nil || live.ID != newID || live.Name != name || !runningMatches(live, true) || live.ImageID != expectedImage {
			return errors.New("replacement identity, image or running state could not be verified")
		}
		m.created[newID] = true
		m.updateLog(log, notify, "Created container %s (%s)", name, ref)
		if err := m.removeProven(ctx, c.ID, oldName, c.ImageID, false); err != nil {
			slog.Warn("Keeping old container for later recovery", "name", oldName, "error", err)
		}
		m.policy.ClearRestartFailure(c.ID, name)
		if m.settings.LifecycleHooksEnabled && c.Labels()[m.settings.PostUpdateLabel] != "" {
			m.hook(ctx, live, m.settings.PostUpdateLabel, "post-update", m.settings.PostUpdateTimeoutLabel, log)
		}
		return nil
	}
	if err := operation(); err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		cleanupID := newID
		if unprovenReplacement {
			cleanupID = ""
		}
		ok := m.rollback(cleanup, c, name, oldName, cleanupID, newName, expectedImage, oldRenamed, promoted) && !unprovenReplacement
		if ok {
			detail := "recreate failed: " + err.Error()
			if healthFailed {
				detail = "new container never became healthy"
			}
			m.updateLog(log, notify, "Rolled back %s; %s", name, detail)
		} else {
			old, newDisplay := "original", "none"
			if oldRenamed {
				old = oldName
			}
			if newID != "" {
				newDisplay = state.ShortContainerID(newID)
			}
			m.updateLog(log, notify, "CRITICAL: Rollback failed for %s (old=%s, new=%s) - check container state manually", name, old, newDisplay)
		}
		m.failure(c, name, action, err, notify, log)
		if journal {
			record.Status = "failed"
			if err := m.track(c.ID, record); err != nil {
				slog.Error("Could not record upgrade failure", "error", err)
			}
		}
		return false
	}
	if journal {
		record.Status = "completed"
		if err := m.track(c.ID, record); err != nil {
			slog.Error("Could not record completed upgrade", "error", err)
		}
	}
	return true
}

func (m *Monitor) waitHealthy(ctx context.Context, id, name string) (string, bool) {
	ctx, cancel := context.WithTimeout(ctx, seconds(m.settings.HealthCheckTimeoutSeconds))
	defer cancel()
	status := "None"
	for ctx.Err() == nil {
		if live, err := m.prove(ctx, id, name); err == nil {
			status = live.Health()
			switch status {
			case "", "healthy":
				return status, live.Running()
			case "unhealthy":
				return status, false
			}
		}
		if !wait(ctx, 2*time.Second) {
			break
		}
	}
	return status, false
}

func (m *Monitor) rollback(ctx context.Context, old docker.Container, name, oldName, newID, newName, image string, oldRenamed, promoted bool) bool {
	oldID := old.ID
	ok := true
	if newID != "" {
		expected := newName
		if promoted {
			expected = name
			if _, err := m.proveImage(ctx, newID, name, image); err == nil && m.docker.Rename(ctx, newID, newName) == nil {
				expected = newName
			}
		}
		if err := m.removeProven(ctx, newID, expected, image, true); err != nil && !docker.NotFound(err) {
			failed := name + "-guerite-failed-" + short8(newID)
			if _, err := m.proveImage(ctx, newID, expected, image); err != nil || m.docker.Rename(ctx, newID, failed) != nil || m.removeProven(ctx, newID, failed, image, true) != nil {
				ok = false
			}
		}
	}
	if oldRenamed {
		if _, err := m.proveImage(ctx, oldID, oldName, old.ImageID); err != nil || m.docker.Rename(ctx, oldID, name) != nil {
			return false
		}
		if err := m.docker.Start(ctx, oldID); err != nil {
			slog.Warn("Restored container name but start failed", "name", name, "error", err)
			return false
		}
	}
	return ok
}

func (m *Monitor) attachNetworks(ctx context.Context, id string, networks docker.Object) error {
	var attached []string
	for _, name := range keys(networks) {
		data := docker.AsObject(networks[name])
		if data.String("MacAddress") == "" {
			continue
		}
		if err := m.docker.ConnectNetwork(ctx, name, id, endpoint(data)); err != nil {
			for _, network := range attached {
				_ = m.docker.DisconnectNetwork(ctx, network, id)
			}
			return err
		}
		attached = append(attached, name)
	}
	return nil
}
