package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"
)

const (
	DefaultExpectedPollSeconds         = int64(60)
	DefaultExpectedGraceSeconds        = int64(120)
	DefaultExpectedStartTimeoutSeconds = int64(30)
	DefaultExpectedStartBackoffSeconds = int64(60)
	DefaultExpectedStartAttemptLimit   = int64(3)
	ExpectedNotifyLabel                = "guerite.expected.notify"
	ExpectedRestartLabel               = "guerite.expected.restart"
	maxExpectedConfigBytes             = 64 << 10
	maxExpectedGraceSeconds            = 31_536_000
	maxExpectedTargets                 = 128
)

type ExpectedContainersConfig struct {
	PollSeconds         int64               `json:"poll_seconds"`
	GraceSeconds        int64               `json:"grace_seconds"`
	StartTimeoutSeconds int64               `json:"start_timeout_seconds"`
	StartBackoffSeconds int64               `json:"start_backoff_seconds"`
	StartAttemptLimit   int64               `json:"start_attempt_limit"`
	Targets             []ExpectedContainer `json:"targets"`
}

type ExpectedContainer struct {
	Name         string `json:"name"`
	GraceSeconds *int64 `json:"grace_seconds,omitempty"`
	Maintenance  bool   `json:"maintenance,omitempty"`
	Recover      bool   `json:"recover,omitempty"`
	NoRestart    bool   `json:"no_restart,omitempty"`
}

func DefaultExpectedContainersConfig() ExpectedContainersConfig {
	return ExpectedContainersConfig{
		PollSeconds:         DefaultExpectedPollSeconds,
		GraceSeconds:        DefaultExpectedGraceSeconds,
		StartTimeoutSeconds: DefaultExpectedStartTimeoutSeconds,
		StartBackoffSeconds: DefaultExpectedStartBackoffSeconds,
		StartAttemptLimit:   DefaultExpectedStartAttemptLimit,
		Targets:             []ExpectedContainer{},
	}
}

func ParseExpectedContainers(raw string) (ExpectedContainersConfig, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return DefaultExpectedContainersConfig(), nil
	}
	if len(raw) > maxExpectedConfigBytes {
		return ExpectedContainersConfig{}, fmt.Errorf("GUERITE_EXPECTED_CONTAINERS exceeds 65536 bytes")
	}
	config := DefaultExpectedContainersConfig()
	decoder := json.NewDecoder(bytes.NewBufferString(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&config); err != nil {
		return ExpectedContainersConfig{}, fmt.Errorf("GUERITE_EXPECTED_CONTAINERS: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return ExpectedContainersConfig{}, fmt.Errorf("GUERITE_EXPECTED_CONTAINERS: multiple JSON values")
		}
		return ExpectedContainersConfig{}, fmt.Errorf("GUERITE_EXPECTED_CONTAINERS: %w", err)
	}
	if err := config.Validate(); err != nil {
		return ExpectedContainersConfig{}, err
	}
	return config, nil
}

func (c ExpectedContainersConfig) Validate() error {
	if c.PollSeconds < 1 || c.PollSeconds > 86400 {
		return fmt.Errorf("GUERITE_EXPECTED_CONTAINERS poll_seconds must be 1..=86400")
	}
	if c.GraceSeconds < 0 || c.GraceSeconds > maxExpectedGraceSeconds {
		return fmt.Errorf("GUERITE_EXPECTED_CONTAINERS grace_seconds exceeds one year")
	}
	if c.StartTimeoutSeconds < 1 || c.StartTimeoutSeconds > 3600 {
		return fmt.Errorf("GUERITE_EXPECTED_CONTAINERS start_timeout_seconds must be 1..=3600")
	}
	if c.StartBackoffSeconds < 1 || c.StartBackoffSeconds > 86400 {
		return fmt.Errorf("GUERITE_EXPECTED_CONTAINERS start_backoff_seconds must be 1..=86400")
	}
	if c.StartAttemptLimit < 1 {
		return fmt.Errorf("GUERITE_EXPECTED_CONTAINERS start_attempt_limit must be positive")
	}
	if len(c.Targets) > maxExpectedTargets {
		return fmt.Errorf("GUERITE_EXPECTED_CONTAINERS supports at most %d targets", maxExpectedTargets)
	}
	seen := make(map[string]bool, len(c.Targets))
	for _, target := range c.Targets {
		if target.Name == "" || strings.TrimSpace(target.Name) != target.Name || !validExpectedName(target.Name) {
			return fmt.Errorf("GUERITE_EXPECTED_CONTAINERS target name must be a non-empty exact Docker name: %q", target.Name)
		}
		if target.GraceSeconds != nil && (*target.GraceSeconds < 0 || *target.GraceSeconds > maxExpectedGraceSeconds) {
			return fmt.Errorf("GUERITE_EXPECTED_CONTAINERS target %s grace_seconds exceeds one year", target.Name)
		}
		if seen[target.Name] {
			return fmt.Errorf("GUERITE_EXPECTED_CONTAINERS contains duplicate target name %s", target.Name)
		}
		seen[target.Name] = true
	}
	return nil
}

func validExpectedName(name string) bool {
	for i, r := range name {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			continue
		}
		if i > 0 && (r == '_' || r == '.' || r == '-') {
			continue
		}
		return false
	}
	return name != ""
}

func (c ExpectedContainersConfig) PollInterval() time.Duration {
	return time.Duration(c.PollSeconds) * time.Second
}
func (c ExpectedContainersConfig) Grace(target ExpectedContainer) time.Duration {
	seconds := c.GraceSeconds
	if target.GraceSeconds != nil {
		seconds = *target.GraceSeconds
	}
	return time.Duration(seconds) * time.Second
}
