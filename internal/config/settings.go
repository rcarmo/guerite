// Package config loads the same environment variables as the Python monitor.
package config

import (
	"errors"
	"os"
	"strings"
)

// Settings mirrors the Python configuration names and defaults. Do not log
// the struct: some fields contain notification and HTTP credentials.
type Settings struct {
	DockerHost                  string   `json:"docker_host"`
	UpdateLabel                 string   `json:"update_label"`
	RestartLabel                string   `json:"restart_label"`
	RecreateLabel               string   `json:"recreate_label"`
	HealthLabel                 string   `json:"health_label"`
	HealthBackoffSeconds        int64    `json:"health_backoff_seconds"`
	HealthCheckTimeoutSeconds   int64    `json:"health_check_timeout_seconds"`
	PruneTimeoutSeconds         *int64   `json:"prune_timeout_seconds"`
	Notifications               []string `json:"notifications"`
	Timezone                    string   `json:"timezone"`
	PushoverToken               *string  `json:"pushover_token"`
	PushoverUser                *string  `json:"pushover_user"`
	PushoverAPI                 string   `json:"pushover_api"`
	WebhookURL                  *string  `json:"webhook_url"`
	DryRun                      bool     `json:"dry_run"`
	LogLevel                    string   `json:"log_level"`
	StateFile                   string   `json:"state_file"`
	PruneCron                   *string  `json:"prune_cron"`
	RollbackGraceSeconds        int64    `json:"rollback_grace_seconds"`
	RestartRetryLimit           int64    `json:"restart_retry_limit"`
	DependsLabel                string   `json:"depends_label"`
	ActionCooldownSeconds       int64    `json:"action_cooldown_seconds"`
	UpgradeStallTimeoutSeconds  int64    `json:"upgrade_stall_timeout_seconds"`
	DockerConnectRetries        int64    `json:"docker_connect_retries"`
	DockerConnectBackoffSeconds int64    `json:"docker_connect_backoff_seconds"`
	MonitorOnly                 bool     `json:"monitor_only"`
	NoPull                      bool     `json:"no_pull"`
	NoRestart                   bool     `json:"no_restart"`
	MonitorOnlyLabel            string   `json:"monitor_only_label"`
	NoPullLabel                 string   `json:"no_pull_label"`
	NoRestartLabel              string   `json:"no_restart_label"`
	ScopeLabel                  string   `json:"scope_label"`
	Scope                       *string  `json:"scope"`
	IncludeContainers           []string `json:"include_containers"`
	ExcludeContainers           []string `json:"exclude_containers"`
	RollingRestart              bool     `json:"rolling_restart"`
	StopTimeoutSeconds          *int64   `json:"stop_timeout_seconds"`
	LifecycleHooksEnabled       bool     `json:"lifecycle_hooks_enabled"`
	HookTimeoutSeconds          int64    `json:"hook_timeout_seconds"`
	PreCheckLabel               string   `json:"pre_check_label"`
	PreUpdateLabel              string   `json:"pre_update_label"`
	PostUpdateLabel             string   `json:"post_update_label"`
	PostCheckLabel              string   `json:"post_check_label"`
	PreUpdateTimeoutLabel       string   `json:"pre_update_timeout_label"`
	PostUpdateTimeoutLabel      string   `json:"post_update_timeout_label"`
	HTTPAPIEnabled              bool     `json:"http_api_enabled"`
	HTTPAPIHost                 string   `json:"http_api_host"`
	HTTPAPIPort                 int64    `json:"http_api_port"`
	HTTPAPIToken                *string  `json:"http_api_token"`
	HTTPAPIMetrics              bool     `json:"http_api_metrics"`
	RunOnce                     bool     `json:"run_once"`
	ExpectedContainers          string   `json:"-"`
}

// Load reads the environment through lookup. A nil lookup uses os.LookupEnv.
// A valid Python integer outside signed 64-bit range returns an error rather
// than silently substituting a default. No error reveals an input value.
func Load(lookup func(string) (string, bool)) (Settings, error) {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	r := envReader{lookup: lookup}
	settings := Settings{
		DockerHost:                  r.raw("DOCKER_HOST", "unix://var/run/docker.sock"),
		UpdateLabel:                 r.raw("GUERITE_UPDATE_LABEL", "guerite.update"),
		RestartLabel:                r.raw("GUERITE_RESTART_LABEL", "guerite.restart"),
		RecreateLabel:               r.raw("GUERITE_RECREATE_LABEL", "guerite.recreate"),
		HealthLabel:                 r.raw("GUERITE_HEALTH_CHECK_LABEL", "guerite.health_check"),
		HealthBackoffSeconds:        r.integer("GUERITE_HEALTH_CHECK_BACKOFF_SECONDS", 300),
		HealthCheckTimeoutSeconds:   r.integer("GUERITE_HEALTH_CHECK_TIMEOUT_SECONDS", 120),
		PruneTimeoutSeconds:         r.optionalInteger("GUERITE_PRUNE_TIMEOUT_SECONDS", intPointer(300)),
		Notifications:               r.notifications("GUERITE_NOTIFICATIONS", "update"),
		Timezone:                    r.raw("GUERITE_TZ", "UTC"),
		PushoverToken:               r.optionalRaw("GUERITE_PUSHOVER_TOKEN"),
		PushoverUser:                r.optionalRaw("GUERITE_PUSHOVER_USER"),
		PushoverAPI:                 r.raw("GUERITE_PUSHOVER_API", "https://api.pushover.net/1/messages.json"),
		WebhookURL:                  r.trimmed("GUERITE_WEBHOOK_URL", nil),
		DryRun:                      r.boolean("GUERITE_DRY_RUN", false),
		LogLevel:                    strings.ToUpper(r.raw("GUERITE_LOG_LEVEL", "INFO")),
		StateFile:                   r.raw("GUERITE_STATE_FILE", "/tmp/guerite_state.json"),
		PruneCron:                   r.trimmed("GUERITE_PRUNE_CRON", nil),
		RollbackGraceSeconds:        r.integer("GUERITE_ROLLBACK_GRACE_SECONDS", 3600),
		RestartRetryLimit:           r.integer("GUERITE_RESTART_RETRY_LIMIT", 3),
		DependsLabel:                r.raw("GUERITE_DEPENDS_LABEL", "guerite.depends_on"),
		ActionCooldownSeconds:       r.integer("GUERITE_ACTION_COOLDOWN_SECONDS", 60),
		UpgradeStallTimeoutSeconds:  r.integer("GUERITE_UPGRADE_STALL_TIMEOUT_SECONDS", 1800),
		DockerConnectRetries:        r.integer("GUERITE_DOCKER_CONNECT_RETRIES", 5),
		DockerConnectBackoffSeconds: r.integer("GUERITE_DOCKER_CONNECT_BACKOFF_SECONDS", 5),
		MonitorOnly:                 r.boolean("GUERITE_MONITOR_ONLY", false),
		NoPull:                      r.boolean("GUERITE_NO_PULL", false),
		NoRestart:                   r.boolean("GUERITE_NO_RESTART", false),
		MonitorOnlyLabel:            r.raw("GUERITE_MONITOR_ONLY_LABEL", "guerite.monitor_only"),
		NoPullLabel:                 r.raw("GUERITE_NO_PULL_LABEL", "guerite.no_pull"),
		NoRestartLabel:              r.raw("GUERITE_NO_RESTART_LABEL", "guerite.no_restart"),
		ScopeLabel:                  r.raw("GUERITE_SCOPE_LABEL", "guerite.scope"),
		Scope:                       r.trimmed("GUERITE_SCOPE", nil),
		IncludeContainers:           r.words("GUERITE_INCLUDE_CONTAINERS", ""),
		ExcludeContainers:           r.words("GUERITE_EXCLUDE_CONTAINERS", ""),
		RollingRestart:              r.boolean("GUERITE_ROLLING_RESTART", false),
		StopTimeoutSeconds:          r.optionalInteger("GUERITE_STOP_TIMEOUT_SECONDS", nil),
		LifecycleHooksEnabled:       r.boolean("GUERITE_LIFECYCLE_HOOKS", false),
		HookTimeoutSeconds:          r.integer("GUERITE_HOOK_TIMEOUT_SECONDS", 60),
		PreCheckLabel:               r.raw("GUERITE_PRE_CHECK_LABEL", "guerite.lifecycle.pre_check"),
		PreUpdateLabel:              r.raw("GUERITE_PRE_UPDATE_LABEL", "guerite.lifecycle.pre_update"),
		PostUpdateLabel:             r.raw("GUERITE_POST_UPDATE_LABEL", "guerite.lifecycle.post_update"),
		PostCheckLabel:              r.raw("GUERITE_POST_CHECK_LABEL", "guerite.lifecycle.post_check"),
		PreUpdateTimeoutLabel:       r.raw("GUERITE_PRE_UPDATE_TIMEOUT_LABEL", "guerite.lifecycle.pre_update_timeout_seconds"),
		PostUpdateTimeoutLabel:      r.raw("GUERITE_POST_UPDATE_TIMEOUT_LABEL", "guerite.lifecycle.post_update_timeout_seconds"),
		HTTPAPIEnabled:              r.boolean("GUERITE_HTTP_API", false),
		HTTPAPIHost:                 r.raw("GUERITE_HTTP_API_HOST", "0.0.0.0"),
		HTTPAPIPort:                 r.integer("GUERITE_HTTP_API_PORT", 8080),
		HTTPAPIToken:                r.trimmed("GUERITE_HTTP_API_TOKEN", nil),
		HTTPAPIMetrics:              r.boolean("GUERITE_HTTP_API_METRICS", false),
		RunOnce:                     r.boolean("GUERITE_RUN_ONCE", false),
		ExpectedContainers:          r.raw("GUERITE_EXPECTED_CONTAINERS", ""),
	}
	if err := errors.Join(r.issues...); err != nil {
		return Settings{}, err
	}
	return settings, nil
}
