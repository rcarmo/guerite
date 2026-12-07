package config

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"testing"
)

func readSynthetic(env map[string]string) (Settings, error) {
	return Load(func(key string) (string, bool) { value, present := env[key]; return value, present })
}

func TestSettingsExplicitOptInsAndFallbacks(t *testing.T) {
	settings, err := readSynthetic(map[string]string{
		"DOCKER_HOST":                   "",
		"GUERITE_DRY_RUN":               "false",
		"GUERITE_PRUNE_TIMEOUT_SECONDS": "-1",
		"GUERITE_STOP_TIMEOUT_SECONDS":  "٠",
		"GUERITE_HTTP_API_TOKEN":        "  fake-token\n",
	})
	if err != nil {
		t.Fatal(err)
	}
	if settings.DockerHost != "" || settings.DryRun || settings.HTTPAPIEnabled || settings.LifecycleHooksEnabled {
		t.Fatal("an absent or false opt-in was enabled, or an explicit empty raw value was lost")
	}
	if settings.PruneTimeoutSeconds == nil || *settings.PruneTimeoutSeconds != 300 || settings.StopTimeoutSeconds == nil || *settings.StopTimeoutSeconds != 0 {
		t.Fatal("optional integer did not retain default/zero semantics")
	}
	if settings.HTTPAPIToken == nil || *settings.HTTPAPIToken != "fake-token" {
		t.Fatal("token whitespace not trimmed")
	}
}

func TestSettingsRejectUnrepresentableIntegersWithoutEchoingText(t *testing.T) {
	const tooLarge = "9223372036854775808"
	_, err := readSynthetic(map[string]string{
		"GUERITE_HTTP_API_PORT":        tooLarge,
		"GUERITE_HOOK_TIMEOUT_SECONDS": "-9223372036854775809",
		"GUERITE_HTTP_API_TOKEN":       "fake-token",
	})
	if err == nil || !strings.Contains(err.Error(), "GUERITE_HTTP_API_PORT") || !strings.Contains(err.Error(), "GUERITE_HOOK_TIMEOUT_SECONDS") {
		t.Fatalf("expected errors for both out-of-range settings: %v", err)
	}
	if strings.Contains(err.Error(), tooLarge) || strings.Contains(err.Error(), "fake-token") {
		t.Fatal("configuration errors revealed an input")
	}
}

func unmarshalNumbers(data []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	return decoder.Decode(target)
}

func TestPythonSettingsParity(t *testing.T) {
	python := os.Getenv("GUERITE_PYTHON")
	if python == "" {
		t.Skip("run make parity with the Python package installed")
	}
	const fixture = "testdata/settings_cases.json"
	data, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name         string
		Env          map[string]string
		RepeatDigits int `json:"repeat_digits"`
	}
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	out, err := exec.CommandContext(t.Context(), python, "-B", "testdata/settings_oracle.py", fixture).Output()
	if err != nil {
		if exit, ok := err.(*exec.ExitError); ok {
			t.Log(string(exit.Stderr))
		}
		t.Fatal(err)
	}
	var oracle []map[string]any
	if err := unmarshalNumbers(out, &oracle); err != nil || len(oracle) != len(cases) {
		t.Fatalf("invalid Python result: %v (%d cases)", err, len(oracle))
	}
	for i, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			if c.RepeatDigits > 0 {
				c.Env["GUERITE_HTTP_API_PORT"] = strings.Repeat("1", c.RepeatDigits)
			}
			settings, err := readSynthetic(c.Env)
			if err != nil {
				t.Fatal(err)
			}
			data, err := json.Marshal(settings)
			if err != nil {
				t.Fatal(err)
			}
			var goValues map[string]any
			if err := unmarshalNumbers(data, &goValues); err != nil {
				t.Fatal(err)
			}
			if len(goValues) != len(oracle[i]) {
				t.Fatalf("%d Go fields, %d Python fields", len(goValues), len(oracle[i]))
			}
			for key, want := range oracle[i] {
				if got, present := goValues[key]; !present || !reflect.DeepEqual(got, want) {
					t.Errorf("setting %q differs (Go=%v, Python=%v)", key, got, want)
				}
			}
		})
	}
}
