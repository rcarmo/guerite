package docker

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestCredentialHelperOnlyReceivesRegistryKey(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("DOCKER_CONFIG", dir)
	t.Setenv("PATH", dir)
	const registry = "test.invalid:5000"
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(`{"credHelpers":{"test.invalid:5000":"fixture"}}`), 0600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "docker-credential-fixture")
	for _, mode := range []string{"token", "not-found", "failure"} {
		t.Run(mode, func(t *testing.T) {
			script := `#!/bin/sh
[ "$1" = get ] || exit 81
IFS= read -r registry || :
[ "$registry" = test.invalid:5000 ] || exit 82
`
			switch mode {
			case "token":
				script += `printf '%s\n' '{"Username":"<token>","Secret":"dummy-fixture-value"}'`
			case "not-found":
				script += `printf '%s\n' 'credentials not found in native keychain'; exit 1`
			case "failure":
				script += `printf '%s\n' 'dummy-fixture-value' >&2; exit 1`
			}
			if err := os.WriteFile(path, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			header, err := registryHeader(t.Context(), registry+"/repo")
			switch mode {
			case "token":
				decoded, decErr := base64.URLEncoding.DecodeString(header)
				var value registryAuth
				if err != nil || decErr != nil || json.Unmarshal(decoded, &value) != nil || value.ServerAddress != registry || value.IdentityToken != "dummy-fixture-value" || value.Password != "" {
					t.Fatal("wrong token auth or key")
				}
			case "not-found":
				if header != "" || err != nil {
					t.Fatal("missing keychain entry should not set auth")
				}
			case "failure":
				if header != "" || err == nil || err.Error() != "Docker credential helper failed" {
					t.Fatal("credential helper leaked output or handled failure as success")
				}
			}
		})
	}
}
