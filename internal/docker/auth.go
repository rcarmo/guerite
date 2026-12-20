package docker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

const hub = "https://index.docker.io/v1/"

type registryAuth struct {
	Username      string `json:"username,omitempty"`
	Password      string `json:"password,omitempty"`
	IdentityToken string `json:"identitytoken,omitempty"`
	ServerAddress string `json:"serveraddress,omitempty"`
}

func registryKey(image string) string {
	first, _, hasPath := strings.Cut(image, "/")
	if !hasPath || !strings.ContainsAny(first, ".:") && first != "localhost" {
		return hub
	}
	if first == "docker.io" || first == "index.docker.io" {
		return hub
	}
	return first
}

func cleanRegistry(key string) string {
	key = strings.TrimPrefix(strings.TrimPrefix(key, "https://"), "http://")
	key, _, _ = strings.Cut(key, "/")
	if key == "docker.io" || key == "index.docker.io" {
		return hub
	}
	return key
}

// registryHeader resolves credentials from the invoking user's Docker config,
// never the registry response. Don't return any config values in errors.
func registryHeader(ctx context.Context, image string) (string, error) {
	dir := os.Getenv("DOCKER_CONFIG")
	if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", nil
		}
		dir = filepath.Join(home, ".docker")
	}
	f, err := os.Open(filepath.Join(dir, "config.json"))
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", errors.New("could not read Docker registry config")
	}
	defer f.Close()
	var cfg struct {
		Auths map[string]struct {
			Auth          string `json:"auth"`
			IdentityToken string `json:"identitytoken"`
		} `json:"auths"`
		Helpers map[string]string `json:"credHelpers"`
		Store   string            `json:"credsStore"`
	}
	if err := json.NewDecoder(io.LimitReader(f, 1<<20)).Decode(&cfg); err != nil {
		return "", errors.New("invalid Docker registry config")
	}
	key := registryKey(image)
	var auth registryAuth
	helper := cfg.Helpers[key]
	if helper == "" {
		helper = cfg.Store
	}
	if helper != "" {
		auth, err = helperAuth(ctx, helper, key)
		if err != nil {
			return "", err
		}
	} else {
		entry, found := cfg.Auths[key]
		if !found {
			for k, value := range cfg.Auths {
				if cleanRegistry(k) == key {
					if found {
						return "", errors.New("ambiguous Docker registry credentials")
					}
					entry, found = value, true
				}
			}
		}
		if !found || entry.Auth == "" && entry.IdentityToken == "" {
			return "", nil
		}
		auth.IdentityToken = entry.IdentityToken
		if entry.Auth != "" {
			decoded, err := base64.StdEncoding.DecodeString(entry.Auth)
			var ok bool
			auth.Username, auth.Password, ok = strings.Cut(string(decoded), ":")
			if err != nil || !ok {
				return "", errors.New("invalid Docker registry credentials")
			}
		}
	}
	if auth.Username == "" && auth.IdentityToken == "" {
		return "", nil
	}
	auth.ServerAddress = key
	encoded, _ := json.Marshal(auth)
	return base64.URLEncoding.EncodeToString(encoded), nil
}

func helperAuth(ctx context.Context, helper, key string) (registryAuth, error) {
	if len(helper) > 128 || strings.ContainsAny(helper, "/\\\x00") {
		return registryAuth{}, errors.New("invalid Docker credential helper")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker-credential-"+helper, "get")
	cmd.Stdin = strings.NewReader(key)
	data, err := cmd.Output()
	if err != nil {
		if strings.Contains(string(data), "credentials not found in native keychain") {
			return registryAuth{}, nil
		}
		return registryAuth{}, errors.New("Docker credential helper failed")
	}
	var reply struct{ Username, Secret string }
	if err := json.Unmarshal(data, &reply); err != nil || reply.Username == "" {
		return registryAuth{}, errors.New("invalid Docker credential helper reply")
	}
	if reply.Username == "<token>" {
		return registryAuth{IdentityToken: reply.Secret}, nil
	}
	return registryAuth{Username: reply.Username, Password: reply.Secret}, nil
}
