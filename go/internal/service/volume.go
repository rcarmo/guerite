package service

import (
	"fmt"
	"maps"
	"strings"

	"github.com/rcarmo/guerite/go/internal/docker"
)

type volumeMount struct {
	name             string
	readOnly, noCopy bool
	options          map[string]bool
}

// preserveVolumes keeps the source of each volume in inspect. Creating from
// Config.Volumes alone would silently allocate a new anonymous volume.
func preserveVolumes(data docker.Object) (docker.Object, error) {
	host := data.Object("HostConfig")
	if data["HostConfig"] != nil && host == nil {
		return nil, fmt.Errorf("invalid HostConfig")
	}
	declared, err := volumeTargets(data.Object("Config")["Volumes"])
	if err != nil {
		return nil, err
	}
	mounts, err := array(data["Mounts"], "inspect Mounts")
	if err != nil {
		return nil, err
	}
	if len(declared) == 0 && len(mounts) == 0 {
		return host, nil
	}
	inspected := map[string]volumeMount{}
	for _, raw := range mounts {
		m := docker.AsObject(raw)
		if m == nil {
			return nil, fmt.Errorf("invalid inspect mount")
		}
		if m.String("Type") != "volume" {
			continue
		}
		target := m.String("Destination")
		name := m.String("Name")
		if _, found := inspected[target]; !strings.HasPrefix(target, "/") || !validVolumeName(name) || found {
			return nil, fmt.Errorf("invalid or duplicate volume identity at %q", target)
		}
		mode, err := mountMode(m, "Mode", target)
		if err != nil {
			return nil, err
		}
		readOnly := mode["ro"]
		if v := m["RW"]; v != nil {
			rw, ok := v.(bool)
			if !ok || mode["ro"] && rw || mode["rw"] && !rw {
				return nil, fmt.Errorf("inconsistent inspect volume mode at %q", target)
			}
			readOnly = !rw
		}
		inspected[target] = volumeMount{name, readOnly, mode["nocopy"], mode}
	}
	existing, err := array(host["Mounts"], "HostConfig.Mounts")
	if err != nil {
		return nil, err
	}
	binds, err := array(host["Binds"], "HostConfig.Binds")
	if err != nil {
		return nil, err
	}
	covered := map[string]bool{}
	for _, entry := range existing {
		m := docker.AsObject(entry)
		target := m.String("Target")
		if target == "" {
			target = m.String("Destination")
		}
		if target == "" || covered[target] {
			return nil, fmt.Errorf("invalid or duplicate HostConfig mount target %q", target)
		}
		covered[target] = true
		inspect, known := inspected[target]
		if known || declared[target] {
			source := m.String("Source")
			ro, boolean := m["ReadOnly"].(bool)
			if !validVolumeName(source) || m.String("Type") != "volume" || m["ReadOnly"] != nil && !boolean || known && (source != inspect.name || ro != inspect.readOnly) {
				return nil, fmt.Errorf("unproven HostConfig volume at %q", target)
			}
			if known && inspect.noCopy && !m.Object("VolumeOptions").Bool("NoCopy") {
				return nil, fmt.Errorf("HostConfig volume loses nocopy at %q", target)
			}
		}
	}
	for _, raw := range binds {
		entry, ok := raw.(string)
		parts := strings.Split(entry, ":")
		if !ok || len(parts) < 2 || len(parts) > 3 || parts[0] == "" || parts[1] == "" || covered[parts[1]] {
			return nil, fmt.Errorf("invalid or duplicate HostConfig bind")
		}
		target := parts[1]
		covered[target] = true
		if inspect, ok := inspected[target]; ok {
			mode := map[string]bool{}
			if len(parts) == 3 {
				for _, opt := range strings.Split(parts[2], ",") {
					mode[opt] = true
				}
			}
			if parts[0] != inspect.name || mode["ro"] != inspect.readOnly || mode["rw"] && mode["ro"] || inspect.noCopy && !mode["nocopy"] {
				return nil, fmt.Errorf("HostConfig bind disagrees with inspect volume at %q", target)
			}
		}
	}
	out := append([]any(nil), existing...)
	for _, target := range keys(inspected) {
		if covered[target] {
			continue
		}
		mount := inspected[target]
		for opt := range mount.options {
			if opt != "" && opt != "ro" && opt != "rw" && opt != "nocopy" {
				return nil, fmt.Errorf("unable to reconstruct volume option at %q", target)
			}
		}
		request := docker.Object{"Type": "volume", "Source": mount.name, "Target": target, "ReadOnly": mount.readOnly}
		if mount.noCopy {
			request["VolumeOptions"] = docker.Object{"NoCopy": true}
		}
		out = append(out, request)
		covered[target] = true
	}
	for _, target := range keys(declared) {
		if !covered[target] {
			return nil, fmt.Errorf("missing inspect volume source for %q", target)
		}
	}
	if len(out) == len(existing) {
		return host, nil
	}
	result := maps.Clone(host)
	if result == nil {
		result = docker.Object{}
	}
	result["Mounts"] = out
	return result, nil
}

func array(value any, field string) ([]any, error) {
	if value == nil {
		return nil, nil
	}
	values, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("%s must be an array", field)
	}
	return values, nil
}

func volumeTargets(value any) (map[string]bool, error) {
	out := map[string]bool{}
	add := func(target string) error {
		if !strings.HasPrefix(target, "/") {
			return fmt.Errorf("invalid Config.Volumes target")
		}
		out[target] = true
		return nil
	}
	if obj := docker.AsObject(value); obj != nil {
		for key := range obj {
			if err := add(key); err != nil {
				return nil, err
			}
		}
		return out, nil
	}
	switch v := value.(type) {
	case nil:
	case string:
		if err := add(v); err != nil {
			return nil, err
		}
	case []any:
		for _, value := range v {
			target, _ := value.(string)
			if err := add(target); err != nil {
				return nil, err
			}
		}
	default:
		return nil, fmt.Errorf("invalid Config.Volumes")
	}
	return out, nil
}

func mountMode(m docker.Object, key, target string) (map[string]bool, error) {
	mode, ok := m[key].(string)
	if !ok && m[key] != nil {
		return nil, fmt.Errorf("invalid volume mode at %q", target)
	}
	options := set(strings.Split(mode, ","))
	if options["ro"] && options["rw"] {
		return nil, fmt.Errorf("conflicting volume access modes at %q", target)
	}
	return options, nil
}

func validVolumeName(name string) bool {
	const letters = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	if name == "" || !strings.ContainsRune(letters, rune(name[0])) {
		return false
	}
	return strings.Trim(name, letters+"-_.") == ""
}
