package state

import (
	"fmt"
	"path/filepath"
	"strings"
)

// StatePaths names the three files Python persists across monitor restarts.
type StatePaths struct {
	HealthBackoff   string
	KnownContainers string
	Upgrades        string
}

// StatePathsFromPrimary preserves Python's global str.replace rule, including
// occurrences in directory names. An empty path does not enable persistence.
func StatePathsFromPrimary(primary string) StatePaths {
	return StatePaths{
		HealthBackoff:   primary,
		KnownContainers: strings.ReplaceAll(primary, ".json", "_known.json"),
		Upgrades:        strings.ReplaceAll(primary, ".json", "_upgrade.json"),
	}
}

// ValidateDistinct rejects empty and lexically aliased paths before any store
// operation. A future filesystem store must also check existing file identity
// (including hard links and symlinks); this method does no I/O.
func (p StatePaths) ValidateDistinct() error {
	paths := [...]string{p.HealthBackoff, p.KnownContainers, p.Upgrades}
	for i, path := range paths {
		if path == "" {
			return fmt.Errorf("state file path is empty")
		}
		for _, other := range paths[:i] {
			if filepath.Clean(path) == filepath.Clean(other) {
				return fmt.Errorf("state file paths alias: %q and %q", other, path)
			}
		}
	}
	return nil
}
