package state

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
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

func (p StatePaths) validateFiles() error {
	if err := p.ValidateDistinct(); err != nil {
		return err
	}
	paths := [...]string{p.HealthBackoff, p.KnownContainers, p.Upgrades}
	var resolved [len(paths)]string
	var files [len(paths)]fs.FileInfo
	for i, path := range paths {
		absolute, err := filepath.Abs(path)
		if err != nil {
			return fmt.Errorf("resolve state path %q: %w", path, err)
		}
		parent, err := filepath.EvalSymlinks(filepath.Dir(absolute))
		switch {
		case err == nil:
			resolved[i] = filepath.Join(parent, filepath.Base(absolute))
		case errors.Is(err, fs.ErrNotExist):
			resolved[i] = absolute
		default:
			return fmt.Errorf("inspect state directory %q: %w", path, err)
		}
		info, err := os.Lstat(path)
		switch {
		case err == nil:
			if info.Mode()&fs.ModeSymlink != 0 {
				return fmt.Errorf("state path %q is a symbolic link", path)
			}
			files[i] = info
		case !errors.Is(err, fs.ErrNotExist):
			return fmt.Errorf("inspect state file %q: %w", path, err)
		}
		for j, other := range paths[:i] {
			if resolved[i] == resolved[j] || (files[i] != nil && files[j] != nil && os.SameFile(files[i], files[j])) {
				return fmt.Errorf("state file paths alias: %q and %q", other, path)
			}
		}
	}
	return nil
}

// Never read or replace special files. Keep this check per file so unrelated
// valid siblings can still be read or saved.
func regularOrMissing(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("state path %q is not a regular file", path)
	}
	return nil
}
