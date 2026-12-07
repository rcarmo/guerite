package state

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"time"
)

// Snapshot contains only the state the Python monitor persists across restarts.
// Attempts, cooldowns and queued notifications remain process-local.
type Snapshot struct {
	HealthBackoff map[string]time.Time
	Known         KnownContainers
	Upgrades      map[string]UpgradeState
}

type KnownContainers struct {
	IDs   []string `json:"container_ids"`
	Names []string `json:"container_names"`
}

type UpgradeState struct {
	Status          string
	OriginalImageID string
	TargetImageID   string
	BaseName        string
	StartedAt       *time.Time
}

type upgradeJSON struct {
	Status          string `json:"status"`
	OriginalImageID string `json:"original_image_id,omitempty"`
	TargetImageID   string `json:"target_image_id,omitempty"`
	BaseName        string `json:"base_name,omitempty"`
	StartedAt       string `json:"started_at,omitempty"`
}

// StateStore reads and replaces the Python files. Use one controller with
// exclusive ownership of the state directory; do not mutate paths externally
// while a load or save is in progress.
type StateStore struct{ Paths StatePaths }

// Load preserves valid entries and returns diagnostics for the rest. Missing
// files are normal. Aliased paths are refused before any data is read.
func (s StateStore) Load() (Snapshot, error) {
	if err := s.Paths.validateFiles(); err != nil {
		return Snapshot{}, err
	}
	snapshot := Snapshot{
		HealthBackoff: make(map[string]time.Time),
		Upgrades:      make(map[string]UpgradeState),
	}
	var issues []error
	read := func(path string) map[string]json.RawMessage {
		records, err := readStateObject(path)
		if err != nil {
			issues = append(issues, fmt.Errorf("load %q: %w", path, err))
		}
		return records
	}
	ignored := func(path string, count int) {
		if count != 0 {
			issues = append(issues, fmt.Errorf("load %q: ignored %d invalid entries", path, count))
		}
	}
	var discarded int
	for id, raw := range read(s.Paths.HealthBackoff) {
		if at, ok := readStateDate(raw); ok {
			snapshot.HealthBackoff[id] = at
		} else {
			discarded++
		}
	}
	ignored(s.Paths.HealthBackoff, discarded)

	known := read(s.Paths.KnownContainers)
	var invalidIDs, invalidNames int
	snapshot.Known.IDs, invalidIDs = readStringSet(known["container_ids"])
	snapshot.Known.Names, invalidNames = readStringSet(known["container_names"])
	ignored(s.Paths.KnownContainers, invalidIDs+invalidNames)

	discarded = 0
	for id, raw := range read(s.Paths.Upgrades) {
		if value, ok := readUpgrade(raw); ok {
			snapshot.Upgrades[id] = value
		} else {
			discarded++
		}
	}
	ignored(s.Paths.Upgrades, discarded)
	return snapshot, errors.Join(issues...)
}

func readStateObject(path string) (map[string]json.RawMessage, error) {
	if err := regularOrMissing(path); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var records map[string]json.RawMessage
	if err := json.Unmarshal(data, &records); err != nil {
		return nil, err
	}
	if records == nil {
		return nil, errors.New("expected a JSON object")
	}
	return records, nil
}

func readStringSet(raw json.RawMessage) ([]string, int) {
	if len(raw) == 0 {
		return []string{}, 0
	}
	var values []json.RawMessage
	if err := json.Unmarshal(raw, &values); err != nil || values == nil {
		return []string{}, 1
	}
	strings := make([]string, 0, len(values))
	invalid := 0
	for _, raw := range values {
		var value *string
		if err := json.Unmarshal(raw, &value); err == nil && value != nil {
			strings = append(strings, *value)
		} else {
			invalid++
		}
	}
	slices.Sort(strings)
	return slices.Compact(strings), invalid
}

func readStateDate(raw json.RawMessage) (time.Time, bool) {
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return time.Time{}, false
	}
	at, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return time.Time{}, false
	}
	_, offset := at.Zone()
	if offset <= -86400 || offset >= 86400 || at.Year() < 1 {
		return time.Time{}, false
	}
	at = at.UTC()
	return at, at.Year() >= 1 && at.Year() <= 9999
}

func readUpgrade(raw json.RawMessage) (UpgradeState, bool) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return UpgradeState{}, false
	}
	value := UpgradeState{Status: "unknown"}
	if raw, present := fields["status"]; present {
		var status *string
		if err := json.Unmarshal(raw, &status); err != nil || status == nil {
			return UpgradeState{}, false
		}
		value.Status = *status
	}
	for key, dest := range map[string]*string{
		"original_image_id": &value.OriginalImageID,
		"target_image_id":   &value.TargetImageID,
		"base_name":         &value.BaseName,
	} {
		if raw, present := fields[key]; present {
			if err := json.Unmarshal(raw, dest); err != nil {
				return UpgradeState{}, false
			}
		}
	}
	switch raw := fields["started_at"]; string(raw) {
	case "", "null", "false", "0", `""`:
		return value, true
	default:
		at, ok := readStateDate(raw)
		if !ok {
			return UpgradeState{}, false
		}
		value.StartedAt = &at
		return value, true
	}
}

// SaveAll replaces the applicable files independently. Empty health state
// leaves an absent file absent, but clears an existing file to {}.
func (s StateStore) SaveAll(snapshot Snapshot) error {
	if err := s.Paths.validateFiles(); err != nil {
		return err
	}
	return errors.Join(
		s.saveHealth(snapshot.HealthBackoff, true),
		s.saveUpgrades(snapshot.Upgrades),
		writeStateJSON(s.Paths.KnownContainers, KnownContainers{
			IDs:   sortedSet(snapshot.Known.IDs),
			Names: sortedSet(snapshot.Known.Names),
		}),
	)
}

func sortedSet(values []string) []string {
	ordered := append([]string{}, values...)
	slices.Sort(ordered)
	return slices.Compact(ordered)
}

// SaveUpgrades records just the journal, for callers that need to persist it
// before attempting the next recovery effect.
func (s StateStore) SaveUpgrades(upgrades map[string]UpgradeState) error {
	if err := s.Paths.validateFiles(); err != nil {
		return err
	}
	return s.saveUpgrades(upgrades)
}

// SaveHealth persists a health deferral immediately without flushing either
// sibling file. An explicit empty save writes {} even if the primary is absent.
func (s StateStore) SaveHealth(health map[string]time.Time) error {
	if err := s.Paths.validateFiles(); err != nil {
		return err
	}
	return s.saveHealth(health, false)
}

func (s StateStore) saveHealth(health map[string]time.Time, preserveAbsent bool) error {
	path := s.Paths.HealthBackoff
	if preserveAbsent && len(health) == 0 {
		if _, err := os.Lstat(path); errors.Is(err, fs.ErrNotExist) {
			return nil
		} else if err != nil {
			return err
		}
	}
	wire := make(map[string]string, len(health))
	for id, until := range health {
		text, err := pythonStateDate(until)
		if err != nil {
			return fmt.Errorf("save %q health entry %q: %w", path, id, err)
		}
		wire[id] = text
	}
	return writeStateJSON(path, wire)
}

func (s StateStore) saveUpgrades(upgrades map[string]UpgradeState) error {
	wire := make(map[string]upgradeJSON, len(upgrades))
	for id, entry := range upgrades {
		value := upgradeJSON{
			Status:          entry.Status,
			OriginalImageID: entry.OriginalImageID,
			TargetImageID:   entry.TargetImageID,
			BaseName:        entry.BaseName,
		}
		if entry.StartedAt != nil {
			text, err := pythonStateDate(*entry.StartedAt)
			if err != nil {
				return fmt.Errorf("save %q upgrade %q: %w", s.Paths.Upgrades, id, err)
			}
			value.StartedAt = text
		}
		wire[id] = value
	}
	return writeStateJSON(s.Paths.Upgrades, wire)
}

func pythonStateDate(at time.Time) (string, error) {
	at = at.UTC().Truncate(time.Microsecond)
	if at.Year() < 1 || at.Year() > 9999 {
		return "", errors.New("datetime is out of Python's range")
	}
	layout := "2006-01-02T15:04:05-07:00"
	if at.Nanosecond() != 0 {
		layout = "2006-01-02T15:04:05.000000-07:00"
	}
	return at.Format(layout), nil
}

func writeStateJSON(path string, value any) error {
	if err := replaceStateJSON(path, value); err != nil {
		return fmt.Errorf("save %q: %w", path, err)
	}
	return nil
}

func replaceStateJSON(path string, value any) error {
	if err := regularOrMissing(path); err != nil {
		return err
	}
	dir := filepath.Dir(path)
	file, err := os.CreateTemp(dir, ".guerite-state-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	err = json.NewEncoder(file).Encode(value)
	if err == nil {
		err = file.Sync()
	}
	if err := errors.Join(err, file.Close()); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), path); err != nil {
		return err
	}
	if runtime.GOOS == "windows" {
		return nil
	}
	parent, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("renamed but cannot sync directory: %w", err)
	}
	if err := errors.Join(parent.Sync(), parent.Close()); err != nil {
		return fmt.Errorf("renamed but directory sync failed: %w", err)
	}
	return nil
}

// SaveKnown writes only the known-container file, as on a completed scan.
func (s StateStore) SaveKnown(known KnownContainers) error {
	if err := s.Paths.validateFiles(); err != nil {
		return err
	}
	return writeStateJSON(s.Paths.KnownContainers, KnownContainers{IDs: sortedSet(known.IDs), Names: sortedSet(known.Names)})
}
