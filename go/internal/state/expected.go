package state

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

const ExpectedStateVersion = 1
const maxExpectedJournalBytes = 16 * 1024 * 1024

type ExpectedCondition string

const (
	ExpectedHealthy     ExpectedCondition = "healthy"
	ExpectedMissing     ExpectedCondition = "missing"
	ExpectedStopped     ExpectedCondition = "stopped"
	ExpectedUnhealthy   ExpectedCondition = "unhealthy"
	ExpectedPending     ExpectedCondition = "pending"
	ExpectedUnknown     ExpectedCondition = "unknown"
	ExpectedMaintenance ExpectedCondition = "maintenance"
	ExpectedAmbiguous   ExpectedCondition = "ambiguous"
	ExpectedAPIError    ExpectedCondition = "api-error"
)

func (c *ExpectedCondition) UnmarshalJSON(data []byte) error {
	var value string
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	condition := ExpectedCondition(value)
	switch condition {
	case ExpectedHealthy, ExpectedMissing, ExpectedStopped, ExpectedUnhealthy, ExpectedPending, ExpectedUnknown, ExpectedMaintenance, ExpectedAmbiguous, ExpectedAPIError:
		*c = condition
		return nil
	default:
		return fmt.Errorf("unknown expected-container condition %q", value)
	}
}

func (c ExpectedCondition) IsOutage() bool {
	switch c {
	case ExpectedMissing, ExpectedStopped, ExpectedUnhealthy, ExpectedAmbiguous:
		return true
	default:
		return false
	}
}

type ExpectedStartAttempt struct {
	ContainerID   string `json:"container_id"`
	StartedAt     int64  `json:"started_at"`
	ContainerName string `json:"container_name"`
}

type ExpectedTargetState struct {
	Condition            ExpectedCondition     `json:"condition,omitempty"`
	OutageStartedAt      *int64                `json:"outage_started_at,omitempty"`
	AlertClaimed         bool                  `json:"alert_claimed,omitempty"`
	RecoveryClaimed      bool                  `json:"recovery_claimed,omitempty"`
	ExhaustionClaimed    bool                  `json:"exhaustion_claimed,omitempty"`
	ContainerID          *string               `json:"container_id,omitempty"`
	AttemptCount         int64                 `json:"attempt_count,omitempty"`
	LastAttemptAt        *int64                `json:"last_attempt_at,omitempty"`
	NextAttemptAt        *int64                `json:"next_attempt_at,omitempty"`
	AttemptInFlight      *ExpectedStartAttempt `json:"attempt_in_flight,omitempty"`
	LabelNotify          *bool                 `json:"label_notify,omitempty"`
	LabelRestart         *bool                 `json:"label_restart,omitempty"`
	NotificationOverride *bool                 `json:"notification_override,omitempty"`
	RestartOverride      *bool                 `json:"restart_override,omitempty"`
}

type ExpectedNotice struct {
	ID    string `json:"id"`
	Title string `json:"title"`
	Body  string `json:"body"`
}

type ExpectedDeliveryProgress struct {
	Pushover bool `json:"pushover,omitempty"`
	Webhook  bool `json:"webhook,omitempty"`
}

type ExpectedJournal struct {
	Version              int                                 `json:"version"`
	Targets              map[string]ExpectedTargetState      `json:"targets"`
	PendingNotifications []ExpectedNotice                    `json:"pending_notifications"`
	NotificationProgress map[string]ExpectedDeliveryProgress `json:"notification_progress"`
}

func NewExpectedJournal() ExpectedJournal {
	return ExpectedJournal{
		Version:              ExpectedStateVersion,
		Targets:              map[string]ExpectedTargetState{},
		PendingNotifications: []ExpectedNotice{},
		NotificationProgress: map[string]ExpectedDeliveryProgress{},
	}
}

// ExpectedStatePathFromPrimary matches the Rust sidecar convention: strip only
// a final .json suffix, otherwise append one to the complete filename.
func ExpectedStatePathFromPrimary(primary string) (string, error) {
	name := filepath.Base(primary)
	if name == "." || name == string(filepath.Separator) || name == "" {
		return "", fmt.Errorf("state path has no filename")
	}
	var sidecar string
	switch {
	case name == ".json":
		sidecar = ".json_expected.json"
	case strings.HasSuffix(name, ".json"):
		sidecar = strings.TrimSuffix(name, ".json") + "_expected.json"
	default:
		sidecar = name + "_expected.json"
	}
	return filepath.Join(filepath.Dir(primary), sidecar), nil
}

type ExpectedStateStore struct {
	Path  string
	peers []string
}

func NewExpectedStateStore(primary string) (ExpectedStateStore, error) {
	path, err := ExpectedStatePathFromPrimary(primary)
	if err != nil {
		return ExpectedStateStore{}, err
	}
	paths := StatePathsFromPrimary(primary)
	return ExpectedStateStore{Path: path, peers: []string{paths.HealthBackoff, paths.KnownContainers, paths.Upgrades}}, nil
}

func (s ExpectedStateStore) Load() (ExpectedJournal, error) {
	if err := s.validateSafeFiles(); err != nil {
		return NewExpectedJournal(), err
	}
	file, err := os.Open(s.Path)
	if errors.Is(err, fs.ErrNotExist) {
		return NewExpectedJournal(), nil
	}
	if err != nil {
		return NewExpectedJournal(), err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxExpectedJournalBytes+1))
	if err != nil {
		return NewExpectedJournal(), err
	}
	if len(data) > maxExpectedJournalBytes {
		return NewExpectedJournal(), fmt.Errorf("expected-container journal exceeds 16 MiB")
	}
	var journal ExpectedJournal
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&journal); err != nil {
		return NewExpectedJournal(), err
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return NewExpectedJournal(), fmt.Errorf("expected-container journal contains multiple JSON values")
		}
		return NewExpectedJournal(), err
	}
	if journal.Version != ExpectedStateVersion {
		return NewExpectedJournal(), fmt.Errorf("unsupported expected-container journal version %d", journal.Version)
	}
	if journal.Targets == nil {
		journal.Targets = map[string]ExpectedTargetState{}
	}
	if journal.PendingNotifications == nil {
		journal.PendingNotifications = []ExpectedNotice{}
	}
	if journal.NotificationProgress == nil {
		journal.NotificationProgress = map[string]ExpectedDeliveryProgress{}
	}
	return journal, nil
}

func (s ExpectedStateStore) Save(journal ExpectedJournal) error {
	if journal.Version != ExpectedStateVersion {
		return fmt.Errorf("refusing to persist unsupported expected-container journal version %d", journal.Version)
	}
	if journal.Targets == nil {
		journal.Targets = map[string]ExpectedTargetState{}
	}
	if journal.PendingNotifications == nil {
		journal.PendingNotifications = []ExpectedNotice{}
	}
	if journal.NotificationProgress == nil {
		journal.NotificationProgress = map[string]ExpectedDeliveryProgress{}
	}
	if err := s.validateSafeFiles(); err != nil {
		return err
	}
	data, err := json.Marshal(journal)
	if err != nil {
		return err
	}
	if len(data) > maxExpectedJournalBytes {
		return fmt.Errorf("expected-container journal exceeds 16 MiB")
	}
	return writeStateJSON(s.Path, journal)
}

func (s ExpectedStateStore) validateSafeFiles() error {
	if s.Path == "" {
		return fmt.Errorf("expected-container state path is empty")
	}
	paths := append([]string{s.Path}, s.peers...)
	resolved := make([]string, len(paths))
	infos := make([]fs.FileInfo, len(paths))
	for i, path := range paths {
		absolute, err := filepath.Abs(path)
		if err != nil {
			return fmt.Errorf("resolve expected state path %q: %w", path, err)
		}
		parent, err := filepath.EvalSymlinks(filepath.Dir(absolute))
		switch {
		case err == nil:
			resolved[i] = filepath.Join(parent, filepath.Base(absolute))
		case errors.Is(err, fs.ErrNotExist):
			resolved[i] = absolute
		default:
			return fmt.Errorf("inspect expected state directory %q: %w", path, err)
		}
		info, err := os.Lstat(path)
		switch {
		case err == nil:
			if info.Mode()&fs.ModeSymlink != 0 {
				return fmt.Errorf("expected state path %q is a symbolic link", path)
			}
			if !info.Mode().IsRegular() {
				return fmt.Errorf("expected state path %q is not a regular file", path)
			}
			infos[i] = info
		case !errors.Is(err, fs.ErrNotExist):
			return fmt.Errorf("inspect expected state path %q: %w", path, err)
		}
		for j := range paths[:i] {
			if resolved[i] == resolved[j] || infos[i] != nil && infos[j] != nil && os.SameFile(infos[i], infos[j]) {
				return fmt.Errorf("expected state paths alias: %q and %q", paths[j], path)
			}
		}
	}
	return nil
}
