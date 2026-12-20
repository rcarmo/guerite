package service

import "github.com/rcarmo/guerite/internal/docker"

const maxRememberedNames = 4096

// Keep the previous inventory by ID and a bounded discovery history by name.
// A replacement with a familiar name is not a new workload. Persist only
// when the inventory changes, and retry if the last write failed.
func (m *Monitor) trackDetected(containers []docker.Container) {
	if m.seenIDs == nil {
		m.seenIDs = make(map[string]bool, len(containers))
	}
	detect := m.wants("detect")
	for _, c := range containers {
		m.seenIDs[c.ID] = true
		if !m.knownIDs[c.ID] {
			m.knownDirty = true
			if detect && !m.knownNames[c.Name] && m.knownInitialized && !m.created[c.ID] && len(m.pending) < maxRememberedNames {
				m.pending[c.Name] = true
			}
		}
	}
	if len(m.knownIDs) != len(m.seenIDs) || !m.knownInitialized {
		m.knownDirty = true
	}
	// At the configured limit, discard dormant history and keep the names in
	// this inventory. IDs still suppress duplicate alerts for live workloads.
	if len(m.knownNames) > maxRememberedNames || len(m.knownNames) == maxRememberedNames && m.knownDirty {
		clear(m.knownNames)
	}
	for _, c := range containers {
		if len(m.knownNames) >= maxRememberedNames {
			break
		}
		if !m.knownNames[c.Name] {
			m.knownNames[c.Name] = true
			m.knownDirty = true
		}
	}
	m.knownIDs, m.seenIDs = m.seenIDs, m.knownIDs
	clear(m.seenIDs)
	clear(m.created)
	m.knownInitialized = true
}
