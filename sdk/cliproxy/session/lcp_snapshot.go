package session

import (
	"container/list"
	"slices"
	"strings"
	"time"
)

// MerklePrefixSnapshotEntry stores the context needed to restore an LCP binding.
type MerklePrefixSnapshotEntry struct {
	Namespace           string    `json:"namespace"`
	AuthID              string    `json:"auth_id"`
	LastBoundAuthID     string    `json:"last_bound_auth_id,omitempty"`
	AccessNumber        uint64    `json:"access_number,omitempty"`
	UnboundAccessNumber uint64    `json:"unbound_access_number,omitempty"`
	SessionID           string    `json:"session_id"`
	ParentSessionID     string    `json:"parent_session_id,omitempty"`
	MinPrefixLength     int       `json:"min_prefix_length"`
	IsFork              bool      `json:"is_fork,omitempty"`
	IsCompaction        bool      `json:"is_compaction,omitempty"`
	CrossAccount        bool      `json:"cross_account,omitempty"`
	NodeKind            string    `json:"node_kind,omitempty"`
	EnvironmentDigest   string    `json:"environment_digest,omitempty"`
	Fingerprints        []string  `json:"fingerprints"`
	TailFingerprints    []string  `json:"tail_fingerprints,omitempty"`
	ExpiresAt           time.Time `json:"expires_at"`
}

// MerklePrefixHistorySnapshotEntry preserves the previous owner of a released session.
type MerklePrefixHistorySnapshotEntry struct {
	Key          string `json:"key"`
	AuthID       string `json:"auth_id"`
	CrossAccount bool   `json:"cross_account,omitempty"`
}

// MerklePrefixSnapshot captures bindings and release history under the same lock.
type MerklePrefixSnapshot struct {
	Groups          []MerklePrefixSnapshotEntry
	ReleasedHistory []MerklePrefixHistorySnapshotEntry
}

// Snapshot returns detached groups in eviction order and the captured revision.
// Input order on restore preserves both LRU eviction and newest-match selection.
func (m *MerklePrefixMatcher) Snapshot() ([]MerklePrefixSnapshotEntry, uint64) {
	state, revision := m.SnapshotState()
	return state.Groups, revision
}

// SnapshotState includes release history used by the next credential selection.
func (m *MerklePrefixMatcher) SnapshotState() (MerklePrefixSnapshot, uint64) {
	if m == nil {
		return MerklePrefixSnapshot{}, 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.prepareLocked()
	m.cleanupLocked(m.now())
	entries := make([]MerklePrefixSnapshotEntry, 0, m.groupCount)
	for element := m.lru.Front(); element != nil; element = element.Next() {
		group := element.Value.(*lcpGroup)
		entries = append(entries, MerklePrefixSnapshotEntry{
			Namespace: group.namespace, AuthID: group.authID,
			LastBoundAuthID: group.lastBoundAuthID, AccessNumber: group.lastAccessNumber,
			UnboundAccessNumber: group.unboundAccessNumber,
			SessionID:           group.sessionID, ParentSessionID: group.parentSessionID,
			MinPrefixLength: group.minPrefixLength, IsFork: group.isFork,
			IsCompaction: group.isCompaction, NodeKind: group.nodeKind,
			CrossAccount:      group.crossAccount,
			EnvironmentDigest: group.environmentDigest,
			Fingerprints:      append([]string(nil), group.fingerprints...),
			TailFingerprints:  append([]string(nil), group.tailFingerprints...),
			ExpiresAt:         group.expiresAt,
		})
	}
	state := MerklePrefixSnapshot{Groups: entries}
	for element := m.releasedHistory.order.Front(); element != nil; element = element.Next() {
		entry := element.Value.(lcpHistoryEntry)
		state.ReleasedHistory = append(state.ReleasedHistory, MerklePrefixHistorySnapshotEntry{
			Key: entry.key, AuthID: entry.authID, CrossAccount: entry.crossAccount,
		})
	}
	return state, m.revision
}

// Restore replaces bindings with valid snapshot groups, capped by the current TTL
// and capacity. Access generations stay monotonic for in-flight result guards.
func (m *MerklePrefixMatcher) Restore(entries []MerklePrefixSnapshotEntry) {
	m.RestoreState(MerklePrefixSnapshot{Groups: entries})
}

// RestoreState restores business history without importing callback epochs from another process.
func (m *MerklePrefixMatcher) RestoreState(state MerklePrefixSnapshot) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.groups = make(map[string]*lcpNamespace)
	m.sessionGroups = make(map[string]map[*lcpGroup]struct{})
	m.lru = list.New()
	m.lruElements = make(map[*lcpGroup]*list.Element)
	m.groupCount = 0
	m.prefixCount = 0
	m.revision++
	m.prepareLocked()
	entries := state.Groups
	// Rebase saved ordering above all generations already issued by this matcher.
	// Accesses and unbinds share one timeline so an older route stays suppressed.
	var generations []uint64
	for _, item := range entries {
		generations = append(generations, item.AccessNumber, item.UnboundAccessNumber)
	}
	slices.Sort(generations)
	remapped := make(map[uint64]uint64, len(generations))
	for _, generation := range slices.Compact(generations) {
		if generation != 0 {
			remapped[generation] = m.nextAccessNumberLocked()
		}
	}
	now := m.now()
	for _, item := range entries {
		fingerprints, minPrefixLength, ok := m.sanitizeFingerprints(item.Fingerprints, item.MinPrefixLength)
		if !ok || strings.TrimSpace(item.Namespace) == "" ||
			(strings.TrimSpace(item.AuthID) == "" && strings.TrimSpace(item.LastBoundAuthID) == "") || !now.Before(item.ExpiresAt) {
			continue
		}
		group := &lcpGroup{
			key: sequenceKey(fingerprints), namespace: item.Namespace, authID: item.AuthID,
			lastBoundAuthID:     item.LastBoundAuthID,
			unboundAccessNumber: remapped[item.UnboundAccessNumber],
			sessionID:           item.SessionID, parentSessionID: item.ParentSessionID,
			minPrefixLength: minPrefixLength, isFork: item.IsFork,
			isCompaction: item.IsCompaction, nodeKind: item.NodeKind,
			crossAccount:      item.CrossAccount,
			environmentDigest: item.EnvironmentDigest,
			fingerprints:      append([]string(nil), fingerprints...),
			tailFingerprints:  extractTailFingerprints(item.TailFingerprints),
			prefixKeys:        rollingPrefixKeys(fingerprints),
			expiresAt:         item.ExpiresAt,
		}
		if limit := now.Add(m.ttl); m.ttl > 0 && group.expiresAt.After(limit) {
			group.expiresAt = limit
		}
		if len(group.tailFingerprints) == 0 {
			group.tailFingerprints = extractTailFingerprints(group.fingerprints)
		}
		if group.environmentDigest == "" {
			group.environmentDigest = fallbackEnvironmentDigest(group.fingerprints, minPrefixLength)
		}
		if group.sessionID == "" {
			group.sessionID = newLCPSessionID(group.namespace, group.prefixKeys[minPrefixLength-1])
		}
		if ns := m.groups[group.namespace]; ns != nil {
			if previous := ns.groups[group.key]; previous != nil {
				m.removeGroupLocked(previous)
			}
		}
		m.addGroupLocked(group)
		if generation := remapped[item.AccessNumber]; generation != 0 {
			group.lastAccessNumber = generation
		}
	}
	for _, entry := range state.ReleasedHistory {
		m.releasedHistory.record(entry.Key, entry.AuthID, entry.CrossAccount)
	}
}

// SetTTL updates the lifetime used by future matches and result callbacks.
func (m *MerklePrefixMatcher) SetTTL(ttl time.Duration) {
	if m == nil || ttl <= 0 {
		return
	}
	m.mu.Lock()
	m.ttl = ttl
	m.mu.Unlock()
}
