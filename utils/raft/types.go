package raft

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/lfhy/compactfs/utils"
	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

// Member is one immutable member of a weighted Raft configuration.
// Weight zero is a learner. Priority zero may vote but never campaigns.
// Positive priorities bias election delay, not quorum weight or vote validity.
type Member struct {
	ID       string `json:"id"`
	Weight   uint64 `json:"weight"`
	Priority uint32 `json:"priority"`
}

type Config struct {
	Directory, ClusterID, NodeID string
	Members                      []Member
	Bootstrap                    bool // Only provision an entirely new cluster; never use to reopen a lost voter disk.
	Call                         func(context.Context, string, Request) (Response, error)
	Apply                        func(context.Context, uint64, uint64, []byte) error
	// ApplyBatch optionally applies a bounded contiguous run of committed
	// commands. Each Entry and its Data are privately owned by this call;
	// changing them cannot change the WAL or the Raft applied frontier. Noops
	// and single commands larger than MaxBatchBytes retain Apply, which is
	// still required. The hook must report the exact successful prefix. A nil
	// error requires all entries; a partial prefix with an error is published
	// before the node fails closed. It must respond to cancellation and must
	// not recursively propose, take a read barrier, snapshot, or close Node.
	ApplyBatch                                     func(context.Context, []Entry) (applied int, err error)
	RestoreSnapshot                                func(context.Context, Snapshot) error
	ElectionTimeout, HeartbeatInterval, RPCTimeout time.Duration
	SnapshotInstallTimeout                         time.Duration
	MaxEntryBytes, MaxBatchEntries, MaxBatchBytes  int
	MaxSnapshotBytes, MaxSnapshotChunkBytes        int
	// Capabilities advertises the immutable engine and command versions this
	// node can execute. A nil slice means the node has no capability probe and
	// therefore cannot pass AllVoterCapabilityBarrier. The list is copied and
	// normalized by Open; it is never used by ordinary append/quorum paths.
	Capabilities []Capability
}

type Entry struct {
	Index    uint64 `json:"index"`
	Term     uint64 `json:"term"`
	Kind     string `json:"kind"`
	Data     []byte `json:"data,omitempty"`
	Checksum string `json:"checksum"`
}

type Request struct {
	ReadID       string           `json:"read_id,omitempty"`
	Operation    string           `json:"operation"`
	ClusterID    string           `json:"cluster_id"`
	ConfigHash   string           `json:"config_hash"`
	NodeID       string           `json:"node_id"`
	Term         uint64           `json:"term"`
	LastLogIndex uint64           `json:"last_log_index,omitempty"`
	LastLogTerm  uint64           `json:"last_log_term,omitempty"`
	PrevLogIndex uint64           `json:"prev_log_index,omitempty"`
	PrevLogTerm  uint64           `json:"prev_log_term,omitempty"`
	Entries      []Entry          `json:"entries,omitempty"`
	LeaderCommit uint64           `json:"leader_commit,omitempty"`
	Snapshot     *SnapshotInstall `json:"snapshot,omitempty"`
}

// SnapshotInstall carries one bounded chunk of an already durable applied
// snapshot. Offset is the payload byte offset; identical retries are accepted
// only when their chunk bytes match. Commit, Applied and LastIncludedIndex all
// name the transmitted cut S: installing it may advance the receiver only to S,
// never to a later sender commit. A successful install response is not an
// AppendEntries acknowledgement or vote and cannot advance the leader's commit
// index.
type SnapshotInstall struct {
	Generation        uint64 `json:"generation"`
	LastIncludedIndex uint64 `json:"last_included_index"`
	LastIncludedTerm  uint64 `json:"last_included_term"`
	Commit            uint64 `json:"commit"`
	Applied           uint64 `json:"applied"`
	TotalBytes        int64  `json:"total_bytes"`
	Offset            int64  `json:"offset"`
	PayloadChecksum   string `json:"payload_checksum"`
	ChunkChecksum     string `json:"chunk_checksum"`
	Data              []byte `json:"data,omitempty"`
}

type Response struct {
	ReadID             string       `json:"read_id,omitempty"`
	Role               string       `json:"role"`
	LeaderID           string       `json:"leader_id"`
	Commit             uint64       `json:"commit"`
	CommitTerm         uint64       `json:"commit_term"`
	VotingReady        bool         `json:"voting_ready"`
	NodeID             string       `json:"node_id"`
	ConfigHash         string       `json:"config_hash"`
	Term               uint64       `json:"term"`
	VoteGranted        bool         `json:"vote_granted,omitempty"`
	Success            bool         `json:"success,omitempty"`
	MatchIndex         uint64       `json:"match_index,omitempty"`
	ConflictIndex      uint64       `json:"conflict_index,omitempty"`
	SnapshotGeneration uint64       `json:"snapshot_generation,omitempty"`
	CapabilityVersion  uint32       `json:"capability_version,omitempty"`
	Capabilities       []Capability `json:"capabilities,omitempty"`
}

type Status struct {
	VotingReady        bool   `json:"voting_ready"`
	Term               uint64 `json:"term"`
	Role               string `json:"role"`
	LeaderID           string `json:"leader_id"`
	Commit             uint64 `json:"commit"`
	Applied            uint64 `json:"applied"`
	Last               uint64 `json:"last"`
	SnapshotIndex      uint64 `json:"snapshot_index,omitempty"`
	SnapshotTerm       uint64 `json:"snapshot_term,omitempty"`
	SnapshotGeneration uint64 `json:"snapshot_generation,omitempty"`
	ConfigHash         string `json:"config_hash"`
	Ready              bool   `json:"ready"`
	Error              string `json:"error,omitempty"`
}

// ProposalProof is the weighted Raft state observed while a proposal gate is
// still held after the command has been applied locally. It is intended for
// adapters that already own a higher-level admission gate and need to avoid a
// second Status lock/read solely to validate the completed proposal.
type ProposalProof struct {
	Index   uint64
	Term    uint64
	Applied uint64
	Role    string
	Ready   bool
}

type weightedHardState struct {
	VotingReady bool   `json:"voting_ready"`
	Version     int    `json:"version"`
	ClusterID   string `json:"cluster_id"`
	NodeID      string `json:"node_id"`
	ConfigHash  string `json:"config_hash"`
	Term        uint64 `json:"term"`
	VotedFor    string `json:"voted_for,omitempty"`
	Commit      uint64 `json:"commit"`
	Checksum    string `json:"checksum"`
}

type rawApplyEntry struct {
	index   uint64
	raw     []byte
	decoded *Entry
}

var weightedStateBucket = []byte("weighted-raft-state-v1")
var weightedLogBucket = []byte("weighted-raft-log-v1")
var weightedSnapshotBucket = []byte("weighted-raft-snapshot-v1")
var weightedCompactionBucket = []byte("weighted-raft-compaction-v1")

// Node owns its own WAL. Automatic log compaction remains disabled. An
// explicit CompactWAL call may reclaim only the prefix covered by a verified
// active applied snapshot. A follower behind the durable applied snapshot base
// receives bounded install_snapshot chunks; smaller gaps use AppendEntries and
// committed work resumes from S+1. Apply must durably and idempotently apply
// each command; Start restores an optional snapshot and replays ALL committed
// tail commands. No native database is owned or closed by this type.
type Node struct {
	cfg                                           Config
	db                                            *bolt.DB
	mu                                            sync.Mutex
	entryCache                                    entryDecodeCache
	applyMu                                       sync.Mutex
	snapshotMu                                    sync.Mutex
	state                                         weightedHardState
	pending                                       *pendingProposal
	members                                       map[string]Member
	total                                         uint64
	maxPriority                                   uint32
	last, lastTerm, applied                       uint64
	snapshot                                      snapshotState
	compaction                                    compactionMarker
	restoredSnapshot                              snapshotProof
	verifiedSnapshot                              snapshotProof
	pendingSnapshot                               *Snapshot
	snapshotInstall                               *snapshotInstallState
	activity                                      uint64
	role, leader                                  string
	ready, starting, started, closed, campaigning bool
	recovering                                    bool
	peerVoting                                    map[string]bool
	fatal                                         error
	deadline, heardLeader                         time.Time
	random                                        *rand.Rand
	next, match                                   map[string]uint64
	inflight                                      map[string]bool
	readInflight                                  map[string]bool
	changed                                       chan struct{}
	wakeApply                                     chan struct{}
	wakeReplication                               chan struct{}
	proposal                                      chan struct{}
	ctx                                           context.Context
	cancel                                        context.CancelFunc
	wg                                            sync.WaitGroup
	closeDone                                     chan struct{}
	closeErr                                      error

	// Package-private persistence boundaries; production leaves both nil.
	pendingCommitBefore func() error
	pendingCommitAfter  func()
	// One queued replication kick per fixed peer, protected by mu. A worker
	// consumes it when capturing a request or handing off its ownership.
	replicationWanted map[string]bool

	// Package-private scheduling boundaries; production leaves both nil. They
	// run without mu and must return when the node context is cancelled.
	beforeReplicationRelease  func(string)
	afterReplicationBroadcast func()
}

func weightedChecksum(v any) string {
	b, _ := json.Marshal(v)
	sum := xxh3.Hash128(b).Bytes()
	return hex.EncodeToString(sum[:])
}
func weightedEntryChecksum(e Entry) string            { e.Checksum = ""; return weightedChecksum(e) }
func weightedHardChecksum(s weightedHardState) string { s.Checksum = ""; return weightedChecksum(s) }
func weightedKey(i uint64) []byte                     { var b [8]byte; binary.BigEndian.PutUint64(b[:], i); return b[:] }
func weightedConfigHash(clusterID string, members []Member) string {
	return weightedChecksum(struct {
		ClusterID string
		Members   []Member
	}{clusterID, members})
}

// Open validates durable identity, checksums and the entire log.
// It does not elect, accept RPC, or invoke Apply until Start is called.
func Open(cfg Config) (*Node, error) {
	if cfg.Directory == "" || cfg.ClusterID == "" || cfg.NodeID == "" || cfg.Apply == nil {
		return nil, errors.New("weighted raft requires directory, cluster, node and Apply")
	}
	if cfg.ElectionTimeout == 0 {
		cfg.ElectionTimeout = 750 * time.Millisecond
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = 100 * time.Millisecond
	}
	if cfg.RPCTimeout == 0 {
		cfg.RPCTimeout = 300 * time.Millisecond
	}
	if cfg.HeartbeatInterval <= 0 || cfg.HeartbeatInterval > cfg.ElectionTimeout/3 || cfg.RPCTimeout <= 0 {
		return nil, errors.New("invalid weighted raft timing")
	}
	if cfg.SnapshotInstallTimeout == 0 {
		cfg.SnapshotInstallTimeout = 30 * time.Second
	}
	if cfg.SnapshotInstallTimeout < 0 || cfg.SnapshotInstallTimeout > 10*time.Minute {
		return nil, errors.New("invalid weighted raft snapshot install timeout")
	}
	if cfg.MaxEntryBytes == 0 {
		cfg.MaxEntryBytes = 8 << 20
	}
	if cfg.MaxBatchEntries == 0 {
		cfg.MaxBatchEntries = 64
	}
	if cfg.MaxBatchBytes == 0 {
		cfg.MaxBatchBytes = 8 << 20
	}
	if cfg.MaxSnapshotBytes == 0 {
		cfg.MaxSnapshotBytes = 64 << 20
	}
	if cfg.MaxSnapshotChunkBytes == 0 {
		cfg.MaxSnapshotChunkBytes = min(cfg.MaxBatchBytes, 1<<20, cfg.MaxSnapshotBytes)
	}
	if cfg.MaxBatchBytes < 1 || cfg.MaxBatchBytes > 64<<20 {
		return nil, errors.New("invalid weighted raft batch byte limit")
	}
	if cfg.MaxEntryBytes < 1 || cfg.MaxEntryBytes > 64<<20 || cfg.MaxBatchEntries < 1 || cfg.MaxBatchEntries > 1024 {
		return nil, errors.New("invalid weighted raft limits")
	}
	if cfg.MaxSnapshotBytes < 1 || cfg.MaxSnapshotBytes > 1<<30 {
		return nil, errors.New("invalid weighted raft snapshot limit")
	}
	if cfg.MaxSnapshotChunkBytes < 1 || cfg.MaxSnapshotChunkBytes > 64<<20 || cfg.MaxSnapshotChunkBytes > cfg.MaxSnapshotBytes {
		return nil, errors.New("invalid weighted raft snapshot chunk limit")
	}
	capabilities, err := normalizeCapabilities(cfg.Capabilities)
	if err != nil {
		return nil, err
	}
	cfg.Capabilities = capabilities
	if len(cfg.Members) == 0 {
		cfg.Members = []Member{{ID: cfg.NodeID, Weight: 1, Priority: 100}}
	}
	cfg.Members = append([]Member(nil), cfg.Members...)
	sort.Slice(cfg.Members, func(i, j int) bool { return cfg.Members[i].ID < cfg.Members[j].ID })
	members := make(map[string]Member, len(cfg.Members))
	var total uint64
	var maxPriority uint32
	eligible := false
	for _, m := range cfg.Members {
		if m.ID == "" {
			return nil, errors.New("empty weighted member ID")
		}
		if _, ok := members[m.ID]; ok {
			return nil, errors.New("duplicate weighted member")
		}
		if math.MaxUint64-total < m.Weight {
			return nil, errors.New("weighted quorum sum overflow")
		}
		members[m.ID] = m
		total += m.Weight
		if m.Weight > 0 && m.Priority > 0 {
			eligible = true
			if m.Priority > maxPriority {
				maxPriority = m.Priority
			}
		}
	}
	if _, ok := members[cfg.NodeID]; !ok || total == 0 || !eligible {
		return nil, errors.New("weighted configuration needs local member, voting weight and eligible candidate")
	}
	if len(members) > 1 && cfg.Call == nil {
		return nil, errors.New("weighted raft transport required")
	}
	hash := weightedConfigHash(cfg.ClusterID, cfg.Members)
	if err := os.MkdirAll(cfg.Directory, 0700); err != nil {
		return nil, err
	}
	db, err := bolt.Open(filepath.Join(cfg.Directory, "weighted-raft.db"), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	removeSnapshotInstallArtifacts(cfg.Directory)
	ctx, cancel := context.WithCancel(context.Background())
	r := &Node{closeDone: make(chan struct{}), readInflight: map[string]bool{}, cfg: cfg, db: db, members: members, total: total, maxPriority: maxPriority, role: "follower", random: rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(xxh3.HashString(cfg.NodeID)))), next: map[string]uint64{}, match: map[string]uint64{}, inflight: map[string]bool{}, peerVoting: map[string]bool{}, changed: make(chan struct{}), wakeApply: make(chan struct{}, 1), wakeReplication: make(chan struct{}, 1), proposal: make(chan struct{}, 1), ctx: ctx, cancel: cancel}
	r.proposal <- struct{}{}
	var logFirst, logLast, logLastTerm, logGapFrom, logGapTo uint64
	var rawCompactionMarker []byte
	var compactionMarkerFound bool
	err = db.Update(func(tx *bolt.Tx) error {
		b, e := tx.CreateBucketIfNotExists(weightedStateBucket)
		if e != nil {
			return e
		}
		logs, e := tx.CreateBucketIfNotExists(weightedLogBucket)
		if e != nil {
			return e
		}
		if _, e = tx.CreateBucketIfNotExists(weightedSnapshotBucket); e != nil {
			return e
		}
		compaction, e := tx.CreateBucketIfNotExists(weightedCompactionBucket)
		if e != nil {
			return e
		}
		if value := compaction.Get([]byte("marker")); value != nil {
			rawCompactionMarker = append([]byte(nil), value...)
			compactionMarkerFound = true
		}
		raw := b.Get([]byte("hard"))
		if raw == nil {
			if k, _ := logs.Cursor().First(); k != nil {
				return errors.New("weighted raft log without hard state")
			}
			r.state = weightedHardState{Version: 1, ClusterID: cfg.ClusterID, NodeID: cfg.NodeID, ConfigHash: hash, VotingReady: cfg.Bootstrap}
			return r.putHard(tx)
		}
		if e = json.Unmarshal(raw, &r.state); e != nil {
			return e
		}
		s := r.state
		if s.Version != 1 || s.ClusterID != cfg.ClusterID || s.NodeID != cfg.NodeID || s.ConfigHash != hash || s.Checksum != weightedHardChecksum(s) {
			return errors.New("weighted raft hard state identity or checksum mismatch")
		}
		if s.VotedFor != "" {
			m, ok := members[s.VotedFor]
			if !ok || m.Weight == 0 || m.Priority == 0 || s.Term == 0 {
				return errors.New("invalid persisted weighted vote")
			}
		}
		c := logs.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			var entry Entry
			if len(k) != 8 || json.Unmarshal(v, &entry) != nil || binary.BigEndian.Uint64(k) != entry.Index || entry.Term > s.Term {
				return errors.New("corrupt weighted raft log prefix")
			}
			if logLast > 0 {
				if entry.Index <= logLast || entry.Term < logLastTerm {
					return errors.New("corrupt weighted raft log prefix")
				}
				if entry.Index != logLast+1 {
					if logGapFrom != 0 {
						return errors.New("corrupt weighted raft log has multiple gaps")
					}
					logGapFrom, logGapTo = logLast+1, entry.Index-1
				}
			}
			if e = r.validateEntry(entry); e != nil {
				return e
			}
			if logFirst == 0 {
				logFirst = entry.Index
			}
			logLast, logLastTerm = entry.Index, entry.Term
			r.last, r.lastTerm = entry.Index, entry.Term
		}
		return nil
	})
	if err == nil {
		err = r.loadCompactionMarkerLocked(rawCompactionMarker, compactionMarkerFound)
	}
	if err == nil {
		err = r.loadSnapshotLocked(logFirst, logLast, logLastTerm)
	}
	if err == nil {
		err = r.validateCompactionMarkerLocked(logFirst, logGapFrom)
	}
	if err == nil {
		err = r.validateRetainedLogLocked(logFirst, logLast, logGapFrom, logGapTo)
	}
	if err == nil && r.state.Commit > r.last {
		err = errors.New("weighted raft commit beyond log and snapshot")
	}
	if err == nil {
		err = utils.SyncDir(cfg.Directory)
	}
	if err != nil {
		cancel()
		_ = db.Close()
		return nil, err
	}
	r.resetElectionLocked()
	return r, nil
}
func (r *Node) validateEntry(e Entry) error {
	if e.Index == 0 || e.Term == 0 || len(e.Data) > r.cfg.MaxEntryBytes || (e.Kind != "command" && e.Kind != "noop") || (e.Kind == "noop" && len(e.Data) != 0) || e.Checksum != weightedEntryChecksum(e) {
		return errors.New("invalid weighted raft entry")
	}
	return nil
}
func (r *Node) putHard(tx *bolt.Tx) error {
	r.state.Checksum = weightedHardChecksum(r.state)
	b, e := json.Marshal(r.state)
	if e != nil {
		return e
	}
	return tx.Bucket(weightedStateBucket).Put([]byte("hard"), b)
}
func (r *Node) validateRetainedLogLocked(first, last, gapFrom, gapTo uint64) error {
	snapshotIndex := r.snapshot.LastIncludedIndex
	if snapshotIndex == 0 {
		if first != 0 && first != 1 {
			return errors.New("weighted raft retained log does not begin at one")
		}
		if gapFrom != 0 {
			return fmt.Errorf("weighted raft retained log has a gap %d..%d without a snapshot", gapFrom, gapTo)
		}
		return nil
	}
	// Entries at or below the applied snapshot base may be a retained prefix
	// from an older snapshot. They are never replayed. Any entry above the new
	// base must form the complete S+1..last tail.
	if gapFrom > snapshotIndex || gapTo > snapshotIndex {
		return fmt.Errorf("weighted raft retained log gap %d..%d exceeds snapshot base %d", gapFrom, gapTo, snapshotIndex)
	}
	if last > snapshotIndex && first > snapshotIndex+1 {
		return fmt.Errorf("weighted raft retained log begins at %d after snapshot base %d", first, snapshotIndex)
	}
	return nil
}

func (r *Node) entryLocked(i uint64) (Entry, error) {
	e, found, err := r.entryOptionalLocked(i)
	if err != nil {
		return Entry{}, err
	}
	if i > 0 && !found {
		return Entry{}, fmt.Errorf("missing weighted raft index %d", i)
	}
	return e, nil
}

func (r *Node) entryOptionalLocked(i uint64) (Entry, bool, error) {
	var e Entry
	if i == 0 {
		return e, true, nil
	}
	found := false
	err := r.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(weightedLogBucket).Get(weightedKey(i))
		if b == nil {
			return nil
		}
		found = true
		var err error
		e, err = r.decodeEntryLocked(i, b)
		return err
	})
	return e, found, err
}

func (r *Node) decodeEntryLocked(index uint64, raw []byte) (Entry, error) {
	if cached, ok := r.entryCache.lookup(index, raw); ok {
		return cached, nil
	}
	var entry Entry
	if err := json.Unmarshal(raw, &entry); err != nil {
		return Entry{}, err
	}
	if entry.Index != index {
		return Entry{}, ErrSequence
	}
	if err := r.validateEntry(entry); err != nil {
		return Entry{}, err
	}
	r.entryCache.remember(index, raw, entry)
	return entry, nil
}

// rawEntriesRangeLocked copies a bounded contiguous WAL range while one bbolt
// read transaction is open. Decode and semantic validation remain in the
// apply loop so a malformed later entry still allows the already valid prefix
// to Apply before the same fail-closed error is reported.
func (r *Node) rawEntriesRangeLocked(first, last uint64, maxEntries, maxBytes int) ([]rawApplyEntry, error) {
	if first == 0 || first > last || maxEntries <= 0 {
		return nil, nil
	}
	entries := make([]rawApplyEntry, 0, maxEntries)
	used := 0
	var rangeErr error
	err := r.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(weightedLogBucket)
		for index := first; index <= last && len(entries) < maxEntries; index++ {
			raw := b.Get(weightedKey(index))
			if raw == nil {
				rangeErr = fmt.Errorf("missing weighted raft index %d", index)
				return nil
			}
			if len(entries) > 0 && used+len(raw) > maxBytes {
				return nil
			}
			entries = append(entries, rawApplyEntry{index: index, raw: append([]byte(nil), raw...)})
			used += len(raw)
			if index == ^uint64(0) {
				break
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return entries, rangeErr
}

// entriesRangeLocked reads and validates a contiguous durable range in one
// bbolt read transaction. It stops before an entry that would exceed the
// caller's byte budget, except that the first entry is admitted to preserve
// the single-oversized-entry behavior of the replication path.
func (r *Node) entriesRangeLocked(first, last uint64, maxEntries, maxBytes int) ([]Entry, error) {
	if first == 0 || first > last || maxEntries <= 0 {
		return nil, nil
	}
	entries := make([]Entry, 0, maxEntries)
	used := 0
	err := r.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(weightedLogBucket)
		for index := first; index <= last && len(entries) < maxEntries; index++ {
			raw := b.Get(weightedKey(index))
			if raw == nil {
				return fmt.Errorf("missing weighted raft index %d", index)
			}
			var entry Entry
			if cached, ok := r.entryCache.lookup(index, raw); ok {
				entry = cached
			} else {
				if err := json.Unmarshal(raw, &entry); err != nil {
					return err
				}
				if entry.Index != index {
					return ErrSequence
				}
				if err := r.validateEntry(entry); err != nil {
					return err
				}
				r.entryCache.remember(index, raw, entry)
			}
			if len(entries) > 0 && used+len(entry.Data) > maxBytes {
				break
			}
			entries = append(entries, entry)
			used += len(entry.Data)
			if index == ^uint64(0) {
				break
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return entries, nil
}

// verifyEntriesRangeLocked validates and compares an expected contiguous
// range in one bbolt read transaction. It stops at the first checksum
// mismatch so callers retain the ordinary durable-versus-proposal error
// boundary; malformed durable data still returns an error for fail-closed
// handling by the caller.
func (r *Node) verifyEntriesRangeLocked(expected []Entry) (bool, error) {
	if len(expected) == 0 {
		return true, nil
	}
	matched := true
	err := r.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(weightedLogBucket)
		for _, want := range expected {
			raw := b.Get(weightedKey(want.Index))
			if raw == nil {
				return fmt.Errorf("missing weighted raft index %d", want.Index)
			}
			var durable Entry
			if cached, ok := r.entryCache.lookup(want.Index, raw); ok {
				durable = cached
			} else {
				if err := json.Unmarshal(raw, &durable); err != nil {
					return err
				}
				if durable.Index != want.Index {
					return ErrSequence
				}
				if err := r.validateEntry(durable); err != nil {
					return err
				}
				r.entryCache.remember(want.Index, raw, durable)
			}
			if durable.Checksum != want.Checksum {
				matched = false
				return nil
			}
		}
		return nil
	})
	return matched, err
}

func (r *Node) persistLocked(entries []Entry, truncate uint64) error {
	return r.persistStateLocked(entries, truncate, r.state, nil, nil)
}

// persistStateLocked can write a future hard state without publishing it to
// readers until the synchronous transaction succeeds. The hooks delimit that
// transaction only for package tests; ordinary persistence passes nil.
func (r *Node) persistStateLocked(entries []Entry, truncate uint64, hard weightedHardState, before func() error, after func()) error {
	hard.Checksum = weightedHardChecksum(hard)
	data, err := json.Marshal(hard)
	if err != nil {
		r.failLocked(err)
		return err
	}
	derivable := false
	var tail Entry
	if len(entries) > 0 {
		expected := r.last + 1
		if truncate > 0 {
			expected = truncate
		}
		derivable = expected > 0
		for _, entry := range entries {
			if entry.Index != expected || (r.snapshot.LastIncludedIndex > 0 && entry.Index <= r.snapshot.LastIncludedIndex) {
				derivable = false
				break
			}
			expected++
		}
		if derivable {
			tail = entries[len(entries)-1]
		}
	}
	verifiedLast, verifiedLastTerm := r.snapshot.LastIncludedIndex, r.snapshot.LastIncludedTerm
	err = r.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(weightedLogBucket)
		if truncate > 0 {
			// Handle checked the previous durable commit before advancing the
			// commit included in this same transaction.
			c := b.Cursor()
			for k, _ := c.Seek(weightedKey(truncate)); k != nil; k, _ = c.Next() {
				if e := c.Delete(); e != nil {
					return e
				}
			}
		}
		for _, e := range entries {
			data, err := json.Marshal(e)
			if err != nil {
				return err
			}
			if err = b.Put(weightedKey(e.Index), data); err != nil {
				return err
			}
		}
		if err := tx.Bucket(weightedStateBucket).Put([]byte("hard"), data); err != nil {
			return err
		}
		if before != nil {
			if err := before(); err != nil {
				return err
			}
		}
		if !derivable {
			k, v := b.Cursor().Last()
			if k == nil {
				return nil
			}
			if len(k) != 8 {
				return ErrSequence
			}
			var e Entry
			if err := json.Unmarshal(v, &e); err != nil {
				return err
			}
			if binary.BigEndian.Uint64(k) != e.Index {
				return ErrSequence
			}
			if err := r.validateEntry(e); err != nil {
				return err
			}
			if e.Index >= verifiedLast {
				verifiedLast, verifiedLastTerm = e.Index, e.Term
			}
		}
		return nil
	})
	if err != nil {
		r.failLocked(err)
		return err
	}
	if after != nil {
		after()
	}
	r.state = hard
	// The normal append paths write a contiguous suffix, so the supplied tail
	// is the durable log tail. Publish it without a second read transaction.
	// Other callers verify the durable tail inside the same Update transaction;
	// a malformed value rolls that transaction back and fails the node closed.
	if derivable {
		r.last, r.lastTerm = tail.Index, tail.Term
	} else {
		r.last, r.lastTerm = verifiedLast, verifiedLastTerm
	}
	return nil
}

// termAtLocked resolves a log position from either the retained WAL or the
// durable installed snapshot base. The snapshot is an applied, committed
// prefix; it never answers a vote or quorum acknowledgement by itself.
func (r *Node) termAtLocked(index uint64) (uint64, error) {
	if index == 0 {
		return 0, nil
	}
	if r.snapshot.LastIncludedIndex > 0 && index == r.snapshot.LastIncludedIndex {
		return r.snapshot.LastIncludedTerm, nil
	}
	e, err := r.entryLocked(index)
	if err != nil {
		return 0, err
	}
	return e.Term, nil
}
func (r *Node) signalLocked() { close(r.changed); r.changed = make(chan struct{}) }
func (r *Node) failLocked(err error) {
	if r.fatal == nil {
		r.fatal = err
	}
	r.ready = false
	r.pending = nil
	r.role = "follower"
	r.leader = ""
	r.cancel()
	r.signalLocked()
}
func (r *Node) availableLocked() error {
	if r.closed {
		return ErrClosed
	}
	if r.fatal != nil {
		return fmt.Errorf("weighted raft failed closed: %w", r.fatal)
	}
	if !r.ready {
		return ErrNotReady
	}
	return nil
}
func (r *Node) resetElectionLocked() {
	base := r.cfg.ElectionTimeout
	bias := time.Duration(0)
	m := r.members[r.cfg.NodeID]
	if m.Priority > 0 && r.maxPriority > 0 {
		bias = time.Duration(float64(base) * float64(r.maxPriority-m.Priority) / float64(r.maxPriority))
	}
	r.deadline = time.Now().Add(base + time.Duration(r.random.Int63n(int64(base))) + bias)
}
func (r *Node) Status() Status {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := Status{VotingReady: r.state.VotingReady, Term: r.state.Term, Role: r.role, LeaderID: r.leader, Commit: r.state.Commit, Applied: r.applied, Last: r.last, SnapshotIndex: r.snapshot.LastIncludedIndex, SnapshotTerm: r.snapshot.LastIncludedTerm, SnapshotGeneration: r.snapshot.Generation, ConfigHash: r.state.ConfigHash, Ready: r.ready && !r.closed && r.fatal == nil}
	if r.fatal != nil {
		s.Error = r.fatal.Error()
	}
	return s
}

// Members returns the immutable fixed membership that was validated when the
// node opened. The returned slice and its elements are owned by the caller;
// reading it never opens a transaction or changes consensus state.
func (r *Node) Members() []Member {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Member(nil), r.cfg.Members...)
}

// Start replays all committed commands before admitting RPC and elections.
// Apply callbacks must use native transactional markers to tolerate this replay.
func (r *Node) Start(ctx context.Context) error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return ErrClosed
	}
	if r.started || r.starting {
		r.mu.Unlock()
		return errors.New("weighted raft already started")
	}
	if r.fatal != nil {
		err := r.fatal
		r.mu.Unlock()
		return err
	}
	r.starting = true
	r.wg.Add(1)
	r.mu.Unlock()
	defer r.wg.Done()
	startup, stop := context.WithCancel(ctx)
	stopClose := context.AfterFunc(r.ctx, stop)
	defer stop()
	defer stopClose()
	err := r.restoreSnapshot(startup)
	if err == nil {
		err = r.applyCommitted(startup)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.starting = false
	if err != nil {
		return err
	}
	if r.closed {
		return ErrClosed
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	r.started = true
	r.ready = true
	r.resetElectionLocked()
	r.wg.Add(2)
	go r.run(ctx)
	go r.runApply()
	r.signalLocked()
	return nil
}
func (r *Node) applyCommitted(ctx context.Context) error {
	var pending []rawApplyEntry
	var pendingErr error
	for {
		if len(pending) == 0 {
			r.applyMu.Lock()
			r.mu.Lock()
			if r.fatal != nil {
				err := r.fatal
				r.mu.Unlock()
				r.applyMu.Unlock()
				return err
			}
			if err := ctx.Err(); err != nil {
				r.mu.Unlock()
				r.applyMu.Unlock()
				return err
			}
			if r.applied >= r.state.Commit {
				r.markSnapshotVerifiedLocked()
				r.mu.Unlock()
				r.applyMu.Unlock()
				return nil
			}
			if r.cfg.MaxBatchEntries == 1 || r.state.Commit == r.applied+1 {
				e, err := r.entryLocked(r.applied + 1)
				if err != nil {
					r.failLocked(err)
					r.mu.Unlock()
					r.applyMu.Unlock()
					return err
				}
				pending = []rawApplyEntry{{index: e.Index, decoded: &e}}
				pendingErr = nil
			} else {
				pending, pendingErr = r.rawEntriesRangeLocked(r.applied+1, r.state.Commit, r.cfg.MaxBatchEntries, r.cfg.MaxBatchBytes)
			}
			r.mu.Unlock()
			r.applyMu.Unlock()
			if len(pending) == 0 && pendingErr != nil {
				r.applyMu.Lock()
				r.mu.Lock()
				r.failLocked(pendingErr)
				r.mu.Unlock()
				r.applyMu.Unlock()
				return pendingErr
			}
		}
		raw := pending[0]
		pending = pending[1:]
		r.applyMu.Lock()
		r.mu.Lock()
		if r.fatal != nil {
			err := r.fatal
			r.mu.Unlock()
			r.applyMu.Unlock()
			return err
		}
		if err := ctx.Err(); err != nil {
			r.mu.Unlock()
			r.applyMu.Unlock()
			return err
		}
		// A snapshot or restore may have advanced the applied prefix while the
		// previous prefetched item was being applied. Drop the stale batch and
		// take a fresh contiguous cut rather than overwriting that prefix.
		if r.applied+1 != raw.index || r.state.Commit < raw.index {
			pending = nil
			pendingErr = nil
			r.mu.Unlock()
			r.applyMu.Unlock()
			continue
		}
		var e Entry
		var err error
		if raw.decoded != nil {
			e = *raw.decoded
		} else {
			e, err = r.decodeEntryLocked(raw.index, raw.raw)
		}
		if err != nil {
			r.failLocked(err)
			r.mu.Unlock()
			r.applyMu.Unlock()
			return err
		}
		if e.Kind == "command" && r.cfg.ApplyBatch != nil && len(e.Data) <= r.cfg.MaxBatchBytes {
			consumed, err := r.applyBatchLocked(ctx, e, pending)
			pending = pending[consumed-1:]
			if err == nil && len(pending) == 0 {
				err = pendingErr
			}
			if err != nil {
				r.failLocked(err)
				r.mu.Unlock()
				r.applyMu.Unlock()
				return err
			}
			r.mu.Unlock()
			r.applyMu.Unlock()
			continue
		}
		r.mu.Unlock()
		if e.Kind == "command" {
			err = r.cfg.Apply(ctx, e.Index, e.Term, append([]byte(nil), e.Data...))
		}
		r.mu.Lock()
		if err != nil {
			r.failLocked(err)
			r.mu.Unlock()
			r.applyMu.Unlock()
			return err
		}
		if r.applied+1 != e.Index || r.state.Commit < e.Index {
			err = fmt.Errorf("weighted raft apply prefix changed at index %d", e.Index)
			r.failLocked(err)
			r.mu.Unlock()
			r.applyMu.Unlock()
			return err
		}
		r.applied = e.Index
		r.signalLocked()
		r.mu.Unlock()
		r.applyMu.Unlock()
		if len(pending) == 0 && pendingErr != nil {
			r.applyMu.Lock()
			r.mu.Lock()
			r.failLocked(pendingErr)
			r.mu.Unlock()
			r.applyMu.Unlock()
			return pendingErr
		}
	}
}
func (r *Node) Close() error {
	r.mu.Lock()
	if r.closed {
		done := r.closeDone
		r.mu.Unlock()
		<-done
		r.mu.Lock()
		err := r.closeErr
		r.mu.Unlock()
		return err
	}
	r.closed = true
	r.ready = false
	r.pending = nil
	r.cancel()
	r.signalLocked()
	r.mu.Unlock()
	r.wg.Wait()
	r.snapshotMu.Lock()
	r.dropSnapshotInstall()
	r.mu.Lock()
	r.closeErr = r.db.Close()
	close(r.closeDone)
	err := r.closeErr
	r.mu.Unlock()
	r.snapshotMu.Unlock()
	return err
}
