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
	Directory, ClusterID, NodeID                   string
	Members                                        []Member
	Bootstrap                                      bool // Only provision an entirely new cluster; never use to reopen a lost voter disk.
	Call                                           func(context.Context, string, Request) (Response, error)
	Apply                                          func(context.Context, uint64, uint64, []byte) error
	RestoreSnapshot                                func(context.Context, Snapshot) error
	ElectionTimeout, HeartbeatInterval, RPCTimeout time.Duration
	MaxEntryBytes, MaxBatchEntries, MaxBatchBytes  int
	MaxSnapshotBytes                               int
}

type Entry struct {
	Index    uint64 `json:"index"`
	Term     uint64 `json:"term"`
	Kind     string `json:"kind"`
	Data     []byte `json:"data,omitempty"`
	Checksum string `json:"checksum"`
}

type Request struct {
	ReadID       string  `json:"read_id,omitempty"`
	Operation    string  `json:"operation"`
	ClusterID    string  `json:"cluster_id"`
	ConfigHash   string  `json:"config_hash"`
	NodeID       string  `json:"node_id"`
	Term         uint64  `json:"term"`
	LastLogIndex uint64  `json:"last_log_index,omitempty"`
	LastLogTerm  uint64  `json:"last_log_term,omitempty"`
	PrevLogIndex uint64  `json:"prev_log_index,omitempty"`
	PrevLogTerm  uint64  `json:"prev_log_term,omitempty"`
	Entries      []Entry `json:"entries,omitempty"`
	LeaderCommit uint64  `json:"leader_commit,omitempty"`
}

type Response struct {
	ReadID        string `json:"read_id,omitempty"`
	Role          string `json:"role"`
	LeaderID      string `json:"leader_id"`
	Commit        uint64 `json:"commit"`
	CommitTerm    uint64 `json:"commit_term"`
	VotingReady   bool   `json:"voting_ready"`
	NodeID        string `json:"node_id"`
	ConfigHash    string `json:"config_hash"`
	Term          uint64 `json:"term"`
	VoteGranted   bool   `json:"vote_granted,omitempty"`
	Success       bool   `json:"success,omitempty"`
	MatchIndex    uint64 `json:"match_index,omitempty"`
	ConflictIndex uint64 `json:"conflict_index,omitempty"`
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

var weightedStateBucket = []byte("weighted-raft-state-v1")
var weightedLogBucket = []byte("weighted-raft-log-v1")
var weightedSnapshotBucket = []byte("weighted-raft-snapshot-v1")

// Node owns its own WAL. It does not compact: an empty learner/voter
// receives the complete retained log. Apply must durably and idempotently apply
// each command; Start replays ALL committed commands on every process restart.
// No native database is owned or closed by this type.
type Node struct {
	cfg                                           Config
	db                                            *bolt.DB
	mu                                            sync.Mutex
	applyMu                                       sync.Mutex
	snapshotMu                                    sync.Mutex
	state                                         weightedHardState
	members                                       map[string]Member
	total                                         uint64
	maxPriority                                   uint32
	last, lastTerm, applied                       uint64
	snapshot                                      snapshotState
	pendingSnapshot                               *Snapshot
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
	if cfg.MaxBatchBytes < 1 || cfg.MaxBatchBytes > 64<<20 {
		return nil, errors.New("invalid weighted raft batch byte limit")
	}
	if cfg.MaxEntryBytes < 1 || cfg.MaxEntryBytes > 64<<20 || cfg.MaxBatchEntries < 1 || cfg.MaxBatchEntries > 1024 {
		return nil, errors.New("invalid weighted raft limits")
	}
	if cfg.MaxSnapshotBytes < 1 || cfg.MaxSnapshotBytes > 1<<30 {
		return nil, errors.New("invalid weighted raft snapshot limit")
	}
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
	ctx, cancel := context.WithCancel(context.Background())
	r := &Node{closeDone: make(chan struct{}), readInflight: map[string]bool{}, cfg: cfg, db: db, members: members, total: total, maxPriority: maxPriority, role: "follower", random: rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(xxh3.HashString(cfg.NodeID)))), next: map[string]uint64{}, match: map[string]uint64{}, inflight: map[string]bool{}, peerVoting: map[string]bool{}, changed: make(chan struct{}), wakeApply: make(chan struct{}, 1), wakeReplication: make(chan struct{}, 1), proposal: make(chan struct{}, 1), ctx: ctx, cancel: cancel}
	r.proposal <- struct{}{}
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
			if len(k) != 8 || json.Unmarshal(v, &entry) != nil || entry.Index != r.last+1 || binary.BigEndian.Uint64(k) != entry.Index || entry.Term < r.lastTerm || entry.Term > s.Term {
				return errors.New("corrupt weighted raft log prefix")
			}
			if e = r.validateEntry(entry); e != nil {
				return e
			}
			r.last = entry.Index
			r.lastTerm = entry.Term
		}
		if s.Commit > r.last {
			return errors.New("weighted raft commit beyond log")
		}
		return nil
	})
	if err == nil {
		err = r.loadSnapshotLocked()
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
func (r *Node) entryLocked(i uint64) (Entry, error) {
	var e Entry
	if i == 0 {
		return e, nil
	}
	err := r.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(weightedLogBucket).Get(weightedKey(i))
		if b == nil {
			return fmt.Errorf("missing weighted raft index %d", i)
		}
		if err := json.Unmarshal(b, &e); err != nil {
			return err
		}
		if e.Index != i {
			return ErrSequence
		}
		return r.validateEntry(e)
	})
	return e, err
}
func (r *Node) persistLocked(entries []Entry, truncate uint64) error {
	err := r.db.Update(func(tx *bolt.Tx) error {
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
		return r.putHard(tx)
	})
	if err != nil {
		r.failLocked(err)
		return err
	}
	err = r.db.View(func(tx *bolt.Tx) error {
		k, v := tx.Bucket(weightedLogBucket).Cursor().Last()
		if k == nil {
			r.last = 0
			r.lastTerm = 0
			return nil
		}
		var e Entry
		if err := json.Unmarshal(v, &e); err != nil {
			return err
		}
		r.last = e.Index
		r.lastTerm = e.Term
		return nil
	})
	if err != nil {
		r.failLocked(err)
	}
	return err
}
func (r *Node) signalLocked() { close(r.changed); r.changed = make(chan struct{}) }
func (r *Node) failLocked(err error) {
	if r.fatal == nil {
		r.fatal = err
	}
	r.ready = false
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
	for {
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
			r.mu.Unlock()
			r.applyMu.Unlock()
			return nil
		}
		e, err := r.entryLocked(r.applied + 1)
		if err != nil {
			r.failLocked(err)
			r.mu.Unlock()
			r.applyMu.Unlock()
			return err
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
		r.applied = e.Index
		r.signalLocked()
		r.mu.Unlock()
		r.applyMu.Unlock()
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
	r.cancel()
	r.signalLocked()
	r.mu.Unlock()
	r.wg.Wait()
	r.snapshotMu.Lock()
	r.mu.Lock()
	r.closeErr = r.db.Close()
	close(r.closeDone)
	err := r.closeErr
	r.mu.Unlock()
	r.snapshotMu.Unlock()
	return err
}
