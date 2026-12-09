package authority

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/utils"
	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

var (
	stateBucket   = []byte("authority-state-v1")
	entriesBucket = []byte("authority-entries-v1")
	// fsmBucket stores the deterministic Raft FSM watermark. It is additive:
	// opening an older database creates it without rewriting any entry.
	fsmBucket              = []byte("authority-raft-fsm-v1")
	migrationFenceBucket   = []byte("authority-migration-fence-v1")
	migrationControlBucket = []byte("authority-migration-control-v1")
	stateKey               = []byte("state")
)

const filename = "authority.db"

type Authority struct {
	// snapshotStartupRetainedHook is a package-private test observation point.
	// Nil in production. It runs under the existing startup/apply ownership
	// after complete native validation and before Raft consumes its old tail;
	// it must never reenter Authority or lend external service ownership.
	snapshotStartupRetainedHook func()
	// Serialized by raftApplyMu. These exact control-log identities exist only
	// while the fresh runtime catches up to its independently proved durable
	// frontier; they confer no permission for a new control command.
	startupControlReplay   *startupControlReplay
	cfg                    Config
	db                     *bolt.DB
	gate                   chan struct{}
	mu                     sync.RWMutex
	state                  Status
	peer                   Peer
	domains                map[string]ApplyFunc
	walOnly                map[string]StageApplyFunc
	walOnlyBatch           map[string]StageBatchApplyFunc
	nativeBatch            map[string]NativeBatchApplyFunc
	nativeRanges           map[string][]string
	nativeRangeWALSuffixes map[string]nativeRangeWALSuffix
	nativeWALSuffixes      map[string]string
	// deferNativeWALJournal merges the local journal and applied state into
	// one bbolt transaction for the explicitly registered native/WAL suffix
	// paths. It is opt-in, weighted-only and installed before consensus starts.
	deferNativeWALJournal       bool
	watermarks                  map[string]func(context.Context) (uint64, error)
	releaseProbeMu              sync.Mutex
	releaseProbeTerm            uint64
	releaseProbeActivation      uint64
	releaseProbeOK              bool
	releaseBatchProbeMu         sync.Mutex
	releaseBatchProbeTerm       uint64
	releaseBatchProbeActivation uint64
	releaseBatchProbeOK         bool
	snapshots                   map[string]SnapshotParticipant
	restartMu                   sync.RWMutex
	restart                     SnapshotRestartState
	restartSet                  bool
	migrationFence              *MigrationFence
	migrationFencePending       atomic.Bool
	deletionFence               *DeletionFence
	servingDrains               map[string]*ServingDrain
	closed                      bool
	raft                        *authorityRaft
	hashicorp                   *authorityHashiCorpRaft
	// hashicorpPoison records a startup restore/apply failure after the
	// HashiCorp node has been closed.  Retrying in the same Authority process
	// could replay a partially restored native state, so callers must reopen
	// after this durable-runtime boundary has failed.
	hashicorpPoison error
	raftApplyMu     sync.Mutex
	// Package-private scheduling boundaries; production leaves both nil.
	afterTransactStatus           func(Status)
	afterJournalTxBeforeRAM       func()
	beforeHashicorpRuntimePublish func()
	// groupFirstHook is a package-private test observation point. It runs in
	// the proposal collector after the first queued caller arrived and before
	// its window opens. Production leaves it nil.
	groupFirstHook func()

	// Package-private transaction boundaries; production leaves both nil.
	walOnlyCommitBefore func() error
	walOnlyCommitAfter  func()
	// Read-only diagnostics. They count consensus proposal calls and the
	// application commands those calls carried; they never gate or alter a
	// proposal, Apply, Sync or confirmation boundary.
	proposalCalls   atomic.Uint64
	proposalEntries atomic.Uint64
	// group is the optional cross-caller proposal coalescer installed by
	// EnableGroupCommit. It is scheduling state only; nil keeps the scalar
	// proposal path byte-identical.
	group atomic.Pointer[groupCommitter]
}

// ProposalCount reports the weighted/HashiCorp consensus proposal calls and
// application commands submitted since Open. This is a diagnostic only: a
// call counted here may still fail definitively or indeterminately.
func (a *Authority) ProposalCount() (calls, entries uint64) {
	if a == nil {
		return 0, 0
	}
	return a.proposalCalls.Load(), a.proposalEntries.Load()
}

func Open(cfg Config) (*Authority, error) {
	if cfg.Directory == "" || cfg.ClusterID == "" || cfg.NodeID == "" || cfg.PeerNodeID == "" || cfg.NodeID == cfg.PeerNodeID || cfg.Incarnation == "" || cfg.Epoch == 0 || (cfg.Role != Leader && cfg.Role != Follower) {
		return nil, errors.New("authority requires directory, distinct nodes, cluster, incarnation, epoch and role")
	}
	engine, err := configuredConsensusEngine(cfg)
	if err != nil {
		return nil, err
	}
	if cfg.ControlOnly && engine.ID != EngineHashiCorpRaft {
		return nil, errors.New("control-only authority requires the HashiCorp Raft engine")
	}
	if cfg.MaxEntryBytes == 0 {
		cfg.MaxEntryBytes = 8 << 20
	}
	if cfg.MaxEntryBytes < 1024 || cfg.MaxEntryBytes > 64<<20 {
		return nil, errors.New("authority entry limit must be 1 KiB..64 MiB")
	}
	if cfg.ReplicationTimeout == 0 {
		cfg.ReplicationTimeout = 15 * time.Second
	}
	if cfg.ReplicationTimeout <= 0 {
		return nil, errors.New("replication timeout must be positive")
	}
	if err := os.MkdirAll(cfg.Directory, 0700); err != nil {
		return nil, err
	}
	if err := ensureConsensusEngineOwnership(cfg.Directory, engine, &cfg); err != nil {
		return nil, err
	}
	db, err := bolt.Open(filepath.Join(cfg.Directory, filename), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	a := &Authority{cfg: cfg, db: db, gate: make(chan struct{}, 1), peer: cfg.Peer, domains: map[string]ApplyFunc{}, watermarks: map[string]func(context.Context) (uint64, error){}, snapshots: map[string]SnapshotParticipant{}}
	a.gate <- struct{}{}
	err = db.Update(func(tx *bolt.Tx) error {
		state, err := tx.CreateBucketIfNotExists(stateBucket)
		if err != nil {
			return err
		}
		if _, err = tx.CreateBucketIfNotExists(entriesBucket); err != nil {
			return err
		}
		if _, err = tx.CreateBucketIfNotExists(fsmBucket); err != nil {
			return err
		}
		fenceBucket, err := tx.CreateBucketIfNotExists(migrationFenceBucket)
		if err != nil {
			return err
		}
		if _, err = tx.CreateBucketIfNotExists(migrationControlBucket); err != nil {
			return err
		}
		if raw := fenceBucket.Get(migrationFenceKey); raw != nil {
			var fence MigrationFence
			if err := decodeDurableMigrationFence(raw, &fence); err != nil {
				return err
			}
			copy := fence
			a.migrationFence = &copy
		}
		deletionFence, err := tx.CreateBucketIfNotExists(deletionFenceBucket)
		if err != nil {
			return err
		}
		if a.deletionFence, err = loadDeletionFence(deletionFence); err != nil {
			return err
		}
		servingDrains, err := tx.CreateBucketIfNotExists(servingDrainBucket)
		if err != nil {
			return err
		}
		if a.servingDrains, err = loadServingDrains(servingDrains); err != nil {
			return err
		}
		data := state.Get(stateKey)
		if data == nil {
			a.state = Status{Version: Version, ClusterID: cfg.ClusterID, NodeID: cfg.NodeID, PeerNodeID: cfg.PeerNodeID, Incarnation: cfg.Incarnation, Epoch: cfg.Epoch, Role: cfg.Role, Consensus: consensusStatus(engine)}
			return putState(tx, a.state)
		}
		if err := json.Unmarshal(data, &a.state); err != nil {
			return err
		}
		s := a.state
		persisted, err := consensusEngineFromStatus(s)
		if err != nil {
			return err
		}
		if persisted != engine {
			return fmt.Errorf("%w: persistent journal engine is %s/v%d, requested %s/v%d",
				ErrEngineConflict, persisted.ID, persisted.Version, engine.ID, engine.Version)
		}
		if s.Version != Version || s.ClusterID != cfg.ClusterID || s.NodeID != cfg.NodeID || s.PeerNodeID != cfg.PeerNodeID || s.Incarnation != cfg.Incarnation || s.Epoch != cfg.Epoch || s.Role != cfg.Role {
			return errors.New("authority identity differs from persistent journal")
		}
		// A process restart always requires explicit reconciliation/activation.
		a.state.Ready = false
		a.state.Active = false
		return putState(tx, a.state)
	})
	if err == nil {
		err = utils.SyncDir(cfg.Directory)
	}
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	if err = a.validateJournal(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return a, nil
}
func putState(tx *bolt.Tx, s Status) error {
	data, err := json.Marshal(s)
	if err != nil {
		return err
	}
	return tx.Bucket(stateBucket).Put(stateKey, data)
}
func seqKey(seq uint64) []byte { var b [8]byte; binary.BigEndian.PutUint64(b[:], seq); return b[:] }
func entryHash(e Entry) string {
	e.Hash = ""
	e.Decision = ""
	b, _ := json.Marshal(e)
	sum := xxh3.Hash128(b).Bytes()
	return hex.EncodeToString(sum[:])
}
func (a *Authority) validateJournal() error {
	return a.db.View(func(tx *bolt.Tx) error {
		var previous string
		var last, decided uint64
		err := tx.Bucket(entriesBucket).ForEach(func(k, v []byte) error {
			var e Entry
			if err := json.Unmarshal(v, &e); err != nil {
				return err
			}
			if len(k) != 8 || binary.BigEndian.Uint64(k) != e.Sequence || e.Sequence != last+1 || e.Previous != previous || e.Hash != entryHash(e) || len(e.Payload) > a.cfg.MaxEntryBytes || (e.Decision != "" && e.Decision != "commit" && e.Decision != "abort") {
				return ErrSequence
			}
			if e.Decision != "" {
				if decided != last {
					return ErrSequence
				}
				decided = e.Sequence
			}
			last = e.Sequence
			previous = e.Hash
			return nil
		})
		if err != nil {
			return err
		}
		s := a.state
		if last != s.Last || previous != s.HeadHash || decided != s.Committed || s.Applied > s.Committed || s.Committed > s.Last || s.Last-s.Committed > 1 {
			return ErrSequence
		}
		return nil
	})
}
func (a *Authority) acquire(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-a.gate:
	}
	if err := ctx.Err(); err != nil {
		a.gate <- struct{}{}
		return err
	}
	a.mu.RLock()
	closed := a.closed
	a.mu.RUnlock()
	if closed {
		a.gate <- struct{}{}
		return ErrClosed
	}
	return nil
}
func (a *Authority) release() { a.gate <- struct{}{} }
func (a *Authority) snapshotState() (Status, *authorityRaft) {
	a.mu.RLock()
	s := a.state
	r := a.raft
	if s.DomainApplied != nil {
		s.DomainApplied = make(map[string]uint64, len(a.state.DomainApplied))
		for k, v := range a.state.DomainApplied {
			s.DomainApplied[k] = v
		}
	}
	a.mu.RUnlock()
	return s, r
}

// journalStatus returns the persisted Authority watermarks without reading
// dynamic consensus metadata. FSM apply already runs under the apply gate and
// must only validate the journal/native prefix; taking the Raft status mutex
// here adds no admission proof and only adds an avoidable consensus read.
func (a *Authority) journalStatus() Status {
	s, _ := a.snapshotState()
	return s
}

// journalStatusApply returns the persisted journal watermarks for the
// serialized FSM apply path. DomainApplied is borrowed read-only: every
// helper that can publish a changed status clones it before mutating the map.
// Keeping this distinction local avoids an otherwise redundant deep copy
// before applyEntryTxWithStatus or tryApplyWALOnly performs its own copy.
func (a *Authority) journalStatusApply() Status {
	a.mu.RLock()
	s := a.state
	a.mu.RUnlock()
	return s
}

// transactStatus snapshots only the scalar journal fields needed to prepare a
// client proposal. Write admission does not inspect DomainApplied; avoiding a
// map clone here keeps the serialized write gate focused on its actual proof.
// Apply, recovery, snapshots, and diagnostics continue to use journalStatus or
// the full Status method where the domain map is part of the contract.
func (a *Authority) transactStatus() Status {
	a.mu.RLock()
	s := a.state
	a.mu.RUnlock()
	s.DomainApplied = nil
	return s
}

func (a *Authority) Status() Status {
	s, r := a.snapshotState()
	if a.cfg.Weighted {
		s.Active, s.Ready, s.Role = false, false, Follower
		if r != nil {
			r.decorate(&s)
		}
	} else if a.cfg.Hashicorp != nil {
		a.mu.RLock()
		h := a.hashicorp
		a.mu.RUnlock()
		if h != nil {
			h.decorate(&s)
		}
	}
	return s
}
func (a *Authority) persistentState(s Status) Status {
	if a.cfg.Weighted {
		s.Role, s.Active, s.Ready = a.cfg.Role, false, false
		s.Term, s.LeaderID = 0, ""
		s.Activation = 0
		return s
	}
	if a.cfg.Hashicorp != nil {
		s.Role, s.Active, s.Ready = a.cfg.Role, false, false
		s.Term, s.LeaderID, s.Activation, s.VotingReady = 0, "", 0, false
	}
	return s
}
func (a *Authority) saveState(s Status) error {
	return a.saveStateTx(s, nil)
}

// saveStateTx persists state and an optional extra mutation in one bbolt
// transaction. The hook is used by the Raft FSM to advance its log watermark
// atomically with the applied-prefix update.
func (a *Authority) saveStateTx(s Status, hook func(*bolt.Tx) error) error {
	s = a.persistentState(s)
	if err := a.db.Update(func(tx *bolt.Tx) error {
		if err := putState(tx, s); err != nil {
			return err
		}
		if hook != nil {
			return hook(tx)
		}
		return nil
	}); err != nil {
		return err
	}
	a.mu.Lock()
	a.state = s
	a.mu.Unlock()
	return nil
}
func (a *Authority) Register(domain string, apply ApplyFunc) error {
	return a.registerDomain(domain, apply, nil, nil, nil)
}

// RegisterWALOnly explicitly registers a domain with no second native
// database: all its state must be reconstructible from the committed journal
// or an exact-cut snapshot. It registers the ordinary Apply together with the
// staged fast path, before consensus starts. Replay, old/pending prefixes and
// aborts retain ordinary Apply semantics. The original Apply must be idempotent
// for the same verified journal sequence, including replay after native state
// reconciliation. Native namespace, placement and Auth domains must use
// Register; they cannot replace their durability edge with this RAM-only
// contract.
func (a *Authority) RegisterWALOnly(domain string, apply ApplyFunc, stage StageApplyFunc) error {
	if stage == nil {
		return errors.New("WAL-only domain requires a stage function")
	}
	return a.registerDomain(domain, apply, stage, nil, nil)
}

// RegisterWALOnlyBatch adds explicit range staging to the WAL-only contract.
// Existing single commands and replay keep their original Apply/Stage paths;
// no command, journal, snapshot or wire format is changed.
func (a *Authority) RegisterWALOnlyBatch(domain string, apply ApplyFunc, stage StageApplyFunc, batch StageBatchApplyFunc) error {
	if stage == nil || batch == nil {
		return errors.New("WAL-only batch domain requires both stage functions")
	}
	return a.registerDomain(domain, apply, stage, batch, nil)
}

// RegisterNativeBatch adds an explicit ordered range edge to an ordinary
// native domain. Single commands, old prefixes, replay and HashiCorp retain the
// original Apply path. Commands, journal entries, snapshots and wire formats
// are unchanged; the native callback only coalesces an already committed range.
func (a *Authority) RegisterNativeBatch(domain string, apply ApplyFunc, batch NativeBatchApplyFunc) error {
	if batch == nil {
		return errors.New("native batch domain requires a batch function")
	}
	return a.registerDomain(domain, apply, nil, nil, batch)
}

func (a *Authority) registerDomain(domain string, apply ApplyFunc, stage StageApplyFunc, batch StageBatchApplyFunc, nativeBatch NativeBatchApplyFunc) error {
	if domain == "" || len(domain) > 128 || apply == nil {
		return errors.New("valid authority domain and apply function required")
	}
	if a.cfg.ControlOnly {
		return errors.New("control-only authority cannot register domains")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return ErrClosed
	}
	if a.state.Active || a.raft != nil || a.hashicorp != nil {
		return errors.New("cannot register a domain after consensus starts or activation")
	}
	if _, ok := a.domains[domain]; ok {
		return errors.New("authority domain already registered")
	}
	a.domains[domain] = apply
	if stage != nil {
		if a.walOnly == nil {
			a.walOnly = make(map[string]StageApplyFunc)
		}
		a.walOnly[domain] = stage
	}
	if batch != nil {
		if a.walOnlyBatch == nil {
			a.walOnlyBatch = make(map[string]StageBatchApplyFunc)
		}
		a.walOnlyBatch[domain] = batch
	}
	if nativeBatch != nil {
		if a.nativeBatch == nil {
			a.nativeBatch = make(map[string]NativeBatchApplyFunc)
		}
		a.nativeBatch[domain] = nativeBatch
	}
	return nil
}

func (a *Authority) RegisterWatermark(domain string, read func(context.Context) (uint64, error)) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return ErrClosed
	}
	if a.state.Active || a.raft != nil || a.hashicorp != nil || a.domains[domain] == nil || read == nil {
		return errors.New("watermark requires an inactive registered domain")
	}
	a.watermarks[domain] = read
	return nil
}
func (a *Authority) validateWatermarks(ctx context.Context) error {
	s := a.Status()
	a.mu.RLock()
	checks := make(map[string]func(context.Context) (uint64, error), len(a.watermarks))
	for k, v := range a.watermarks {
		checks[k] = v
	}
	a.mu.RUnlock()
	for domain, read := range checks {
		seq, err := read(ctx)
		if err != nil {
			return err
		}
		if seq != s.DomainApplied[domain] {
			return fmt.Errorf("%w: domain %s native seq %d differs from committed %d", ErrDiverged, domain, seq, s.DomainApplied[domain])
		}
	}
	return nil
}
func (a *Authority) SetPeer(peer Peer) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.state.Active {
		return errors.New("quiesce authority before replacing peer")
	}
	if a.closed {
		return ErrClosed
	}
	a.peer = peer
	return nil
}
func (a *Authority) getEntry(seq uint64) (Entry, error) {
	var e Entry
	err := a.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(entriesBucket).Get(seqKey(seq))
		if b == nil {
			return ErrSequence
		}
		return json.Unmarshal(b, &e)
	})
	return e, err
}

// getEntryBatch reads a bounded contiguous journal window in one read
// transaction. Native replay applies entries only after this transaction has
// closed, so the read transaction never overlaps the write transactions used
// by applyEntryTx. The byte cap keeps recovery memory bounded even when an
// Authority entry is near the configured maximum size.
func (a *Authority) getEntryBatch(start, end uint64) ([]Entry, error) {
	if start == 0 || end < start {
		return nil, ErrSequence
	}
	const (
		maxReplayReadEntries = 128
		maxReplayReadBytes   = 4 << 20
	)
	capacity := end - start + 1
	if capacity > maxReplayReadEntries {
		capacity = maxReplayReadEntries
	}
	entries := make([]Entry, 0, capacity)
	bytesRead := 0
	err := a.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(entriesBucket)
		if bucket == nil {
			return ErrSequence
		}
		for sequence := start; ; sequence++ {
			raw := bucket.Get(seqKey(sequence))
			if raw == nil {
				return ErrSequence
			}
			// A single large entry is still read so callers can make progress;
			// subsequent entries are left for the next bounded window.
			if len(entries) > 0 && bytesRead+len(raw) > maxReplayReadBytes {
				break
			}
			var entry Entry
			if err := json.Unmarshal(raw, &entry); err != nil {
				return err
			}
			entries = append(entries, entry)
			bytesRead += len(raw)
			if sequence == end || len(entries) >= maxReplayReadEntries {
				break
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(entries) == 0 {
		return nil, ErrSequence
	}
	return entries, nil
}
func (a *Authority) storeEntry(e Entry) error {
	return a.storeEntryInternal(e, false)
}

// storeEntryValidated is the internal apply path for an entry whose hash was
// already checked by the caller. The ordinary storeEntry wrapper deliberately
// keeps its own hash check for replication/recovery and other untrusted entry
// sources.
func (a *Authority) storeEntryValidated(e Entry) error {
	return a.storeEntryInternal(e, true)
}

func (a *Authority) storeEntryInternal(e Entry, hashValidated bool) error {
	s := a.journalStatus()
	if e.Sequence == s.Last+1 {
		if s.Last != s.Committed || e.Previous != s.HeadHash || e.Decision != "" {
			return ErrSequence
		}
		s.Last = e.Sequence
		s.HeadHash = e.Hash
		s.Pending = true
	} else if e.Sequence == s.Last {
		old, err := a.getEntry(e.Sequence)
		if err != nil {
			return err
		}
		if old.Hash != e.Hash || old.Decision != "" && old.Decision != e.Decision {
			return ErrDiverged
		}
	} else {
		return ErrSequence
	}
	if (!hashValidated && e.Hash != entryHash(e)) || len(e.Payload) > a.cfg.MaxEntryBytes {
		return ErrSequence
	}
	if e.Decision != "" {
		if e.Decision != "commit" && e.Decision != "abort" {
			return ErrSequence
		}
		s.Committed = e.Sequence
	}
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	s = a.persistentState(s)
	if err = a.db.Update(func(tx *bolt.Tx) error {
		if err := tx.Bucket(entriesBucket).Put(seqKey(e.Sequence), data); err != nil {
			return err
		}
		return putState(tx, s)
	}); err != nil {
		return err
	}
	a.mu.Lock()
	a.state = s
	a.mu.Unlock()
	return nil
}

// storeCommittedEntry records a Raft command and its durable decision in one
// Authority transaction. The consensus engine has already persisted the
// command on a quorum before invoking the application FSM, so an intermediate
// pending journal write only adds another fsync. A native Apply failure still
// leaves Committed ahead of Applied (and therefore Pending=true); replay sees
// the committed entry and retries the idempotent native Apply.
func (a *Authority) storeCommittedEntry(e Entry) error {
	_, err := a.storeCommittedEntryWithStatus(e, a.journalStatus())
	return err
}

// storeCommittedEntryWithStatus is the serialized apply form. The caller
// supplies the already captured journal watermarks and receives the updated
// copy for the following apply step. Callers outside that path use
// storeCommittedEntry so they cannot accidentally reuse stale state.
func (a *Authority) storeCommittedEntryWithStatus(e Entry, s Status) (Status, error) {
	return a.storeCommittedEntryWithStatusInternal(e, s, false)
}

// storeCommittedEntryWithStatusValidated is used only after the serialized
// apply caller has checked the command identity. Keeping the ordinary wrapper
// checked protects direct recovery/administrative callers and package tests.
func (a *Authority) storeCommittedEntryWithStatusValidated(e Entry, s Status) (Status, error) {
	return a.storeCommittedEntryWithStatusInternal(e, s, true)
}

func (a *Authority) storeCommittedEntryWithStatusInternal(e Entry, s Status, hashValidated bool) (Status, error) {
	if e.Decision != "commit" && e.Decision != "abort" {
		return Status{}, ErrSequence
	}
	if e.Sequence == s.Last+1 {
		if s.Last != s.Committed || e.Previous != s.HeadHash {
			return Status{}, ErrSequence
		}
		s.Last = e.Sequence
		s.HeadHash = e.Hash
	} else if e.Sequence == s.Last {
		old, err := a.getEntry(e.Sequence)
		if err != nil {
			return Status{}, err
		}
		if old.Hash != e.Hash {
			return Status{}, ErrDiverged
		}
		if old.Decision != "" && old.Decision != e.Decision {
			return Status{}, ErrDiverged
		}
	} else {
		return Status{}, ErrSequence
	}
	if (!hashValidated && e.Hash != entryHash(e)) || len(e.Payload) > a.cfg.MaxEntryBytes {
		return Status{}, ErrSequence
	}
	s.Committed = e.Sequence
	s.Pending = true
	data, err := json.Marshal(e)
	if err != nil {
		return Status{}, err
	}
	s = a.persistentState(s)
	if err = a.db.Update(func(tx *bolt.Tx) error {
		if err := tx.Bucket(entriesBucket).Put(seqKey(e.Sequence), data); err != nil {
			return err
		}
		return putState(tx, s)
	}); err != nil {
		return Status{}, err
	}
	if a.afterJournalTxBeforeRAM != nil {
		a.afterJournalTxBeforeRAM()
	}
	a.mu.Lock()
	a.state = s
	a.mu.Unlock()
	return s, nil
}

// storeCommittedRangeWithStatus persists a fresh, contiguous command range in
// one Authority transaction. Raft already made these commands durable; this
// transaction only advances the replay journal. Native Apply still runs after
// it returns, so a crash or native error retains the exact committed/Pending
// prefix and ordinary replay can retry the idempotent native work.
func (a *Authority) storeCommittedRangeWithStatus(entries []Entry, s Status) (Status, error) {
	if len(entries) == 0 || len(entries) > MaxWALOnlyBatchEntries {
		return Status{}, ErrSequence
	}
	if s.Pending || s.Last != s.Committed || s.Applied != s.Committed {
		return Status{}, ErrSequence
	}
	data := make([][]byte, len(entries))
	for i := range entries {
		e := entries[i]
		if e.Decision != "" || e.Sequence != s.Last+1 || e.Previous != s.HeadHash ||
			e.Hash != entryHash(e) || len(e.Payload) > a.cfg.MaxEntryBytes {
			return Status{}, ErrSequence
		}
		e.Decision = "commit"
		encoded, err := json.Marshal(e)
		if err != nil {
			return Status{}, err
		}
		data[i] = encoded
		s.Last, s.Committed, s.HeadHash = e.Sequence, e.Sequence, e.Hash
	}
	s.Pending = true
	s = a.persistentState(s)
	if err := a.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(entriesBucket)
		for i := range entries {
			if err := bucket.Put(seqKey(entries[i].Sequence), data[i]); err != nil {
				return err
			}
		}
		return putState(tx, s)
	}); err != nil {
		return Status{}, err
	}
	if a.afterJournalTxBeforeRAM != nil {
		// This hook observes one durable range transaction, not one call per
		// command. The Authority state publication remains the following step.
		a.afterJournalTxBeforeRAM()
	}
	a.mu.Lock()
	a.state = s
	a.mu.Unlock()
	return s, nil
}

// markAppliedRange publishes a native-synced contiguous range in one Authority
// transaction. It is used only after the complete committed range and native
// ApplyBatch succeeded, so neither cancellation nor a later failure can claim a
// prefix that never reached the second database.
func (a *Authority) markAppliedRange(entries []Entry, s Status) error {
	if len(entries) == 0 || entries[len(entries)-1].Sequence != s.Last || entries[0].Sequence != s.Applied+1 {
		return ErrSequence
	}
	s.DomainApplied = cloneDomainApplied(s.DomainApplied)
	if s.DomainApplied == nil {
		s.DomainApplied = make(map[string]uint64)
	}
	for i, e := range entries {
		if e.Sequence != s.Applied+uint64(i)+1 {
			return ErrSequence
		}
		s.DomainApplied[e.Domain] = e.Sequence
	}
	s.Applied = entries[len(entries)-1].Sequence
	s.Pending = s.Last != s.Applied
	return a.saveStateTx(s, nil)
}

func (a *Authority) applyEntry(ctx context.Context, e Entry) error {
	return a.applyEntryTx(ctx, e, nil)
}

// applyEntryTx applies one decided entry and writes the optional hook in the
// same transaction as the applied-prefix update. When the entry is already
// applied the hook still runs in an isolated transaction so callers can record
// idempotent progress (for example a Raft log watermark).
func (a *Authority) applyEntryTx(ctx context.Context, e Entry, hook func(*bolt.Tx) error) error {
	return a.applyEntryTxWithStatus(ctx, e, hook, a.journalStatus())
}

// applyEntryTxWithStatus reuses the serialized caller's journal snapshot
// between the durable commit and native Apply, avoiding another status-lock
// read and DomainApplied clone.
func (a *Authority) applyEntryTxWithStatus(ctx context.Context, e Entry, hook func(*bolt.Tx) error, s Status) error {
	if e.Sequence > s.Applied+1 || e.Decision == "" {
		return ErrSequence
	}
	if e.Decision == "commit" {
		a.mu.RLock()
		apply := a.domains[e.Domain]
		a.mu.RUnlock()
		if apply == nil {
			return fmt.Errorf("authority domain %q not registered", e.Domain)
		}
		if err := apply(ctx, e.Sequence, e.Payload); err != nil {
			return err
		}
	}
	if e.Sequence <= s.Applied {
		if hook == nil {
			return nil
		}
		return a.db.Update(func(tx *bolt.Tx) error { return hook(tx) })
	}
	s.Applied = e.Sequence
	if e.Decision == "commit" {
		if s.DomainApplied == nil {
			s.DomainApplied = make(map[string]uint64)
		} else {
			// storeCommittedEntryWithStatus has already published its returned
			// state. Do not mutate that state's map while Status may be copying it.
			s.DomainApplied = cloneDomainApplied(s.DomainApplied)
		}
		s.DomainApplied[e.Domain] = e.Sequence
	}
	s.Pending = s.Last != s.Applied
	return a.saveStateTx(s, hook)
}
func (a *Authority) peerCall(ctx context.Context, op string, e *Entry, seq uint64) (Response, error) {
	a.mu.RLock()
	peer := a.peer
	s := a.state
	a.mu.RUnlock()
	if peer == nil {
		return Response{}, errors.New("metadata standby is unavailable")
	}
	callCtx, cancel := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
	defer cancel()
	return peer.Call(callCtx, Request{Operation: op, ClusterID: s.ClusterID, NodeID: s.NodeID, Epoch: s.Epoch, Incarnation: s.Incarnation, Entry: e, Sequence: seq})
}
func verifyPeerStatus(operation string, e Entry, got Status) error {
	if got.HeadHash != e.Hash || got.Last != e.Sequence {
		return fmt.Errorf("%w: standby did not persist identical %s", ErrDiverged, operation)
	}
	if operation == "decide" && (got.Committed != e.Sequence || got.Applied != e.Sequence) {
		return fmt.Errorf("%w: standby did not apply identical decision", ErrDiverged)
	}
	return nil
}
func (a *Authority) block(err error) error {
	s := a.Status()
	s.Ready = false
	s.Active = false
	persistErr := a.saveState(s)
	return errors.Join(ErrIndeterminate, err, persistErr)
}
func (a *Authority) Commit(ctx context.Context, domain string, payload []byte) (Result, error) {
	return a.Transact(ctx, domain, func(context.Context, uint64) ([]byte, error) { return payload, nil })
}
func (a *Authority) Transact(ctx context.Context, domain string, prepare PrepareFunc) (Result, error) {
	if a.cfg.Weighted {
		return a.weightedTransact(ctx, domain, prepare, false)
	}
	if a.cfg.Hashicorp != nil {
		return a.hashicorpTransact(ctx, domain, prepare, false)
	}
	if err := a.acquire(ctx); err != nil {
		return Result{}, err
	}
	defer a.release()
	if a.migrationFenced() {
		return Result{}, ErrMigrationFenced
	}
	s := a.Status()
	if s.Role != Leader {
		return Result{}, ErrNotLeader
	}
	if !s.Active || !s.Ready || s.Pending {
		return Result{}, fmt.Errorf("%w: role=%s ready=%t active=%t pending=%t last=%d committed=%d applied=%d", ErrNotReady, s.Role, s.Ready, s.Active, s.Pending, s.Last, s.Committed, s.Applied)
	}
	a.mu.RLock()
	apply := a.domains[domain]
	a.mu.RUnlock()
	if prepare == nil || apply == nil {
		return Result{}, errors.New("authority domain is not registered")
	}
	payload, err := prepare(ctx, s.Last+1)
	if err != nil {
		return Result{}, err
	}
	if len(payload) > a.cfg.MaxEntryBytes {
		return Result{}, errors.New("authority payload exceeds limit")
	}
	if err = ctx.Err(); err != nil {
		return Result{}, err
	}
	e := Entry{Sequence: s.Last + 1, Epoch: s.Epoch, Incarnation: s.Incarnation, Domain: domain, Payload: append([]byte(nil), payload...), Previous: s.HeadHash}
	e.Hash = entryHash(e)
	if err = a.storeEntry(e); err != nil {
		return Result{}, a.block(err)
	}
	response, err := a.peerCall(ctx, "prepare", &e, 0)
	if err != nil {
		return Result{}, a.block(err)
	}
	if err = verifyPeerStatus("prepare", e, response.Status); err != nil {
		return Result{}, a.block(err)
	}
	if err = ctx.Err(); err != nil {
		return Result{}, a.block(err)
	}
	e.Decision = "commit"
	if err = a.storeEntry(e); err != nil {
		return Result{}, a.block(err)
	}
	// Once the decision is durable, caller cancellation cannot undo it. Finish
	// under a bounded authority-owned context, or block until reconciliation.
	finish, stop := context.WithTimeout(context.Background(), a.cfg.ReplicationTimeout)
	defer stop()
	response, err = a.peerCall(finish, "decide", &e, 0)
	if err != nil {
		return Result{}, a.block(err)
	}
	if err = verifyPeerStatus("decide", e, response.Status); err != nil {
		return Result{}, a.block(err)
	}
	if err = a.applyEntry(finish, e); err != nil {
		return Result{}, a.block(err)
	}
	return Result{e.Sequence, s.Epoch, s.Incarnation}, nil
}
func (a *Authority) ViewBarrier(ctx context.Context, fn func(Status) error) error {
	if a.cfg.Weighted {
		return a.weightedView(ctx, fn)
	}
	if a.cfg.Hashicorp != nil {
		return a.hashicorpView(ctx, fn)
	}
	if fn == nil {
		return errors.New("authority view callback required")
	}
	if err := a.acquire(ctx); err != nil {
		return err
	}
	defer a.release()
	fencedRead := false
	if fence, ok := a.migrationFenceReadFor(ctx); ok {
		_ = fence
		fencedRead = true
	} else if a.migrationFenced() {
		return ErrMigrationFenced
	}
	s := a.Status()
	if s.Role != Leader {
		return ErrNotLeader
	}
	if !s.Ready || s.Pending || s.Applied != s.Committed || (!s.Active && !fencedRead) {
		return ErrNotReady
	}
	return fn(s)
}
func (a *Authority) Quiesce(ctx context.Context, fn func(Status) error) error {
	return a.ViewBarrier(ctx, fn)
}

// Check waits for an in-progress commit, then checks service admission. It
// releases the gate before callbacks which may themselves transact.
func (a *Authority) Check(ctx context.Context) error {
	if a.cfg.Weighted {
		return a.weightedView(ctx, func(Status) error { return nil })
	}
	if a.cfg.Hashicorp != nil {
		return a.hashicorpView(ctx, func(Status) error { return nil })
	}
	if err := a.acquire(ctx); err != nil {
		return err
	}
	defer a.release()
	if a.migrationFenced() {
		return ErrMigrationFenced
	}
	s := a.Status()
	if s.Role != Leader {
		return ErrNotLeader
	}
	if !s.Ready || !s.Active || s.Pending {
		return ErrNotReady
	}
	return nil
}

func (a *Authority) Deactivate(ctx context.Context) error {
	if err := a.acquire(ctx); err != nil {
		return err
	}
	defer a.release()
	s := a.Status()
	if a.cfg.Hashicorp != nil {
		a.mu.RLock()
		h := a.hashicorp
		a.mu.RUnlock()
		if h != nil {
			h.suspended.Store(true)
			h.activeTerm.Store(0)
		}
	}
	s.Active = false
	return a.saveState(s)
}

// Activate opens the client read/write gate only after the caller has durably
// installed this exact epoch/incarnation at every configured Data node.
func (a *Authority) Activate(ctx context.Context, installDataGates func(context.Context, Status) error) error {
	if a.cfg.Hashicorp != nil {
		return errors.New("HashiCorp Authority activation is owned by StartHashiCorpRaft")
	}
	if installDataGates == nil {
		return errors.New("Data gate acknowledgement callback is required")
	}
	if err := a.acquire(ctx); err != nil {
		return err
	}
	defer a.release()
	s := a.Status()
	if s.Role != Leader {
		return ErrNotLeader
	}
	if !s.Ready || s.Pending || s.Applied != s.Committed {
		return ErrNotReady
	}
	peer, err := a.peerCall(ctx, "status", nil, 0)
	if err != nil {
		return err
	}
	if err := compatibleStatus(s, peer.Status); err != nil {
		return err
	}
	if peer.Status.Committed != s.Committed || peer.Status.Applied != s.Applied || peer.Status.HeadHash != s.HeadHash {
		return ErrDiverged
	}
	if err := installDataGates(ctx, s); err != nil {
		return err
	}
	s.Active = true
	return a.saveState(s)
}
func (a *Authority) Close() error {
	// Stop the proposal collector first: it must fail or finish its queued
	// plans before Close takes the gate, otherwise a shared range could start
	// after the Authority began closing.
	a.stopGroupCommit()
	<-a.gate
	defer a.release()
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return nil
	}
	a.closed = true
	a.mu.Unlock()
	if a.cfg.Weighted {
		a.stopWeighted()
	}
	if a.cfg.Hashicorp != nil {
		a.stopHashiCorp()
	}
	a.raftApplyMu.Lock()
	a.startupControlReplay = nil
	a.raftApplyMu.Unlock()
	return a.db.Close()
}
