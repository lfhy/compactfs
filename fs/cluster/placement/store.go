// Package placement publishes opaque backend objects to three Data nodes.
// Its local index has a single metadata writer; Meta replication and fencing
// are responsibilities of the process which owns this store.
package placement

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	mathrand "math/rand/v2"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/lfhy/compactfs/utils"
	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

const Replicas = 3

var (
	ErrInsufficientNodes = errors.New("three distinct healthy data nodes required")
	ErrUnavailable       = errors.New("all recorded data replicas unavailable")
	ErrListLimit         = errors.New("cluster object listing exceeds configured limit")
	objectsBucket        = []byte("objects-v1")
	volumesBucket        = []byte("data-volumes-v1")
	formatBucket         = []byte("format")
)

// Member comes from a lease-aware registry. Draining members remain readable
// but accept no new placement. Capacity and FreeBytes are bytes; zero Capacity
// preserves the legacy unknown-capacity behavior. Weight zero means automatic.
type Member struct {
	NodeID             string   `json:"node_id"`
	Region             string   `json:"region,omitempty"`
	StorageIncarnation string   `json:"storage_incarnation"`
	Endpoints          []string `json:"endpoints"`
	Healthy            bool     `json:"healthy"`
	Capacity           int64    `json:"capacity,omitempty"`
	FreeBytes          int64    `json:"free_bytes,omitempty"`
	Weight             float64  `json:"weight,omitempty"`
	Draining           bool     `json:"draining,omitempty"`
}

type Config struct {
	Path           string
	Region         string
	Nodes          func() []Member
	Client         *clusterdata.Client
	MaxObjectBytes int64
	MaxConcurrent  int
	MaxListEntries int
	// PrepareTTL bounds unpublished plans and their GC retention. It must cover
	// the caller's maximum data/metadata publication lease (default ten minutes).
	PrepareTTL        time.Duration
	DataVolumeBytes   int64
	DataVolumeObjects int
	DataVolumeSlots   int
}

type Replica struct {
	NodeID             string `json:"node_id"`
	StorageIncarnation string `json:"storage_incarnation"`
}
type Record struct {
	Version      int                    `json:"version"`
	DataVolumeID string                 `json:"data_volume_id"`
	Descriptor   clusterdata.Descriptor `json:"descriptor"`
	Replicas     []Replica              `json:"replicas,omitempty"`
	ModTime      time.Time              `json:"mod_time"`
}

// Store borrows Client and Nodes. Each active Put/Get owns at most one bounded
// object buffer; concurrent replica uploads read that same immutable buffer.
type Store struct {
	*storeState
	namespaceID string
	borrowed    bool
}

type storeState struct {
	cfg              Config
	db               *bolt.DB
	dbFile           os.FileInfo
	operationMu      operationGate
	sessions         atomic.Int64
	closed           bool
	closeErr         error
	failure          error
	slots            chan struct{}
	locks            [128]chan struct{}
	commit           CommitFunc
	batchCommit      BatchCommitFunc
	batchProofCommit BatchWithProofCommitFunc
	admissionMu      sync.RWMutex
	admission        AdmissionFunc
	sweepAdmission   AdmissionFunc
	identity         string
	identityMu       sync.RWMutex
	identityPinned   bool
	maintenance      chan struct{}
	prepareMu        sync.Mutex
	prepared         map[string]preparedProtection
	nextPrepareSweep time.Time
	indexEpoch       uint64
	mutationEpoch    atomic.Uint64
	applyMu          chan struct{}
	syncIndex        func() error
	volumeMu         sync.RWMutex
	routingErr       error
	volumes          map[string]DataVolume
	activeVolumes    map[volumeSlot]string
	allocation       chan struct{}
	reservationMu    sync.Mutex
	reservations     map[string]volumeReservation
	pendingVolumes   map[string]volumePending
	volumeLimit      int
}

// operationGate admits ordinary Store operations concurrently while no
// replacement is pending. Once replacement or Close publishes writer intent,
// new ordinary operations fail fast with ErrActiveSnapshotBusy; existing
// operations continue and the writer waits for them to drain. This bounded
// rejection avoids writer-preference re-entry deadlocks: a context-carried
// operation session (GC callbacks) and a commit's synchronous Apply are
// admitted while their outer operation remains active, and a callback that
// re-enters without that session fails instead of wedging an existing
// operation behind an uninterruptible writer.
type operationGate struct {
	mu        sync.Mutex
	changed   chan struct{}
	active    int
	writers   int
	commits   int
	replacing bool
	exclusive bool
}

func (g *operationGate) initLocked() {
	if g.changed == nil {
		g.changed = make(chan struct{})
	}
}

func (g *operationGate) signalLocked() {
	g.initLocked()
	close(g.changed)
	g.changed = make(chan struct{})
}

func (g *operationGate) begin(ctx context.Context, authorityApply, nested bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.initLocked()
	// A synchronous Authority Apply belongs to an already admitted CommitFunc,
	// and a nested call carrying an operation session belongs to an already
	// admitted outer operation. Both must run to completion so that the outer
	// operation can release the gate; they remain counted in active.
	if !g.exclusive && (!g.replacing || nested || authorityApply && g.commits > 0) {
		g.active++
		return nil
	}
	return ErrActiveSnapshotBusy
}

func (g *operationGate) end() {
	g.mu.Lock()
	g.active--
	if g.active < 0 {
		g.mu.Unlock()
		panic("placement operation gate released without an operation")
	}
	if g.active == 0 {
		g.signalLocked()
	}
	g.mu.Unlock()
}

func (g *operationGate) beginExclusive(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	g.mu.Lock()
	g.initLocked()
	g.writers++
	g.replacing = true
	g.signalLocked()
	for g.exclusive || g.active != 0 {
		changed := g.changed
		g.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			g.mu.Lock()
			g.writers--
			if g.writers == 0 && !g.exclusive {
				g.replacing = false
				g.signalLocked()
			}
			g.mu.Unlock()
			return ctx.Err()
		}
		g.mu.Lock()
	}
	g.writers--
	g.exclusive = true
	g.signalLocked()
	g.mu.Unlock()
	return nil
}

func (g *operationGate) endExclusive() {
	g.mu.Lock()
	if !g.exclusive {
		g.mu.Unlock()
		panic("placement operation gate released without exclusivity")
	}
	g.exclusive = false
	if g.writers == 0 {
		g.replacing = false
	}
	g.signalLocked()
	g.mu.Unlock()
}

func (g *operationGate) beginCommit() {
	g.mu.Lock()
	g.commits++
	g.mu.Unlock()
}

func (g *operationGate) endCommit() {
	g.mu.Lock()
	g.commits--
	if g.commits < 0 {
		g.mu.Unlock()
		panic("placement operation gate released without a commit")
	}
	g.mu.Unlock()
}

func (g *operationGate) commitInProgress() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.commits > 0
}

func (g *operationGate) replacementInProgress() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.replacing || g.exclusive
}

func Open(cfg Config) (*Store, error) {
	if cfg.Path == "" || cfg.Nodes == nil || cfg.Client == nil {
		return nil, errors.New("cluster store requires index path, nodes and client")
	}
	absolute, err := filepath.Abs(cfg.Path)
	if err != nil {
		return nil, err
	}
	cfg.Path = absolute
	if cfg.MaxObjectBytes == 0 {
		cfg.MaxObjectBytes = clusterdata.DefaultMaxObjectBytes
	}
	if cfg.MaxObjectBytes < 1 || cfg.MaxObjectBytes > 1<<30 {
		return nil, errors.New("invalid cluster store object limit")
	}
	if cfg.MaxConcurrent == 0 {
		cfg.MaxConcurrent = clusterdata.DefaultConcurrency
	}
	if cfg.MaxConcurrent < 1 || cfg.MaxConcurrent > 4096 {
		return nil, errors.New("invalid cluster store concurrency")
	}
	if cfg.MaxListEntries == 0 {
		cfg.MaxListEntries = 100000
	}
	if cfg.MaxListEntries < 1 {
		return nil, errors.New("invalid cluster store list limit")
	}
	if cfg.PrepareTTL == 0 {
		cfg.PrepareTTL = 10 * time.Minute
	}
	if cfg.PrepareTTL < 0 || cfg.PrepareTTL > 24*time.Hour {
		return nil, errors.New("invalid prepared-object protection TTL")
	}
	if cfg.DataVolumeBytes == 0 {
		cfg.DataVolumeBytes = max(32<<20, cfg.MaxObjectBytes)
	}
	if cfg.DataVolumeObjects == 0 {
		cfg.DataVolumeObjects = 64
	}
	if cfg.DataVolumeSlots == 0 {
		cfg.DataVolumeSlots = 64
	}
	if cfg.DataVolumeBytes < cfg.MaxObjectBytes || cfg.DataVolumeBytes > 1<<40 || cfg.DataVolumeObjects < 1 || cfg.DataVolumeObjects > 10000 || cfg.DataVolumeSlots < 1 || cfg.DataVolumeSlots > 4096 {
		return nil, errors.New("invalid data volume capacity, object or slot limits")
	}
	if err := os.MkdirAll(filepath.Dir(cfg.Path), 0700); err != nil {
		return nil, err
	}
	// Every acknowledged Placement mutation ends in apply's explicit
	// syncIndex. Keep that single durability point instead of paying bbolt's
	// implicit data and meta fdatasyncs as well.
	db, err := openPlacementIndex(cfg.Path)
	if err != nil {
		return nil, err
	}
	// Bind this open handle to the inode behind cfg.Path. An active replacement
	// verifies this binding before closing the handle so that a path already
	// naming another database cannot be silently swapped out from under it.
	dbFile, err := os.Lstat(cfg.Path)
	if err != nil || dbFile.Mode()&os.ModeSymlink != 0 || !dbFile.Mode().IsRegular() {
		_ = db.Close()
		if err == nil {
			err = errors.New("cluster store path is not a regular database file")
		}
		return nil, err
	}
	// Opening an already initialized index must not commit a no-op bbolt
	// transaction: an installed canonical snapshot is compared byte-for-byte
	// before Raft tail replay. Only legacy or empty databases need a write.
	var identity string
	needsInitialization := false
	err = db.View(func(tx *bolt.Tx) error {
		format := tx.Bucket(formatBucket)
		if format == nil {
			if k, _ := tx.Cursor().First(); k != nil {
				return errors.New("unrecognized cluster store index")
			}
			needsInitialization = true
			return nil
		}
		if !bytes.Equal(format.Get([]byte("version")), []byte("compactfs-clusterstore-v2")) {
			return errors.New("unsupported cluster store index version")
		}
		storedIdentity := format.Get([]byte("storage-identity"))
		if tx.Bucket(objectsBucket) == nil || tx.Bucket(volumesBucket) == nil || len(storedIdentity) == 0 {
			needsInitialization = true
			return nil
		}
		identity = string(storedIdentity)
		return nil
	})
	if err == nil && needsInitialization {
		identity = "clusterstore/v1:" + filepath.Clean(cfg.Path)
		err = db.Update(func(tx *bolt.Tx) error {
			format := tx.Bucket(formatBucket)
			if format == nil {
				var err error
				format, err = tx.CreateBucket(formatBucket)
				if err != nil {
					return err
				}
				if err = format.Put([]byte("version"), []byte("compactfs-clusterstore-v2")); err != nil {
					return err
				}
			}
			if _, err := tx.CreateBucketIfNotExists(objectsBucket); err != nil {
				return err
			}
			if _, err := tx.CreateBucketIfNotExists(volumesBucket); err != nil {
				return err
			}
			if stored := format.Get([]byte("storage-identity")); len(stored) > 0 {
				identity = string(stored)
				return nil
			}
			return format.Put([]byte("storage-identity"), []byte(identity))
		})
	}
	if err == nil {
		err = db.Sync()
	}
	if err == nil {
		err = utils.SyncDir(filepath.Dir(cfg.Path))
	}
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	s := &Store{storeState: &storeState{cfg: cfg, db: db, dbFile: dbFile, syncIndex: db.Sync, slots: make(chan struct{}, cfg.MaxConcurrent), maintenance: make(chan struct{}, 1), applyMu: make(chan struct{}, 1), prepared: make(map[string]preparedProtection), allocation: make(chan struct{}, 1), reservations: make(map[string]volumeReservation), pendingVolumes: make(map[string]volumePending), volumes: make(map[string]DataVolume), activeVolumes: make(map[volumeSlot]string), volumeLimit: max(cfg.MaxListEntries, cfg.DataVolumeSlots)}}
	s.identity = identity
	for i := range s.locks {
		s.locks[i] = make(chan struct{}, 1)
	}
	if err := s.loadVolumes(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error {
	if s.borrowed {
		return nil
	}
	// Close has no context parameter. If it is called from inside a GC or
	// maintenance callback, waiting for the writer gate would deadlock behind
	// the operation that made the call. Any live operation session therefore
	// rejects Close immediately; callers must join maintenance before closing.
	if s.sessions.Load() != 0 {
		return ErrActiveSnapshotBusy
	}
	// Close must still release resources after replacement has poisoned the
	// Store. It bypasses operationError but remains exclusive with every
	// operation and with another InstallActiveSnapshot.
	if err := s.operationMu.beginExclusive(context.Background()); err != nil {
		return err
	}
	defer s.operationMu.endExclusive()
	if s.closed {
		return s.closeErr
	}
	s.closed = true
	if s.db != nil {
		s.closeErr = s.db.Close()
	}
	if s.closeErr != nil {
		s.failure = errors.Join(s.failure, s.closeErr)
	}
	return s.closeErr
}
func (s *Store) StorageIdentity() string {
	s.identityMu.RLock()
	defer s.identityMu.RUnlock()
	if s.namespaceID != "" {
		return s.identity + ":namespace:" + base64.RawURLEncoding.EncodeToString([]byte(s.namespaceID))
	}
	return s.identity
}

// pinStorageIdentity prevents replicated mutations from replacing the local
// identity of a store that was installed from a differently identified source
// snapshot. The pin is process-local: the next Store.Open already reads the
// locally rebased durable identity from format/storage-identity.
func (s *Store) pinStorageIdentity(local string) bool {
	s.identityMu.Lock()
	defer s.identityMu.Unlock()
	if s.identity != local {
		return false
	}
	s.identityPinned = true
	return true
}

func (s *Store) acquire(ctx context.Context) error {
	if err := s.routingError(); err != nil {
		return err
	}
	select {
	case s.slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (s *Store) keyLock(ctx context.Context, key string) (func(), error) {
	slot := s.locks[xxh3.HashString(key)%uint64(len(s.locks))]
	select {
	case slot <- struct{}{}:
		return func() { <-slot }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func cleanKey(key string) (string, error) {
	if key == "" || len(key) > bolt.MaxKeySize || strings.HasPrefix(key, "/") || strings.ContainsAny(key, "\\\x00") || filepath.VolumeName(key) != "" {
		return "", errors.New("backend key must be a relative non-empty slash path")
	}
	key = path.Clean(key)
	if key == "." || key == ".." || strings.HasPrefix(key, "../") {
		return "", errors.New("invalid backend key")
	}
	return key, nil
}

// Placement chooses distinct NodeIDs by rendezvous score. Registry duplicates
// are rejected rather than counting one service twice toward durability.
func Placement(key string, members []Member) ([]Member, error) {
	return placementSize(key, members, 0)
}
func placementSize(key string, members []Member, size int64) ([]Member, error) {
	choices, err := rankedMembers(key, members, size)
	if err != nil {
		return nil, err
	}
	if len(choices) < Replicas {
		return nil, ErrInsufficientNodes
	}
	return choices[:Replicas], nil
}

func rankedMembers(key string, members []Member, size int64) ([]Member, error) {
	type ranked struct {
		member Member
		score  float64
		hash   string
	}
	choices := make([]ranked, 0, len(members))
	seen := make(map[string]bool, len(members))
	for _, m := range members {
		if !m.Healthy {
			continue
		}
		if m.NodeID == "" || m.StorageIncarnation == "" || len(m.Endpoints) == 0 || len(m.Endpoints) > 2 || seen[m.NodeID] || m.Capacity < 0 || m.FreeBytes < 0 || math.IsNaN(m.Weight) || math.IsInf(m.Weight, 0) || m.Weight < 0 || m.Capacity > 0 && m.FreeBytes > m.Capacity {
			return nil, errors.New("invalid or duplicate healthy data member")
		}
		seen[m.NodeID] = true
		if m.Draining || m.Capacity > 0 && (m.FreeBytes == 0 || m.FreeBytes < size) {
			continue
		}
		m.Endpoints = append([]string(nil), m.Endpoints...)
		weight := m.Weight
		if weight == 0 {
			weight = 1
			if m.Capacity > 0 {
				weight = float64(m.Capacity) / float64(1<<30)
			}
		}
		hash := chunk.Hash([]byte(key + "\x00" + m.NodeID))
		b, _ := hex.DecodeString(hash[:16])
		var value uint64
		for _, v := range b {
			value = value<<8 | uint64(v)
		}
		// Using the high 53 bits preserves the old descending hash ordering at
		// equal weights, with the complete hash as the tie breaker.
		u := (float64(value>>11) + 0.5) / float64(uint64(1)<<53)
		choices = append(choices, ranked{m, -math.Log(u) / weight, hash})
	}
	sort.Slice(choices, func(i, j int) bool {
		if choices[i].score == choices[j].score {
			if choices[i].hash != choices[j].hash {
				return choices[i].hash > choices[j].hash
			}
			return choices[i].member.NodeID < choices[j].member.NodeID
		}
		return choices[i].score < choices[j].score
	})
	out := make([]Member, len(choices))
	for i := range out {
		out[i] = choices[i].member
	}
	// Prefer independent network regions before adding another replica to an
	// already selected region. The weighted ranking within each pass is stable;
	// an empty label is one unknown region, rather than a distinct fault domain.
	spread := make([]Member, 0, len(out))
	usedRegions := map[string]bool{}
	for _, m := range out {
		if !usedRegions[m.Region] {
			spread = append(spread, m)
			usedRegions[m.Region] = true
		}
	}
	seenNodes := map[string]bool{}
	for _, m := range spread {
		seenNodes[m.NodeID] = true
	}
	for _, m := range out {
		if !seenNodes[m.NodeID] {
			spread = append(spread, m)
		}
	}
	return spread, nil
}

func (s *Store) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	return s.put(ctx, key, r, size, false)
}
func (s *Store) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	return s.put(ctx, key, r, size, true)
}

func (s *Store) put(ctx context.Context, key string, r io.Reader, size int64, immutable bool) error {
	if err := s.beginOperation(ctx); err != nil {
		return err
	}
	defer s.endOperation()
	physical, err := s.scopedKey(key)
	if err != nil {
		return err
	}
	if size < 0 || size > s.cfg.MaxObjectBytes {
		return errors.New("cluster object size must be known and bounded")
	}
	if err := s.acquire(ctx); err != nil {
		return err
	}
	defer func() { <-s.slots }()
	unlock, err := s.keyLock(ctx, physical)
	if err != nil {
		return err
	}
	defer unlock()
	if immutable {
		if _, err := s.recordStorage(ctx, physical); err == nil {
			return backend.ErrExists
		} else if !errors.Is(err, backend.ErrNotFound) {
			return err
		}
	}
	payload := make([]byte, int(size))
	if _, err := io.ReadFull(contextReader{ctx, r}, payload); err != nil {
		return err
	}
	var extra [1]byte
	if n, e := io.ReadFull(contextReader{ctx, r}, extra[:]); n != 0 || !errors.Is(e, io.EOF) {
		return errors.New("cluster object size mismatch")
	}
	d, err := clusterdata.NewScopedDescriptor(s.namespaceID, chunk.Hash(payload), size, "raw", payload)
	if err != nil {
		return err
	}
	p, err := s.prepareObject(ctx, key, d, !immutable, false)
	if err != nil {
		return err
	}
	if p.Existing {
		if immutable {
			return backend.ErrExists
		}
		return nil
	}
	return s.uploadPrepared(ctx, p, payload)
}

// uploadPrepared borrows payload until every RF3 worker has exited. The caller
// holds the content-key lock and owns both the bytes and the reservation.
func (s *Store) uploadPrepared(ctx context.Context, p Prepared, payload []byte) error {
	defer func() { _ = s.abort(context.Background(), p) }()
	uploadCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	var firstFailure error
	var failOnce sync.Once
	failures := make(chan error, Replicas)
	receipts := make([]clusterdata.Receipt, Replicas)
	members := s.cfg.Nodes()
	targets := make([]Member, len(p.Record.Replicas))
	for i, replica := range p.Record.Replicas {
		member, ok := findMember(members, replica)
		if !ok {
			return ErrUnavailable
		}
		targets[i] = member
	}
	for i, member := range targets {
		wg.Add(1)
		go func(i int, m Member) {
			defer wg.Done()
			tr := clusterdata.Transfer{Descriptor: p.Record.Descriptor, NodeID: m.NodeID, StorageIncarnation: m.StorageIncarnation, UploadID: p.UploadID, AttemptID: p.AttemptID}
			receipt, err := s.putReplica(uploadCtx, m, tr, payload)
			if err != nil {
				failure := fmt.Errorf("replica %s: %w", m.NodeID, err)
				failOnce.Do(func() { firstFailure = failure; cancel() })
				failures <- failure
				return
			}
			receipts[i] = receipt
		}(i, member)
	}
	wg.Wait()
	close(failures)
	if err := ctx.Err(); err != nil {
		return err
	}
	var all []error
	for err := range failures {
		if err != firstFailure && errors.Is(err, context.Canceled) {
			continue
		}
		all = append(all, err)
	}
	if len(all) > 0 {
		return errors.Join(all...)
	}
	_, err := s.publishPrepared(ctx, p, receipts, true)
	return err
}

const (
	// Thirty attempts spend roughly 6.5s under the capped backoff. The
	// previous ten attempts exhausted in about 1.9s, which was shorter than
	// the transient saturation produced when 32 writer lanes share the
	// fixture's bounded Data slots: every refusal was the exact pre-admission
	// ErrBusy and the same immutable transfer succeeded after capacity
	// drained. Keep the budget bounded; this is backpressure, not an
	// unbounded retry loop.
	replicaBusyAttempts = 30
	replicaBusyBase     = 10 * time.Millisecond
	replicaBusyMax      = 250 * time.Millisecond
)

// putReplica re-sends the same immutable transfer only when the data server
// refused it before admission for capacity. Bounded exponential backoff with
// jitter keeps a room full of writers from retrying in lockstep. The upload and
// attempt IDs are unchanged, so a retry cannot create a second object identity.
func (s *Store) putReplica(ctx context.Context, member Member, tr clusterdata.Transfer, payload []byte) (clusterdata.Receipt, error) {
	node := clusterdata.Node{NodeID: member.NodeID, Endpoints: member.Endpoints}
	for attempt := 0; ; attempt++ {
		receipt, err := s.cfg.Client.Put(ctx, node, tr, bytes.NewReader(payload))
		if err == nil || !clusterdata.IsCapacityBusy(err) || attempt+1 >= replicaBusyAttempts {
			return receipt, err
		}
		delay := replicaBusyBase
		for i := 0; i < attempt && delay < replicaBusyMax; i++ {
			delay *= 2
		}
		if delay > replicaBusyMax {
			delay = replicaBusyMax
		}
		half := delay / 2
		delay = half + time.Duration(mathrand.Int64N(int64(half)+1))
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return receipt, ctx.Err()
		case <-timer.C:
		}
	}
}

func (s *Store) record(ctx context.Context, key string) (Record, error) {
	physical, err := s.scopedKey(key)
	if err != nil {
		return Record{}, err
	}
	return s.recordStorage(ctx, physical)
}

func (s *Store) recordStorage(ctx context.Context, key string) (Record, error) {
	var r Record
	if err := s.routingError(); err != nil {
		return r, err
	}
	if err := ctx.Err(); err != nil {
		return r, err
	}
	err := s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(objectsBucket).Get([]byte(key))
		if b == nil {
			return backend.ErrNotFound
		}
		if len(b) > 16<<10 {
			return clusterdata.ErrIntegrity
		}
		if err := json.Unmarshal(b, &r); err != nil {
			return err
		}
		return hydrateRecord(tx, &r)
	})
	if err != nil {
		return r, err
	}
	if err := s.validateRecord(r); err != nil {
		return r, err
	}
	if r.Descriptor.NamespaceID != s.namespaceID {
		return Record{}, clusterdata.ErrIntegrity
	}
	return r, nil
}

func (s *Store) validateRecord(r Record) error {
	if r.Version != 1 || chunk.ValidateHash(r.DataVolumeID) != nil || len(r.Replicas) != 0 && len(r.Replicas) != Replicas || r.Descriptor.Validate(s.cfg.MaxObjectBytes) != nil {
		return clusterdata.ErrIntegrity
	}
	for i, replica := range r.Replicas {
		if replica.NodeID == "" || replica.StorageIncarnation == "" {
			return clusterdata.ErrIntegrity
		}
		for _, previous := range r.Replicas[:i] {
			if previous.NodeID == replica.NodeID {
				return clusterdata.ErrIntegrity
			}
		}
	}
	return nil
}

// Get retries recorded replicas, never a replacement disk incarnation which
// happens to reuse the same NodeID. Bytes are verified before reader delivery.
func (s *Store) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := s.beginOperation(ctx); err != nil {
		return nil, err
	}
	defer s.endOperation()
	key, err := s.scopedKey(key)
	if err != nil {
		return nil, err
	}
	if err = s.acquire(ctx); err != nil {
		return nil, err
	}
	defer func() { <-s.slots }()
	r, err := s.recordStorage(ctx, key)
	if err != nil {
		return nil, err
	}
	members := s.cfg.Nodes()
	r = s.preferRegion(r, members)
	var failures []error
	for _, replica := range r.Replicas {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		var matched *Member
		for i := range members {
			m := &members[i]
			if m.NodeID == replica.NodeID && m.StorageIncarnation == replica.StorageIncarnation && m.Healthy {
				if matched != nil {
					return nil, errors.New("duplicate data node registry entry")
				}
				matched = m
			}
		}
		if matched == nil {
			failures = append(failures, fmt.Errorf("replica %s incarnation unavailable", replica.NodeID))
			continue
		}
		tr := clusterdata.Transfer{Descriptor: r.Descriptor, NodeID: replica.NodeID, StorageIncarnation: replica.StorageIncarnation}
		payload, getErr := s.cfg.Client.Get(ctx, clusterdata.Node{NodeID: matched.NodeID, Endpoints: matched.Endpoints}, tr)
		if getErr == nil {
			return io.NopCloser(bytes.NewReader(payload)), nil
		}
		failures = append(failures, fmt.Errorf("replica %s: %w", replica.NodeID, getErr))
	}
	return nil, errors.Join(append([]error{ErrUnavailable}, failures...)...)
}

func (s *Store) Stat(ctx context.Context, key string) (backend.Object, error) {
	if err := s.beginOperation(ctx); err != nil {
		return backend.Object{}, err
	}
	defer s.endOperation()
	logical, err := cleanKey(key)
	if err != nil {
		return backend.Object{}, err
	}
	r, err := s.record(ctx, logical)
	if err != nil {
		return backend.Object{}, err
	}
	return object(logical, r), nil
}
func object(key string, r Record) backend.Object {
	return backend.Object{Key: key, Size: r.Descriptor.EncodedSize, ModTime: r.ModTime, ETag: r.Descriptor.EncodedHash}
}

// Delete deliberately leaves immutable Data objects for future offline GC.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.beginOperation(ctx); err != nil {
		return err
	}
	defer s.endOperation()
	key, err := s.scopedKey(key)
	if err != nil {
		return err
	}
	unlock, err := s.keyLock(ctx, key)
	if err != nil {
		return err
	}
	defer unlock()
	if _, err := s.recordStorage(ctx, key); err != nil {
		return err
	}
	return s.mutation(ctx, indexMutation{Key: key, Delete: true})
}

func (s *Store) List(ctx context.Context, prefix string) ([]backend.Object, error) {
	if err := s.beginOperation(ctx); err != nil {
		return nil, err
	}
	defer s.endOperation()
	if err := s.routingError(); err != nil {
		return nil, err
	}
	if prefix != "" {
		if _, err := cleanKey(strings.TrimSuffix(prefix, "/")); err != nil {
			return nil, err
		}
	}
	out := make([]backend.Object, 0)
	physicalPrefix := prefix
	if s.namespaceID != "" {
		physicalPrefix = namespaceKeyPrefix + base64.RawURLEncoding.EncodeToString([]byte(s.namespaceID)) + "/" + prefix
	}
	err := s.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket(objectsBucket).Cursor()
		for k, v := c.Seek([]byte(physicalPrefix)); k != nil && bytes.HasPrefix(k, []byte(physicalPrefix)); k, v = c.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			namespace, logical, err := splitScopedKey(string(k))
			if err != nil {
				return clusterdata.ErrIntegrity
			}
			if namespace != s.namespaceID {
				continue
			}
			if len(out) >= s.cfg.MaxListEntries {
				return ErrListLimit
			}
			var r Record
			if len(v) > 16<<10 || json.Unmarshal(v, &r) != nil || hydrateRecord(tx, &r) != nil || s.validateRecord(r) != nil || r.Descriptor.NamespaceID != s.namespaceID {
				return clusterdata.ErrIntegrity
			}
			out = append(out, object(logical, r))
		}
		return ctx.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
func newID() (string, error) {
	var b [16]byte
	_, err := rand.Read(b[:])
	return hex.EncodeToString(b[:]), err
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

var _ backend.Backend = (*Store)(nil)
var _ backend.ImmutablePutter = (*Store)(nil)
