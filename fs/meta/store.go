package meta

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
)

const CurrentVersion = 8

const (
	entriesBucket  = "entries"
	chunksBucket   = "chunks"
	dentriesBucket = "dentries"
	stateBucket    = "state"
	stateVersion   = "version"
	stateNextIno   = "next_inode"
	stateVolumeID  = "volume_id"
)

type Kind uint8

const (
	KindDirectory   Kind = 1
	KindFile        Kind = 2
	KindSocket      Kind = 3
	KindFIFO        Kind = 4
	KindSymlink     Kind = 5
	KindCharDevice  Kind = 6
	KindBlockDevice Kind = 7
)

type Entry struct {
	Inode  uint64
	Parent uint64
	Name   string
	// SymlinkTarget is an opaque byte string, persisted inline only for symlinks.
	// RPCs transport it separately as bytes to preserve non-UTF8 targets.
	SymlinkTarget string `json:"-"`
	Kind          Kind
	// Rdev is a Linux 32-bit encoded device number.
	Rdev uint32
	// Nlink is derived from dentries, never encoded in the inode record.
	Nlink      uint32
	Mode       uint32
	UID        uint32
	GID        uint32
	Size       int64
	ModTime    time.Time
	AccessTime time.Time
	ChangeTime time.Time
	Chunks     []chunk.Ref
	// Xattrs is owned only by complete inode images; bounded attribute reads omit it.
	// Names and values are opaque bytes, so generic JSON must not encode map keys.
	Xattrs map[string][]byte `json:"-"`
}

type Snapshot struct {
	Version   int
	NextInode uint64
	Entries   map[uint64]Entry
	// Dentries includes every name, including hard-link aliases. Nil permits
	// callers constructing a single-name image to use Entry.Parent/Name.
	Dentries []Dentry
	// Orphans retain unlinked open inodes and their last absolute history path.
	Orphans map[uint64]string
}

type Dentry struct {
	Parent uint64
	Name   string
	Inode  uint64
}

func NewSnapshot() Snapshot {
	now := time.Now().UTC()
	return Snapshot{
		Version:   CurrentVersion,
		NextInode: 2,
		Entries: map[uint64]Entry{
			1: {Inode: 1, Kind: KindDirectory, Mode: 0o755, UID: uint32(os.Geteuid()), GID: uint32(os.Getegid()), ModTime: now, AccessTime: now, ChangeTime: now},
		},
	}
}

func (s Snapshot) Validate() error {
	if s.Version != CurrentVersion {
		return fmt.Errorf("unsupported metadata version %d", s.Version)
	}
	if s.NextInode < 2 {
		return errors.New("next inode must be at least 2")
	}
	root, ok := s.Entries[1]
	if !ok || root.Kind != KindDirectory || root.Parent != 0 {
		return errors.New("metadata root entry is invalid")
	}
	for inode, entry := range s.Entries {
		if entry.Inode != inode || entry.Name == "." || entry.Name == ".." {
			return fmt.Errorf("metadata entry %d is invalid", inode)
		}
		if inode != 1 && s.Orphans[inode] == "" {
			parent, ok := s.Entries[entry.Parent]
			if !ok || parent.Kind != KindDirectory || s.Orphans[entry.Parent] != "" {
				return fmt.Errorf("entry %d has invalid parent %d", inode, entry.Parent)
			}
		}
		if err := validateEntryData(entry); err != nil {
			return fmt.Errorf("entry %d: %w", inode, err)
		}
		if err := validateXattrs(entry.Xattrs); err != nil {
			return fmt.Errorf("entry %d xattrs: %w", inode, err)
		}
	}
	return validateSnapshotDentries(s)
}

// Store is the high-level metadata persistence contract used by the daemon.
type Store interface {
	Load(ctx context.Context) (Snapshot, error)
	Save(ctx context.Context, snapshot Snapshot) error
}

var (
	ErrExists       = errors.New("metadata entry already exists")
	ErrNotDirectory = errors.New("metadata parent is not a directory")
	ErrIsDirectory  = errors.New("metadata entry is a directory")
	ErrNotEmpty     = errors.New("metadata directory is not empty")
	ErrInvalidName  = errors.New("metadata entry name is invalid")
	ErrRootMutation = errors.New("metadata root cannot be mutated")
	ErrInvalidMove  = errors.New("metadata directory cannot be moved into itself")
	ErrInvalidEntry = errors.New("metadata entry attributes are invalid")
	// ErrNamespaceRecoveryRequired is the sticky fail-stop returned to any
	// namespace mutation after an indeterminate prepared create. The in-memory
	// image may omit a native command which can still apply, so continuing to
	// allocate or reuse names is unsafe until process restart reconstructs RAM.
	ErrNamespaceRecoveryRequired = errors.New("metadata namespace requires restart after an indeterminate create")
)

// validateEntryData is shared by live mutations, snapshots and history. Only
// regular files own data; sockets and FIFOs persist names and attributes alone.
func validateEntryData(entry Entry) error {
	if entry.Mode&^uint32(0o7777) != 0 || entry.Size < 0 {
		return ErrInvalidEntry
	}
	if entry.Kind != KindSymlink && entry.SymlinkTarget != "" {
		return fmt.Errorf("non-symlink has a target: %w", ErrInvalidEntry)
	}
	if entry.Kind != KindCharDevice && entry.Kind != KindBlockDevice && entry.Rdev != 0 {
		return fmt.Errorf("non-device has a device number: %w", ErrInvalidEntry)
	}
	switch entry.Kind {
	case KindSymlink:
		if err := validateSymlinkTarget(entry.SymlinkTarget); err != nil || entry.Size != int64(len(entry.SymlinkTarget)) || len(entry.Chunks) != 0 || entry.Mode != 0777 {
			return fmt.Errorf("invalid symlink attributes: %w", ErrInvalidEntry)
		}
	case KindFile:
		return nil
	case KindDirectory:
		if len(entry.Chunks) != 0 {
			return fmt.Errorf("directory has chunks: %w", ErrInvalidEntry)
		}
	case KindSocket, KindFIFO, KindCharDevice, KindBlockDevice:
		if entry.Size != 0 || len(entry.Chunks) != 0 {
			return fmt.Errorf("special inode cannot contain file data: %w", ErrInvalidEntry)
		}
	default:
		return fmt.Errorf("unknown kind %d: %w", entry.Kind, ErrInvalidEntry)
	}
	return nil
}

// EngineStore persists namespace entries as independent binary records inside
// an Engine. It does not serialize the complete namespace as JSON or rewrite a
// monolithic manifest for every write.
type EngineStore struct {
	Engine Engine
}

func NewStore(ctx context.Context, engine Engine) (*EngineStore, error) {
	if engine == nil {
		return nil, errors.New("metadata engine is nil")
	}
	store := &EngineStore{Engine: engine}
	snapshot, err := store.Load(ctx)
	if err != nil {
		return nil, err
	}
	if len(snapshot.Entries) == 0 {
		if err := store.Save(ctx, NewSnapshot()); err != nil {
			return nil, err
		}
	}
	return store, nil
}

func (s *EngineStore) Load(ctx context.Context) (Snapshot, error) {
	if s == nil || s.Engine == nil {
		return Snapshot{}, errors.New("metadata engine is nil")
	}
	snapshot := Snapshot{Entries: make(map[uint64]Entry)}
	err := s.Engine.View(ctx, func(view ReadTx) error {
		versionBytes, err := view.Get([]byte(stateBucket), []byte(stateVersion))
		if errors.Is(err, ErrNotFound) {
			// The caller initializes a brand-new engine through NewStore.
			snapshot = Snapshot{Entries: make(map[uint64]Entry)}
			return nil
		}
		if err != nil {
			return err
		}
		nextBytes, err := view.Get([]byte(stateBucket), []byte(stateNextIno))
		if err != nil {
			return err
		}
		if len(versionBytes) != 8 || len(nextBytes) != 8 {
			return errors.New("invalid metadata state record")
		}
		snapshot.Version = int(binary.BigEndian.Uint64(versionBytes))
		if snapshot.Version != CurrentVersion {
			return fmt.Errorf("unsupported metadata version %d (supported %d); create a new development volume", snapshot.Version, CurrentVersion)
		}
		snapshot.NextInode = binary.BigEndian.Uint64(nextBytes)
		if err := view.ForEach([]byte(entriesBucket), nil, func(key, value []byte) error {
			if len(key) != 8 {
				return errors.New("invalid metadata inode key")
			}
			entry, err := decodeEntry(value)
			if err != nil {
				return err
			}
			if len(entry.Xattrs) != 0 {
				return errors.New("inline xattrs in metadata inode record")
			}
			inode := binary.BigEndian.Uint64(key)
			if entry.Inode != inode {
				return errors.New("metadata inode key does not match entry")
			}
			snapshot.Entries[inode] = entry
			return nil
		}); err != nil {
			return err
		}
		snapshot.Dentries, err = readDentries(view)
		if err != nil {
			return err
		}
		snapshot.Orphans, err = readOrphans(view)
		if err != nil {
			return err
		}
		if err := readXattrs(view, snapshot.Entries); err != nil {
			return err
		}
		return view.ForEach([]byte(chunksBucket), nil, func(key, value []byte) error {
			inode, index, err := decodeChunkKey(key)
			if err != nil {
				return err
			}
			entry, ok := snapshot.Entries[inode]
			if !ok {
				return fmt.Errorf("chunk record references unknown inode %d", inode)
			}
			ref, err := decodeChunkRef(value)
			if err != nil {
				return fmt.Errorf("decode chunk %d/%d: %w", inode, index, err)
			}
			if index > uint64(^uint(0)>>1) {
				return errors.New("metadata chunk index is too large")
			}
			indexInt := int(index)
			if len(entry.Chunks) <= indexInt {
				entry.Chunks = append(entry.Chunks, make([]chunk.Ref, indexInt+1-len(entry.Chunks))...)
			}
			entry.Chunks[indexInt] = ref
			snapshot.Entries[inode] = entry
			return nil
		})
	})
	if err != nil {
		return Snapshot{}, err
	}
	if len(snapshot.Entries) == 0 {
		return snapshot, nil
	}
	if err := snapshot.Validate(); err != nil {
		return Snapshot{}, err
	}
	setSnapshotNlinks(&snapshot)
	return snapshot, nil
}

func (s *EngineStore) Save(ctx context.Context, snapshot Snapshot) error {
	if s == nil || s.Engine == nil {
		return errors.New("metadata engine is nil")
	}
	if err := snapshot.Validate(); err != nil {
		return err
	}
	return s.Engine.Update(ctx, func(tx Tx) error {
		var oldKeys [][]byte
		if err := tx.ForEach([]byte(entriesBucket), nil, func(key, _ []byte) error {
			oldKeys = append(oldKeys, append([]byte(nil), key...))
			return nil
		}); err != nil {
			return err
		}
		for _, key := range oldKeys {
			if err := tx.Delete([]byte(entriesBucket), key); err != nil {
				return err
			}
		}
		var oldDentries [][]byte
		if err := tx.ForEach([]byte(dentriesBucket), nil, func(key, _ []byte) error { oldDentries = append(oldDentries, append([]byte(nil), key...)); return nil }); err != nil {
			return err
		}
		for _, key := range oldDentries {
			if err := tx.Delete([]byte(dentriesBucket), key); err != nil {
				return err
			}
		}
		var oldOrphans [][]byte
		if err := tx.ForEach([]byte(orphansBucket), nil, func(key, _ []byte) error { oldOrphans = append(oldOrphans, append([]byte(nil), key...)); return nil }); err != nil {
			return err
		}
		for _, key := range oldOrphans {
			if err := tx.Delete([]byte(orphansBucket), key); err != nil {
				return err
			}
		}
		for inode, oldPath := range snapshot.Orphans {
			if err := tx.Put([]byte(orphansBucket), inodeKey(inode), []byte(oldPath)); err != nil {
				return err
			}
		}
		if err := clearXattrs(tx); err != nil {
			return err
		}
		var oldChunkKeys [][]byte
		if err := tx.ForEach([]byte(chunksBucket), nil, func(key, _ []byte) error {
			oldChunkKeys = append(oldChunkKeys, append([]byte(nil), key...))
			return nil
		}); err != nil {
			return err
		}
		for _, key := range oldChunkKeys {
			if err := tx.Delete([]byte(chunksBucket), key); err != nil {
				return err
			}
		}
		versionBytes := make([]byte, 8)
		nextBytes := make([]byte, 8)
		binary.BigEndian.PutUint64(versionBytes, uint64(snapshot.Version))
		binary.BigEndian.PutUint64(nextBytes, snapshot.NextInode)
		if err := tx.Put([]byte(stateBucket), []byte(stateVersion), versionBytes); err != nil {
			return err
		}
		if err := tx.Put([]byte(stateBucket), []byte(stateNextIno), nextBytes); err != nil {
			return err
		}
		for _, dentry := range snapshotDentries(snapshot) {
			if err := tx.Put([]byte(dentriesBucket), dentryKey(dentry.Parent, dentry.Name), inodeKey(dentry.Inode)); err != nil {
				return err
			}
		}
		for inode, entry := range snapshot.Entries {
			if err := putXattrs(tx, inode, entry.Xattrs); err != nil {
				return err
			}
			value, err := encodeEntryMetadata(entry)
			if err != nil {
				return err
			}
			key := make([]byte, 8)
			binary.BigEndian.PutUint64(key, inode)
			if err := tx.Put([]byte(entriesBucket), key, value); err != nil {
				return err
			}
			for index, ref := range entry.Chunks {
				value, err := encodeChunkRef(ref)
				if err != nil {
					return err
				}
				if err := tx.Put([]byte(chunksBucket), chunkKey(inode, uint64(index)), value); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// Apply writes complete caller-owned inode images, including xattrs. Live
// Namespace paths use incremental helpers and preserve current xattr records.
func (s *EngineStore) Apply(ctx context.Context, puts []Entry, deletes []uint64, nextInode uint64) error {
	owned := make([]Entry, len(puts))
	for i, entry := range puts {
		if err := validateXattrs(entry.Xattrs); err != nil {
			return err
		}
		owned[i] = cloneEntry(entry)
	}
	puts = owned
	return s.applyExtra(ctx, puts, deletes, nextInode, nil, func(tx Tx) error {
		for _, entry := range puts {
			if err := deleteXattrs(tx, entry.Inode); err != nil {
				return err
			}
			if err := putXattrs(tx, entry.Inode, entry.Xattrs); err != nil {
				return err
			}
		}
		return nil
	})
}

// apply appends only the changed records. previousChunks is an optional
// in-memory view of the old chunk references keyed by inode. Namespace has
// already loaded that view, so passing it avoids scanning and sorting the
// entire chunks bucket for every FUSE chunk write. A nil map keeps the legacy
// Apply behavior for callers that do not have the previous snapshot.
func (s *EngineStore) apply(ctx context.Context, puts []Entry, deletes []uint64, nextInode uint64, previousChunks map[uint64][]chunk.Ref) error {
	return s.applyExtra(ctx, puts, deletes, nextInode, previousChunks, nil)
}

func (s *EngineStore) applyExtra(ctx context.Context, puts []Entry, deletes []uint64, nextInode uint64, previousChunks map[uint64][]chunk.Ref, extra func(Tx) error) error {
	if s == nil || s.Engine == nil {
		return errors.New("metadata engine is nil")
	}
	// An asynchronous engine retains this callback after apply returns. Copy
	// every mutable input so later namespace updates cannot change values while
	// the grouped transaction is encoding them.
	clonedPuts := make([]Entry, len(puts))
	for index, entry := range puts {
		if err := validateEntryData(entry); err != nil {
			return err
		}
		entry.Chunks = append([]chunk.Ref(nil), entry.Chunks...)
		entry.Xattrs = nil
		clonedPuts[index] = entry
	}
	puts = clonedPuts
	deletes = append([]uint64(nil), deletes...)
	if previousChunks != nil {
		clonedPrevious := make(map[uint64][]chunk.Ref, len(previousChunks))
		for inode, refs := range previousChunks {
			clonedPrevious[inode] = append([]chunk.Ref(nil), refs...)
		}
		previousChunks = clonedPrevious
	}
	return updateNamespace(ctx, s.Engine, func(tx Tx) error {
		return s.applyEntries(tx, puts, deletes, nextInode, previousChunks, extra)
	})
}

// prepareExtra captures the same deterministic edits as applyExtra without
// updating the base engine. The strict replica engine supplies this capability
// only while its shared Authority gate is held, so ordered range preparation and
// native application observe one cut.
func (s *EngineStore) prepareExtra(ctx context.Context, puts []Entry, deletes []uint64, nextInode uint64, previousChunks map[uint64][]chunk.Ref, extra func(Tx) error) ([]byte, error) {
	if s == nil || s.Engine == nil {
		return nil, errors.New("metadata engine is nil")
	}
	preparer, ok := s.Engine.(ReplicationPreparer)
	if !ok {
		return nil, errors.New("metadata engine cannot prepare a replicated namespace modification")
	}
	clonedPuts := make([]Entry, len(puts))
	for index, entry := range puts {
		if err := validateEntryData(entry); err != nil {
			return nil, err
		}
		entry.Chunks = append([]chunk.Ref(nil), entry.Chunks...)
		entry.Xattrs = nil
		clonedPuts[index] = entry
	}
	puts = clonedPuts
	deletes = append([]uint64(nil), deletes...)
	if previousChunks != nil {
		clonedPrevious := make(map[uint64][]chunk.Ref, len(previousChunks))
		for inode, refs := range previousChunks {
			clonedPrevious[inode] = append([]chunk.Ref(nil), refs...)
		}
		previousChunks = clonedPrevious
	}
	return preparer.PrepareReplication(ctx, func(tx Tx) error {
		return s.applyEntries(tx, puts, deletes, nextInode, previousChunks, extra)
	})
}

// prepareCreate captures the same edits as applyCreate without updating the
// native engine. The caller holds the prepared create's mutation reservation
// and the shared Authority gate.
func (s *EngineStore) prepareCreate(ctx context.Context, entry, parent Entry, next uint64) ([]byte, error) {
	parentValue, err := encodeEntryMetadata(parent)
	if err != nil {
		return nil, err
	}
	return s.prepareExtra(ctx, []Entry{entry}, nil, next, map[uint64][]chunk.Ref{entry.Inode: {}}, func(tx Tx) error {
		return tx.Put([]byte(entriesBucket), inodeKey(parent.Inode), parentValue)
	})
}

// prepareCreates captures one deterministic namespace batch for multiple new
// files under the same parent. The caller holds the prepared create's single
// namespace mutation reservation and the shared Authority gate.
func (s *EngineStore) prepareCreates(ctx context.Context, entries []Entry, parent Entry, next uint64) ([]byte, error) {
	return s.prepareCreatesWithParents(ctx, entries, []Entry{parent}, next)
}

// prepareCreatesWithParents encodes one deterministic namespace batch whose
// entries may span several directories. Every distinct parent is written once;
// the entry range and the next-inode high-water mark remain one command.
func (s *EngineStore) prepareCreatesWithParents(ctx context.Context, entries []Entry, parents []Entry, next uint64) ([]byte, error) {
	type parentValue struct {
		inode uint64
		value []byte
	}
	parentValues := make([]parentValue, 0, len(parents))
	knownParents := make(map[uint64]struct{}, len(parents))
	for _, parent := range parents {
		value, err := encodeEntryMetadata(parent)
		if err != nil {
			return nil, err
		}
		if _, duplicate := knownParents[parent.Inode]; duplicate {
			return nil, ErrInvalidEntry
		}
		knownParents[parent.Inode] = struct{}{}
		parentValues = append(parentValues, parentValue{inode: parent.Inode, value: value})
	}
	previous := make(map[uint64][]chunk.Ref, len(entries))
	for _, entry := range entries {
		if _, ok := knownParents[entry.Parent]; !ok {
			return nil, ErrInvalidEntry
		}
		previous[entry.Inode] = nil
	}
	return s.prepareExtra(ctx, entries, nil, next, previous, func(tx Tx) error {
		for _, parent := range parentValues {
			if err := tx.Put([]byte(entriesBucket), inodeKey(parent.inode), parent.value); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *EngineStore) applyEntries(tx Tx, puts []Entry, deletes []uint64, nextInode uint64, previousChunks map[uint64][]chunk.Ref, extra func(Tx) error) error {
	for _, inode := range deletes {
		if err := deleteXattrs(tx, inode); err != nil {
			return err
		}
		key := inodeKey(inode)
		if err := deleteDentry(tx, key); err != nil {
			return err
		}
		if err := tx.Delete([]byte(entriesBucket), key); err != nil {
			return err
		}
		if previous, known := previousChunks[inode]; known {
			// Namespace already owns the complete manifest. An empty file
			// must not scan unrelated chunk records just to remove its inode.
			for index := range previous {
				if err := tx.Delete([]byte(chunksBucket), chunkKey(inode, uint64(index))); err != nil {
					return err
				}
			}
		} else {
			keys, err := chunkKeys(tx, inode)
			if err != nil {
				return err
			}
			for _, key := range keys {
				if err := tx.Delete([]byte(chunksBucket), key); err != nil {
					return err
				}
			}
		}
	}
	for _, entry := range puts {
		key := inodeKey(entry.Inode)
		if err := replaceDentry(tx, entry); err != nil {
			return err
		}
		var existing map[uint64]chunk.Ref
		legacyRefsPresent := false
		if previous, known := previousChunks[entry.Inode]; previousChunks != nil && known {
			existing = make(map[uint64]chunk.Ref, len(previous))
			for index, ref := range previous {
				existing[uint64(index)] = ref
			}
		} else {
			legacyRefs, err := legacyChunkRefs(tx, key)
			if err != nil {
				return err
			}
			legacyRefsPresent = len(legacyRefs) != 0
			existing, err = chunkRefs(tx, entry.Inode)
			if err != nil {
				return err
			}
			if len(existing) == 0 && len(legacyRefs) > 0 {
				existing = legacyRefs
			}
		}
		value, err := encodeEntryMetadata(entry)
		if err != nil {
			return err
		}
		if err := tx.Put([]byte(entriesBucket), key, value); err != nil {
			return err
		}
		for index, ref := range entry.Chunks {
			old, unchanged := existing[uint64(index)]
			if unchanged && !legacyRefsPresent && old == ref {
				delete(existing, uint64(index))
				continue
			}
			refValue, err := encodeChunkRef(ref)
			if err != nil {
				return err
			}
			if err := tx.Put([]byte(chunksBucket), chunkKey(entry.Inode, uint64(index)), refValue); err != nil {
				return err
			}
			delete(existing, uint64(index))
		}
		for index := range existing {
			if err := tx.Delete([]byte(chunksBucket), chunkKey(entry.Inode, index)); err != nil {
				return err
			}
		}
	}
	if nextInode > 0 {
		if err := putNextInode(tx, nextInode); err != nil {
			return err
		}
	}
	if extra != nil {
		return extra(tx)
	}
	return nil
}

func updateNamespace(ctx context.Context, engine Engine, fn func(Tx) error) error {
	if async, ok := engine.(AsyncUpdater); ok {
		return async.UpdateAsync(ctx, fn)
	}
	return engine.Update(ctx, fn)
}

// putNextInode only advances the allocator. Concurrent batched creates can
// reach the key in allocation order, and a later callback must never move the
// durable high-water mark backwards.
func putNextInode(tx Tx, next uint64) error {
	if fast, ok := tx.(interface{ advanceNextInode(uint64) error }); ok {
		return fast.advanceNextInode(next)
	}
	current, err := tx.Get([]byte(stateBucket), []byte(stateNextIno))
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	if err == nil && len(current) == 8 && binary.BigEndian.Uint64(current) >= next {
		return nil
	}
	value := make([]byte, 8)
	binary.BigEndian.PutUint64(value, next)
	return tx.Put([]byte(stateBucket), []byte(stateNextIno), value)
}

// Namespace is the in-memory inode index backed by a transactional Engine.
// Lookups and directory listings do not hit the backend; mutations persist only
// changed records through a grouped engine update before publishing the new
// in-memory mapping.
type Namespace struct {
	store *EngineStore
	// volumeID is generated once and recorded in the metadata keyspace. Remote
	// backup snapshots are namespaced by this identifier so independent volumes
	// can safely share one backend.
	volumeID string
	// mutationMu admits concurrent creates while excluding structural and
	// chunk-manifest mutations during the bbolt commit window. mu protects the
	// in-memory maps, which remain authoritative for path reads.
	mutationMu sync.RWMutex
	// recoveryRequired is set while the exclusive prepared-create reservation is
	// still held. Every mutation rechecks it immediately after taking
	// mutationMu, so waiters which entered before the sticky server barrier are
	// rejected instead of reusing a name whose native create may apply later.
	recoveryRequired atomic.Bool
	mu               sync.RWMutex
	snapshot         Snapshot
	children         map[uint64]map[string]uint64
	// pendingCreates reserves prospective names whose ordered Authority range
	// has not published yet. A prepared create releases the short directory
	// lock after reserving here, so unrelated names proceed concurrently while
	// a racing create of the same name still observes ErrExists. Inode numbers
	// are reserved by advancing snapshot.NextInode under mu at the same point.
	pendingCreates map[uint64]map[string]struct{}
	// directoryAttrs is a bounded per-inode attribute view shared by every
	// directory AVL node for that inode. Chunk and xattr payloads stay in the
	// snapshot map and are never retained by this hot-path view.
	directoryAttrs map[uint64]*Entry
	directoryIndex map[uint64]*directoryNode
	links          map[uint64]map[Dentry]struct{}
	dirLocks       [256]sync.Mutex
	writeSequence  atomic.Uint64
	timeEpoch      atomic.Uint64
	timeOrders     map[uint64]inodeTimeOrder
	changes        *changeJournal
}

func (n *Namespace) recoveryErrLocked() error {
	if n != nil && n.recoveryRequired.Load() {
		return ErrNamespaceRecoveryRequired
	}
	return nil
}

// EnterRecovery installs a sticky, process-local fail-stop for namespace
// mutations. It is used when an ordered create might have applied but the
// caller cannot prove the resulting name or return its handle. Reads continue
// against the last published image; only a process restart reconstructs the
// namespace from the durable native image and clears the barrier.
func (n *Namespace) EnterRecovery() {
	if n != nil {
		n.recoveryRequired.Store(true)
	}
}

// RecoveryRequired reports whether the process-local namespace fail-stop is
// active. It observes no durable state and must not be used as a quorum or
// lease proof.
func (n *Namespace) RecoveryRequired() bool {
	return n != nil && n.recoveryRequired.Load()
}

// reserveCreatesLocked records every prospective name and advances the inode
// allocator by count while the caller holds n.mu. The caller has already
// checked children and pendingCreates for conflicts and the parent exists.
func (n *Namespace) reserveCreatesLocked(parent uint64, names []string, count int) uint64 {
	if n.pendingCreates == nil {
		n.pendingCreates = make(map[uint64]map[string]struct{})
	}
	bucket := n.pendingCreates[parent]
	if bucket == nil {
		bucket = make(map[string]struct{}, len(names))
		n.pendingCreates[parent] = bucket
	}
	for _, name := range names {
		bucket[name] = struct{}{}
	}
	inode := n.snapshot.NextInode
	n.snapshot.NextInode += uint64(count)
	return inode
}

// releaseCreatesLocked drops the name reservations of one abandoned or
// published plan. Reserved inode numbers stay skipped; the monotonic durable
// high-water mark never regresses.
func (n *Namespace) releaseCreatesLocked(parent uint64, names []string) {
	bucket := n.pendingCreates[parent]
	if bucket == nil {
		return
	}
	for _, name := range names {
		delete(bucket, name)
	}
	if len(bucket) == 0 {
		delete(n.pendingCreates, parent)
	}
}

func (n *Namespace) releaseCreates(parent uint64, names []string) {
	if n == nil || len(names) == 0 {
		return
	}
	n.mu.Lock()
	n.releaseCreatesLocked(parent, names)
	n.mu.Unlock()
}

// publishEntryLocked installs one complete inode image and keeps the bounded
// attribute view used by directory pages in lockstep. Callers hold n.mu.
func (n *Namespace) publishEntryLocked(entry Entry) {
	n.snapshot.Entries[entry.Inode] = entry
	if n.directoryAttrs == nil {
		return
	}
	attr := n.directoryAttrs[entry.Inode]
	if attr == nil {
		copy := entry
		copy.Chunks, copy.Xattrs = nil, nil
		n.directoryAttrs[entry.Inode] = &copy
		return
	}
	*attr = entry
	attr.Chunks, attr.Xattrs = nil, nil
}

// removeEntryLocked removes an inode from both the full snapshot and the
// bounded directory-page attribute map. Callers hold n.mu.
func (n *Namespace) removeEntryLocked(inode uint64) {
	delete(n.snapshot.Entries, inode)
	if n.directoryAttrs != nil {
		delete(n.directoryAttrs, inode)
	}
}

func OpenNamespace(ctx context.Context, engine Engine) (*Namespace, error) {
	if engine == nil {
		return nil, errors.New("metadata engine is nil")
	}
	if _, scoped := engine.(scopedView); !scoped {
		names, err := ReadNamespaces(ctx, engine)
		if err != nil {
			return nil, err
		}
		if len(names) > 1 {
			return nil, errors.New("shared namespace metadata must be opened through an explicit namespace scope")
		}
	}
	store := &EngineStore{Engine: engine}
	snapshot, err := store.Load(ctx)
	if err != nil {
		return nil, err
	}
	if len(snapshot.Entries) == 0 {
		snapshot = NewSnapshot()
		if err := store.Save(ctx, snapshot); err != nil {
			return nil, err
		}
	}
	volumeID, err := ensureVolumeID(ctx, engine)
	if err != nil {
		return nil, err
	}
	setSnapshotNlinks(&snapshot)
	attrs := buildDirectoryAttrs(snapshot)
	return &Namespace{store: store, volumeID: volumeID, snapshot: snapshot, children: buildChildren(snapshot), directoryAttrs: attrs, directoryIndex: buildDirectoryIndex(snapshot, attrs), links: buildLinks(snapshot), timeOrders: make(map[uint64]inodeTimeOrder)}, nil
}

// VolumeID returns the stable identifier used to scope remote metadata backups.
func (n *Namespace) VolumeID() string { return n.volumeID }

func ensureVolumeID(ctx context.Context, engine Engine) (string, error) {
	var current string
	err := engine.View(ctx, func(tx ReadTx) error {
		value, err := tx.Get([]byte(stateBucket), []byte(stateVolumeID))
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		current = string(value)
		return nil
	})
	if err != nil {
		return "", err
	}
	if current != "" {
		if len(current) != 32 {
			return "", errors.New("metadata volume id is invalid")
		}
		if _, err := hex.DecodeString(current); err != nil {
			return "", errors.New("metadata volume id is invalid")
		}
		return current, nil
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate metadata volume id: %w", err)
	}
	current = hex.EncodeToString(raw[:])
	if err := engine.Update(ctx, func(tx Tx) error {
		if value, err := tx.Get([]byte(stateBucket), []byte(stateVolumeID)); err == nil {
			if !validVolumeID(string(value)) {
				return errors.New("metadata volume id is invalid")
			}
			current = string(value)
			return nil
		} else if !errors.Is(err, ErrNotFound) {
			return err
		}
		return tx.Put([]byte(stateBucket), []byte(stateVolumeID), []byte(current))
	}); err != nil {
		return "", err
	}
	return current, nil
}

func (n *Namespace) Load(ctx context.Context) error {
	if n == nil || n.store == nil {
		return errors.New("metadata namespace is nil")
	}
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	snapshot, err := n.store.Load(ctx)
	if err != nil {
		return err
	}
	children := buildChildren(snapshot)
	attrs := buildDirectoryAttrs(snapshot)
	directoryIndex := buildDirectoryIndex(snapshot, attrs)
	links := buildLinks(snapshot)
	n.mu.Lock()
	if err := ctx.Err(); err != nil {
		n.mu.Unlock()
		return err
	}
	n.snapshot = snapshot
	n.children = children
	n.directoryAttrs = attrs
	n.directoryIndex = directoryIndex
	n.links = links
	n.timeOrders = make(map[uint64]inodeTimeOrder)
	n.timeEpoch.Add(1)
	n.resetChangesLocked()
	n.mu.Unlock()
	return nil
}

func (n *Namespace) Get(inode uint64) (Entry, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	entry, ok := n.snapshot.Entries[inode]
	if !ok {
		return Entry{}, ErrNotFound
	}
	return cloneEntry(entry), nil
}

// GetDataEntry returns an owned manifest without unrelated xattr payloads.
// Writers must publish through methods which preserve current inode xattrs;
// use Get for complete history, restore or external-version images.
func (n *Namespace) GetDataEntry(inode uint64) (Entry, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	entry, ok := n.snapshot.Entries[inode]
	if !ok {
		return Entry{}, ErrNotFound
	}
	entry.Xattrs = nil
	entry.Chunks = append([]chunk.Ref(nil), entry.Chunks...)
	return entry, nil
}

func (n *Namespace) Lookup(parent uint64, name string) (Entry, error) {
	return n.lookup(parent, name, true)
}

// LookupAttr resolves one dentry without copying the file's chunk manifest.
// Use Lookup when the caller also needs the file's content references.
func (n *Namespace) LookupAttr(parent uint64, name string) (Entry, error) {
	return n.lookup(parent, name, false)
}

func (n *Namespace) lookup(parent uint64, name string, chunks bool) (Entry, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.lookupLocked(parent, name, chunks)
}

func (n *Namespace) lookupLocked(parent uint64, name string, chunks bool) (Entry, error) {
	var inode uint64
	if name == "." {
		inode = parent
	} else if name == ".." {
		entry, ok := n.snapshot.Entries[parent]
		if !ok {
			return Entry{}, ErrNotFound
		}
		inode = entry.Parent
		if inode == 0 {
			inode = parent
		}
	} else {
		inode = n.children[parent][name]
	}
	entry, ok := n.snapshot.Entries[inode]
	if !ok {
		return Entry{}, ErrNotFound
	}
	if name != "." && name != ".." {
		entry.Parent, entry.Name = parent, name
	}
	if chunks {
		return cloneEntry(entry), nil
	}
	entry.Chunks = nil
	entry.Xattrs = nil
	return entry, nil
}

func (n *Namespace) List(parent uint64) ([]Entry, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	parentEntry, ok := n.snapshot.Entries[parent]
	if !ok {
		return nil, ErrNotFound
	}
	if parentEntry.Kind != KindDirectory {
		return nil, ErrNotDirectory
	}
	children := n.children[parent]
	entries := make([]Entry, 0, len(children))
	for name, inode := range children {
		entry := cloneEntry(n.snapshot.Entries[inode])
		entry.Parent, entry.Name = parent, name
		entries = append(entries, entry)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
	return entries, nil
}

func (n *Namespace) Create(ctx context.Context, parent uint64, name string, kind Kind, mode uint32, uid, gid uint32) (Entry, error) {
	return n.createSized(ctx, parent, name, kind, mode, uid, gid, "", 0, 0, nil)
}

// CreateSized creates a regular file with its initial logical size in the same
// namespace transaction that publishes the inode and dentry. No chunk records
// are created, so the unwritten range reads as a hole exactly as it would after
// a later size-only Modify. This avoids a second durable metadata round trip
// on the create path.
func (n *Namespace) CreateSized(ctx context.Context, parent uint64, name string, mode uint32, uid, gid uint32, size int64) (Entry, error) {
	return n.createSized(ctx, parent, name, KindFile, mode, uid, gid, "", 0, size, nil)
}

// CreateSizedAdmitted creates a sized regular file after calling admit with the
// prospective inode while namespace mutation serialization is still held but
// the RAM indexes and dentry remain unpublished. A rejection creates no name or
// inode. If the subsequent metadata transaction rejects a successful admission,
// the caller must release anything it reserved. A successful return transfers
// ownership of the admission to the published file.
func (n *Namespace) CreateSizedAdmitted(ctx context.Context, parent uint64, name string, mode uint32, uid, gid uint32, size int64, admit func(Entry) error) (Entry, error) {
	return n.createSized(ctx, parent, name, KindFile, mode, uid, gid, "", 0, size, admit)
}

func (n *Namespace) create(ctx context.Context, parent uint64, name string, kind Kind, mode uint32, uid, gid uint32, target string, rdev uint32) (Entry, error) {
	return n.createSized(ctx, parent, name, kind, mode, uid, gid, target, rdev, 0, nil)
}

func (n *Namespace) createSized(ctx context.Context, parent uint64, name string, kind Kind, mode uint32, uid, gid uint32, target string, rdev uint32, size int64, admit func(Entry) error) (Entry, error) {
	if err := validateName(name); err != nil {
		return Entry{}, err
	}
	if size < 0 {
		return Entry{}, ErrInvalidEntry
	}
	if kind != KindFile && size != 0 {
		return Entry{}, ErrInvalidEntry
	}
	if kind == KindSymlink {
		size = int64(len(target))
	}
	mode &= 0o7777
	if err := validateEntryData(Entry{Kind: kind, Mode: mode, SymlinkTarget: target, Size: size, Rdev: rdev}); err != nil {
		return Entry{}, err
	}
	n.mutationMu.RLock()
	defer n.mutationMu.RUnlock()
	if err := n.recoveryErrLocked(); err != nil {
		return Entry{}, err
	}
	dirLock := &n.dirLocks[parent&255]
	dirLock.Lock()
	defer dirLock.Unlock()
	n.mu.Lock()
	parentEntry, ok := n.snapshot.Entries[parent]
	if !ok || n.snapshot.Orphans[parent] != "" {
		n.mu.Unlock()
		return Entry{}, ErrNotFound
	}
	if parentEntry.Kind != KindDirectory {
		n.mu.Unlock()
		return Entry{}, ErrNotDirectory
	}
	if _, exists := n.children[parent][name]; exists {
		n.mu.Unlock()
		return Entry{}, ErrExists
	}
	if _, pending := n.pendingCreates[parent][name]; pending {
		n.mu.Unlock()
		return Entry{}, ErrExists
	}
	inode := n.snapshot.NextInode
	stamp := n.NewWriteStamp()
	entry := Entry{Inode: inode, Parent: parent, Name: name, Kind: kind, Mode: mode, UID: uid, GID: gid, ModTime: stamp.ModTime, AccessTime: stamp.ModTime, ChangeTime: stamp.ChangeTime, SymlinkTarget: target, Size: size, Rdev: rdev}
	parentEntry.ModTime, parentEntry.ChangeTime = stamp.ModTime, stamp.ChangeTime
	n.snapshot.NextInode = inode + 1
	n.mu.Unlock()
	if admit != nil {
		if err := admit(cloneEntry(entry)); err != nil {
			return Entry{}, err
		}
	}
	if err := n.store.applyCreate(ctx, entry, parentEntry); err != nil {
		return Entry{}, err
	}
	n.mu.Lock()
	n.publishEntryLocked(entry)
	n.publishEntryLocked(parentEntry)
	n.acceptTimesLocked(inode, stamp, true, true)
	n.acceptTimesLocked(parent, stamp, true, true)
	n.addDentryLocked(Dentry{Parent: parent, Name: name, Inode: inode})
	entry = n.snapshot.Entries[inode]
	n.recordChangeLocked(true, Dentry{Parent: parent, Name: name}, Dentry{}, parent, inode)
	n.mu.Unlock()
	return cloneEntry(entry), nil
}

// GetChunk returns inode attributes and one reference without copying the full
// file manifest. The returned Entry has no Chunks; negative indexes return
// attributes only. Hot raw-cache range reads should use this bounded lookup.
func (n *Namespace) GetChunk(inode uint64, index int) (Entry, chunk.Ref, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	entry, ok := n.snapshot.Entries[inode]
	if !ok {
		return Entry{}, chunk.Ref{}, ErrNotFound
	}
	var ref chunk.Ref
	if index >= 0 && index < len(entry.Chunks) {
		ref = entry.Chunks[index]
	}
	entry.Chunks = nil
	entry.Xattrs = nil
	return entry, ref, nil
}

// FileChunkUpdate commits attributes and at most one chunk. Index -1 changes
// attributes/length only. Count bounds the logical manifest after truncation.
type FileChunkUpdate struct {
	Size    int64
	ModTime time.Time
	// WriteStamp orders a foreground write against later metadata mutations.
	WriteStamp WriteStamp
	// PreserveTimes commits refs/size without treating a clean flush as a write.
	PreserveTimes bool
	Count         int
	Index         int
	Ref           chunk.Ref
}

// UpdateFileChunk avoids copying and diffing a growing file manifest for each
// chunk. Retired references are returned only after the transaction commits.
func (n *Namespace) UpdateFileChunk(ctx context.Context, inode uint64, update FileChunkUpdate) ([]chunk.Ref, error) {
	if update.Size < 0 || update.Count < 0 || update.Index < -1 || (update.Index >= 0 && update.Index >= update.Count) {
		return nil, errors.New("invalid file chunk update")
	}
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	if err := n.recoveryErrLocked(); err != nil {
		return nil, err
	}
	if err := n.checkWriteStamp(update.WriteStamp); err != nil {
		return nil, err
	}
	n.mu.RLock()
	entry, ok := n.snapshot.Entries[inode]
	n.mu.RUnlock()
	if !ok {
		return nil, ErrNotFound
	}
	if entry.Kind != KindFile {
		return nil, errors.New("chunk update requires a regular file")
	}
	// Conservatively invalidate an indexed publication without comparing refs:
	// a Ref can contain a large CDC manifest string, including in disabled mode.
	changed := !update.PreserveTimes || entry.Size != update.Size || update.Count < len(entry.Chunks) || update.Index >= 0
	var retired []chunk.Ref
	if update.Index >= 0 && update.Index < len(entry.Chunks) {
		retired = append(retired, entry.Chunks[update.Index])
	}
	if update.Count < len(entry.Chunks) {
		retired = append(retired, entry.Chunks[update.Count:]...)
	}
	entry.Size = update.Size
	stamp := update.WriteStamp
	if !update.PreserveTimes {
		if stamp.order == 0 {
			stamp = n.NewWriteStamp()
			stamp.ModTime = update.ModTime
		}
		n.mu.RLock()
		n.mergeWriteTimesLocked(&entry, stamp)
		n.mu.RUnlock()
	}
	value, err := encodeEntryMetadata(entry)
	if err != nil {
		return nil, err
	}
	var refValue []byte
	if update.Index >= 0 {
		refValue, err = encodeChunkRef(update.Ref)
		if err != nil {
			return nil, err
		}
	}
	oldCount := len(entry.Chunks)
	err = updateNamespace(ctx, n.store.Engine, func(tx Tx) error {
		if err := tx.Put([]byte(entriesBucket), inodeKey(inode), value); err != nil {
			return err
		}
		if update.Index >= 0 {
			if err := tx.Put([]byte(chunksBucket), chunkKey(inode, uint64(update.Index)), refValue); err != nil {
				return err
			}
		}
		for index := update.Count; index < oldCount; index++ {
			if err := tx.Delete([]byte(chunksBucket), chunkKey(inode, uint64(index))); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	// Writers remain serialized by mutationMu. Hold mu only for publishing the
	// new manifest; a slow engine must not block unrelated RAM lookups. The
	// slice still belongs to the published entry, so mutate it only under mu.
	n.mu.Lock()
	defer n.mu.Unlock()
	if update.Count < len(entry.Chunks) {
		clear(entry.Chunks[update.Count:])
		entry.Chunks = entry.Chunks[:update.Count]
	}
	if update.Index >= 0 {
		if update.Index >= len(entry.Chunks) {
			entry.Chunks = append(entry.Chunks, make([]chunk.Ref, update.Index+1-len(entry.Chunks))...)
		}
		entry.Chunks[update.Index] = update.Ref
	}
	n.publishEntryLocked(entry)
	if !update.PreserveTimes {
		n.acceptTimesLocked(inode, stamp, true, true)
	}
	if changed {
		n.recordChangeLocked(true, Dentry{}, Dentry{}, inode)
	}
	return retired, nil
}

// ReplaceChunk atomically replaces exactly one expected reference. It leaves
// attributes and other chunk slots untouched, including concurrent changes.
func (n *Namespace) ReplaceChunk(ctx context.Context, inode uint64, index int, expected, replacement chunk.Ref) (bool, error) {
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	if err := n.recoveryErrLocked(); err != nil {
		return false, err
	}
	n.mu.RLock()
	entry, ok := n.snapshot.Entries[inode]
	n.mu.RUnlock()
	if !ok {
		return false, ErrNotFound
	}
	if index < 0 || index >= len(entry.Chunks) || entry.Chunks[index] != expected {
		return false, nil
	}
	value, err := encodeChunkRef(replacement)
	if err != nil {
		return false, err
	}
	if err := updateNamespace(ctx, n.store.Engine, func(tx Tx) error { return tx.Put([]byte(chunksBucket), chunkKey(inode, uint64(index)), value) }); err != nil {
		return false, err
	}
	n.mu.Lock()
	entry.Chunks[index] = replacement
	n.recordChangeLocked(true, Dentry{}, Dentry{}, inode)
	n.mu.Unlock()
	return true, nil
}

func (n *Namespace) Update(ctx context.Context, entry Entry) error {
	if entry.Inode == 0 {
		return ErrNotFound
	}
	if err := validateName(entry.Name); err != nil && entry.Inode != 1 {
		return err
	}
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	if err := n.recoveryErrLocked(); err != nil {
		return err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.updateLocked(ctx, entry)
}

// Modify changes the latest inode atomically. Background chunk replacement
// must not overwrite a concurrent write, rename, chmod, or truncation. The
// callback owns an independent Entry and must not retain it after returning.
// It must only inspect or edit that entry, without reentering namespace
// mutations or core file operations while the mutation lock is held.
func (n *Namespace) Modify(ctx context.Context, inode uint64, change func(*Entry) error) (Entry, error) {
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	if err := n.recoveryErrLocked(); err != nil {
		return Entry{}, err
	}
	n.mu.RLock()
	old, ok := n.snapshot.Entries[inode]
	entry := cloneEntry(old)
	n.mu.RUnlock()
	if !ok {
		return Entry{}, ErrNotFound
	}
	if err := change(&entry); err != nil {
		return Entry{}, err
	}
	if entry.Inode != inode {
		return Entry{}, errors.New("cannot change inode identity")
	}
	if err := validateName(entry.Name); err != nil && inode != 1 {
		return Entry{}, err
	}
	entry, err := prepareEntryUpdate(entry, old)
	if err != nil {
		return Entry{}, err
	}
	stamp := n.NewWriteStamp()
	previousChunks := map[uint64][]chunk.Ref{inode: append([]chunk.Ref(nil), old.Chunks...)}
	if err := n.store.apply(ctx, []Entry{entry}, nil, 0, previousChunks); err != nil {
		return Entry{}, err
	}
	// mutationMu excludes every other publisher while the callback owns its
	// independent entry. Keep RAM readers available until the engine accepts it.
	n.mu.Lock()
	n.publishEntryLocked(cloneEntry(entry))
	n.acceptTimesLocked(inode, stamp, true, true)
	n.recordChangeLocked(true, Dentry{}, Dentry{}, inode)
	n.mu.Unlock()
	return cloneEntry(entry), nil
}

func (n *Namespace) updateLocked(ctx context.Context, entry Entry) error {
	old, ok := n.snapshot.Entries[entry.Inode]
	if !ok {
		return ErrNotFound
	}
	entry, err := prepareEntryUpdate(entry, old)
	if err != nil {
		return err
	}
	stamp := n.NewWriteStamp()
	previousChunks := map[uint64][]chunk.Ref{entry.Inode: append([]chunk.Ref(nil), old.Chunks...)}
	if err := n.acceptPreparedLocked(func() error {
		return n.store.apply(ctx, []Entry{entry}, nil, 0, previousChunks)
	}); err != nil {
		return err
	}
	n.publishEntryLocked(cloneEntry(entry))
	n.acceptTimesLocked(entry.Inode, stamp, true, true)
	n.recordChangeLocked(true, Dentry{}, Dentry{}, entry.Inode)
	return nil
}

// acceptPreparedLocked is called with mutationMu and mu held exclusively.
// mutationMu preserves the prepared image while RAM readers keep seeing the
// complete previous state through engine admission/transaction waits. Reacquire
// mu before the caller publishes all accepted attributes and names together.
func (n *Namespace) acceptPreparedLocked(accept func() error) error {
	n.mu.Unlock()
	defer n.mu.Lock()
	return accept()
}

// prepareEntryUpdate preserves the current topology while validating a data or
// attribute update. The caller excludes other namespace mutations.
func prepareEntryUpdate(entry, old Entry) (Entry, error) {
	if entry.Inode == 1 && (entry.Parent != 0 || entry.Kind != KindDirectory) {
		return Entry{}, ErrRootMutation
	}
	if entry.Kind != old.Kind {
		return Entry{}, fmt.Errorf("cannot change inode kind: %w", ErrInvalidEntry)
	}
	if entry.SymlinkTarget != old.SymlinkTarget {
		return Entry{}, fmt.Errorf("cannot change symlink target: %w", ErrInvalidEntry)
	}
	if entry.Rdev != old.Rdev {
		return Entry{}, fmt.Errorf("cannot change device number: %w", ErrInvalidEntry)
	}
	if err := validateEntryData(entry); err != nil {
		return Entry{}, err
	}
	// Data/attribute publishers can hold an old handle image across rename or
	// unlink. Only explicit dentry operations may change namespace topology.
	entry.Parent, entry.Name, entry.Nlink = old.Parent, old.Name, old.Nlink
	entry.Xattrs = old.Xattrs
	return entry, nil
}

// Remove removes the inode's canonical name. Other hard links remain live.
func (n *Namespace) Remove(ctx context.Context, inode uint64) error {
	_, err := n.unlinkCanonical(ctx, inode)
	return err
}

func (n *Namespace) Rename(ctx context.Context, inode, newParent uint64, newName string) error {
	_, err := n.renameCanonical(ctx, inode, newParent, newName, false)
	return err
}

// RenameReplace moves the canonical name, returning only an inode whose last
// name was replaced. Other aliases retain both their inode and data.
func (n *Namespace) RenameReplace(ctx context.Context, inode, newParent uint64, newName string) (Entry, error) {
	return n.renameCanonical(ctx, inode, newParent, newName, true)
}

// RenameReplaceWithPlan moves a canonical name while using the caller's
// owner-retention plan. The source and destination are validated in one
// namespace mutation critical section.
func (n *Namespace) RenameReplaceWithPlan(ctx context.Context, inode, newParent uint64, newName string, plan MutationPlan) (Entry, error) {
	return n.renameCanonicalWithPlan(ctx, inode, newParent, newName, true, plan)
}

func (n *Namespace) Snapshot() Snapshot {
	n.mu.RLock()
	defer n.mu.RUnlock()
	snapshot := cloneSnapshot(n.snapshot)
	snapshot.Dentries = make([]Dentry, 0)
	for _, names := range n.links {
		for dentry := range names {
			snapshot.Dentries = append(snapshot.Dentries, dentry)
		}
	}
	sort.Slice(snapshot.Dentries, func(i, j int) bool {
		a, b := snapshot.Dentries[i], snapshot.Dentries[j]
		if a.Parent != b.Parent {
			return a.Parent < b.Parent
		}
		return a.Name < b.Name
	})
	return snapshot
}

func (n *Namespace) Store() *EngineStore { return n.store }

func inodeKey(inode uint64) []byte {
	key := make([]byte, 8)
	binary.BigEndian.PutUint64(key, inode)
	return key
}

func chunkKey(inode, index uint64) []byte {
	key := make([]byte, 16)
	binary.BigEndian.PutUint64(key[:8], inode)
	binary.BigEndian.PutUint64(key[8:], index)
	return key
}

func decodeChunkKey(key []byte) (uint64, uint64, error) {
	if len(key) != 16 {
		return 0, 0, errors.New("invalid metadata chunk key")
	}
	return binary.BigEndian.Uint64(key[:8]), binary.BigEndian.Uint64(key[8:]), nil
}

func chunkKeys(tx ReadTx, inode uint64) ([][]byte, error) {
	prefix := inodeKey(inode)
	var keys [][]byte
	err := tx.ForEach([]byte(chunksBucket), prefix, func(key, _ []byte) error {
		if _, _, err := decodeChunkKey(key); err != nil {
			return err
		}
		keys = append(keys, append([]byte(nil), key...))
		return nil
	})
	return keys, err
}

func chunkRefs(tx ReadTx, inode uint64) (map[uint64]chunk.Ref, error) {
	prefix := inodeKey(inode)
	refs := make(map[uint64]chunk.Ref)
	err := tx.ForEach([]byte(chunksBucket), prefix, func(key, value []byte) error {
		keyInode, index, err := decodeChunkKey(key)
		if err != nil {
			return err
		}
		if keyInode != inode {
			return errors.New("metadata chunk prefix mismatch")
		}
		ref, err := decodeChunkRef(value)
		if err != nil {
			return err
		}
		refs[index] = ref
		return nil
	})
	return refs, err
}

func legacyChunkRefs(tx ReadTx, key []byte) (map[uint64]chunk.Ref, error) {
	value, err := tx.Get([]byte(entriesBucket), key)
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	entry, err := decodeEntry(value)
	if err != nil {
		return nil, err
	}
	refs := make(map[uint64]chunk.Ref, len(entry.Chunks))
	for index, ref := range entry.Chunks {
		refs[uint64(index)] = ref
	}
	return refs, nil
}

func validateName(name string) error {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\x00") {
		return ErrInvalidName
	}
	return nil
}

func cloneEntry(entry Entry) Entry {
	entry.Chunks = append([]chunk.Ref(nil), entry.Chunks...)
	entry.Xattrs = cloneXattrs(entry.Xattrs)
	return entry
}

func cloneSnapshot(snapshot Snapshot) Snapshot {
	copySnapshot := Snapshot{Version: snapshot.Version, NextInode: snapshot.NextInode, Entries: make(map[uint64]Entry, len(snapshot.Entries)), Dentries: append([]Dentry(nil), snapshot.Dentries...)}
	for inode, entry := range snapshot.Entries {
		copySnapshot.Entries[inode] = cloneEntry(entry)
	}
	if snapshot.Orphans != nil {
		copySnapshot.Orphans = make(map[uint64]string, len(snapshot.Orphans))
		for inode, oldPath := range snapshot.Orphans {
			copySnapshot.Orphans[inode] = oldPath
		}
	}
	return copySnapshot
}

func buildChildren(snapshot Snapshot) map[uint64]map[string]uint64 {
	children := make(map[uint64]map[string]uint64)
	for _, dentry := range snapshotDentries(snapshot) {
		if children[dentry.Parent] == nil {
			children[dentry.Parent] = make(map[string]uint64)
		}
		children[dentry.Parent][dentry.Name] = dentry.Inode
	}
	return children
}

func encodeEntry(entry Entry) ([]byte, error) {
	if entry.Inode == 0 || entry.Name == "." || entry.Name == ".." {
		return nil, errors.New("invalid metadata entry")
	}
	if err := validateEntryData(entry); err != nil {
		return nil, err
	}
	if err := validateXattrs(entry.Xattrs); err != nil {
		return nil, err
	}
	data := make([]byte, 0, 128)
	data = appendUvarint(data, entry.Inode)
	data = appendUvarint(data, entry.Parent)
	data = appendUvarint(data, uint64(entry.Kind))
	data = appendUvarint(data, uint64(entry.Mode))
	data = appendUvarint(data, uint64(entry.UID))
	data = appendUvarint(data, uint64(entry.GID))
	data = appendUvarint(data, uint64(entry.Size))
	data = appendTimestamp(data, entry.ModTime)
	data = appendTimestamp(data, entry.AccessTime)
	data = appendTimestamp(data, entry.ChangeTime)
	data = appendString(data, entry.Name)
	data = appendString(data, entry.SymlinkTarget)
	data = appendUvarint(data, uint64(entry.Rdev))
	data = appendUvarint(data, uint64(len(entry.Chunks)))
	for _, ref := range entry.Chunks {
		if err := chunk.ValidateLocation(ref); err != nil {
			return nil, err
		}
		data = appendString(data, ref.Hash)
		data = appendUvarint(data, uint64(ref.RawSize))
		data = appendUvarint(data, uint64(ref.StoredSize))
		data = appendString(data, ref.Codec)
		data = appendString(data, ref.ContentType)
		data = appendString(data, ref.Manifest)
		data = appendString(data, ref.DataVolumeID)
		data = appendString(data, ref.EncodedHash)
	}
	data = appendUvarint(data, uint64(len(entry.Xattrs)))
	for _, name := range sortedXattrNames(entry.Xattrs) {
		data = appendString(data, name)
		data = appendString(data, string(entry.Xattrs[name]))
	}
	return data, nil
}

func encodeEntryMetadata(entry Entry) ([]byte, error) {
	if err := validateEntryData(entry); err != nil {
		return nil, err
	}
	entry.Chunks = nil
	entry.Xattrs = nil
	return encodeEntry(entry)
}

func encodeChunkRef(ref chunk.Ref) ([]byte, error) {
	if err := chunk.ValidateLocation(ref); err != nil {
		return nil, err
	}
	data := make([]byte, 0, 96)
	data = appendString(data, ref.Hash)
	data = appendUvarint(data, uint64(ref.RawSize))
	data = appendUvarint(data, uint64(ref.StoredSize))
	data = appendString(data, ref.Codec)
	data = appendString(data, ref.ContentType)
	data = appendString(data, ref.Manifest)
	data = appendString(data, ref.DataVolumeID)
	data = appendString(data, ref.EncodedHash)
	return data, nil
}

func decodeChunkRef(data []byte) (chunk.Ref, error) {
	var ref chunk.Ref
	offset := 0
	read := func() (uint64, error) {
		if offset >= len(data) {
			return 0, errors.New("invalid metadata chunk varint")
		}
		value, n := binary.Uvarint(data[offset:])
		if n <= 0 {
			return 0, errors.New("invalid metadata chunk varint")
		}
		offset += n
		return value, nil
	}
	readString := func() (string, error) {
		length, err := read()
		if err != nil || length > uint64(len(data)-offset) {
			return "", errors.New("invalid metadata chunk string")
		}
		value := string(data[offset : offset+int(length)])
		offset += int(length)
		return value, nil
	}
	var err error
	if ref.Hash, err = readString(); err != nil {
		return chunk.Ref{}, err
	}
	rawSize, err := read()
	if err != nil {
		return chunk.Ref{}, err
	}
	storedSize, err := read()
	if err != nil {
		return chunk.Ref{}, err
	}
	ref.RawSize, ref.StoredSize = int64(rawSize), int64(storedSize)
	if ref.Codec, err = readString(); err != nil {
		return chunk.Ref{}, err
	}
	if ref.ContentType, err = readString(); err != nil {
		return chunk.Ref{}, err
	}
	if ref.Manifest, err = readString(); err != nil {
		return chunk.Ref{}, err
	}
	if ref.DataVolumeID, err = readString(); err != nil {
		return chunk.Ref{}, err
	}
	if ref.EncodedHash, err = readString(); err != nil {
		return chunk.Ref{}, err
	}
	if err := chunk.ValidateLocation(ref); err != nil {
		return chunk.Ref{}, err
	}
	if offset != len(data) {
		return chunk.Ref{}, errors.New("trailing metadata chunk bytes")
	}
	return ref, nil
}

func decodeEntry(data []byte) (Entry, error) {
	var entry Entry
	offset := 0
	read := func() (uint64, error) {
		if offset >= len(data) {
			return 0, errors.New("invalid metadata varint")
		}
		value, n := binary.Uvarint(data[offset:])
		if n <= 0 {
			return 0, errors.New("invalid metadata varint")
		}
		offset += n
		return value, nil
	}
	readString := func() (string, error) {
		length, err := read()
		if err != nil || length > uint64(len(data)-offset) {
			return "", errors.New("invalid metadata string")
		}
		value := string(data[offset : offset+int(length)])
		offset += int(length)
		return value, nil
	}
	var err error
	if entry.Inode, err = read(); err != nil {
		return Entry{}, err
	}
	if entry.Parent, err = read(); err != nil {
		return Entry{}, err
	}
	kind, err := read()
	if err != nil {
		return Entry{}, err
	}
	if kind < uint64(KindDirectory) || kind > uint64(KindBlockDevice) {
		return Entry{}, fmt.Errorf("unknown kind %d: %w", kind, ErrInvalidEntry)
	}
	entry.Kind = Kind(kind)
	mode, err := read()
	if err != nil {
		return Entry{}, err
	}
	entry.Mode = uint32(mode)
	uid, err := read()
	if err != nil {
		return Entry{}, err
	}
	entry.UID = uint32(uid)
	gid, err := read()
	if err != nil {
		return Entry{}, err
	}
	entry.GID = uint32(gid)
	size, err := read()
	if err != nil {
		return Entry{}, err
	}
	entry.Size = int64(size)
	if entry.ModTime, err = readTimestamp(data, &offset); err != nil {
		return Entry{}, err
	}
	if entry.AccessTime, err = readTimestamp(data, &offset); err != nil {
		return Entry{}, err
	}
	if entry.ChangeTime, err = readTimestamp(data, &offset); err != nil {
		return Entry{}, err
	}
	if entry.Name, err = readString(); err != nil {
		return Entry{}, err
	}
	if entry.SymlinkTarget, err = readString(); err != nil {
		return Entry{}, err
	}
	rdev, err := read()
	if err != nil || rdev > 1<<32-1 {
		return Entry{}, ErrInvalidEntry
	}
	entry.Rdev = uint32(rdev)
	chunkCount, err := read()
	if err != nil || chunkCount > uint64(len(data)-offset)/8 {
		return Entry{}, errors.New("invalid metadata chunk count")
	}
	entry.Chunks = make([]chunk.Ref, 0, int(chunkCount))
	for i := uint64(0); i < chunkCount; i++ {
		ref := chunk.Ref{}
		if ref.Hash, err = readString(); err != nil {
			return Entry{}, err
		}
		raw, err := read()
		if err != nil {
			return Entry{}, err
		}
		stored, err := read()
		if err != nil {
			return Entry{}, err
		}
		ref.RawSize = int64(raw)
		ref.StoredSize = int64(stored)
		if ref.Codec, err = readString(); err != nil {
			return Entry{}, err
		}
		if ref.ContentType, err = readString(); err != nil {
			return Entry{}, err
		}
		if ref.Manifest, err = readString(); err != nil {
			return Entry{}, err
		}
		if ref.DataVolumeID, err = readString(); err != nil {
			return Entry{}, err
		}
		if ref.EncodedHash, err = readString(); err != nil {
			return Entry{}, err
		}
		if err := chunk.ValidateLocation(ref); err != nil {
			return Entry{}, err
		}
		entry.Chunks = append(entry.Chunks, ref)
	}
	xattrCount, err := read()
	if err != nil || xattrCount > MaxXattrCount || xattrCount > uint64(len(data)-offset)/2 {
		return Entry{}, errors.New("invalid metadata xattr count")
	}
	if xattrCount != 0 {
		entry.Xattrs = make(map[string][]byte, int(xattrCount))
	}
	previous := ""
	for i := uint64(0); i < xattrCount; i++ {
		name, err := readString()
		if err != nil || (i > 0 && name <= previous) {
			return Entry{}, errors.New("invalid metadata xattr name order")
		}
		value, err := readString()
		if err != nil {
			return Entry{}, err
		}
		entry.Xattrs[name] = []byte(value)
		previous = name
	}
	if err := validateXattrs(entry.Xattrs); err != nil {
		return Entry{}, err
	}
	if offset != len(data) {
		return Entry{}, errors.New("trailing metadata bytes")
	}
	if err := validateEntryData(entry); err != nil {
		return Entry{}, err
	}
	return entry, nil
}

func appendUvarint(dst []byte, value uint64) []byte {
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], value)
	return append(dst, buf[:n]...)
}

func appendString(dst []byte, value string) []byte {
	dst = appendUvarint(dst, uint64(len(value)))
	return append(dst, value...)
}
