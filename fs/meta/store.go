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
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
)

const CurrentVersion = 3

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
	KindDirectory Kind = 1
	KindFile      Kind = 2
	KindSocket    Kind = 3
	KindFIFO      Kind = 4
)

type Entry struct {
	Inode   uint64
	Parent  uint64
	Name    string
	Kind    Kind
	Mode    uint32
	UID     uint32
	GID     uint32
	Size    int64
	ModTime time.Time
	Chunks  []chunk.Ref
}

type Snapshot struct {
	Version   int
	NextInode uint64
	Entries   map[uint64]Entry
}

func NewSnapshot() Snapshot {
	now := time.Now().UTC()
	return Snapshot{
		Version:   CurrentVersion,
		NextInode: 2,
		Entries: map[uint64]Entry{
			1: {Inode: 1, Kind: KindDirectory, Mode: 0o755, UID: uint32(os.Geteuid()), GID: uint32(os.Getegid()), ModTime: now},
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
		if inode != 1 {
			parent, ok := s.Entries[entry.Parent]
			if !ok || parent.Kind != KindDirectory {
				return fmt.Errorf("entry %d has invalid parent %d", inode, entry.Parent)
			}
		}
		if err := validateEntryData(entry); err != nil {
			return fmt.Errorf("entry %d: %w", inode, err)
		}
	}
	return nil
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
)

// validateEntryData is shared by live mutations, snapshots and history. Only
// regular files own data; sockets and FIFOs persist names and attributes alone.
func validateEntryData(entry Entry) error {
	if entry.Mode&^uint32(0o7777) != 0 || entry.Size < 0 {
		return ErrInvalidEntry
	}
	switch entry.Kind {
	case KindFile:
		return nil
	case KindDirectory:
		if len(entry.Chunks) != 0 {
			return fmt.Errorf("directory has chunks: %w", ErrInvalidEntry)
		}
	case KindSocket, KindFIFO:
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
			inode := binary.BigEndian.Uint64(key)
			if entry.Inode != inode {
				return errors.New("metadata inode key does not match entry")
			}
			snapshot.Entries[inode] = entry
			return nil
		}); err != nil {
			return err
		}
		if err := validateDentries(view, snapshot.Entries); err != nil {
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
		for inode, entry := range snapshot.Entries {
			if entry.Inode != 1 {
				if err := tx.Put([]byte(dentriesBucket), dentryKey(entry.Parent, entry.Name), inodeKey(inode)); err != nil {
					return err
				}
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

// Apply appends only the changed records. It is the write path used by the
// FUSE namespace; unchanged entries are never rewritten.
func (s *EngineStore) Apply(ctx context.Context, puts []Entry, deletes []uint64, nextInode uint64) error {
	return s.apply(ctx, puts, deletes, nextInode, nil)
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
		clonedPuts[index] = cloneEntry(entry)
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
		for _, inode := range deletes {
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
	})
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
	mu         sync.RWMutex
	snapshot   Snapshot
	children   map[uint64]map[string]uint64
	dirLocks   [256]sync.Mutex
}

func OpenNamespace(ctx context.Context, engine Engine) (*Namespace, error) {
	if engine == nil {
		return nil, errors.New("metadata engine is nil")
	}
	if _, scoped := engine.(*scopedEngine); !scoped {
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
	return &Namespace{store: store, volumeID: volumeID, snapshot: snapshot, children: buildChildren(snapshot)}, nil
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
	n.mu.Lock()
	n.snapshot = snapshot
	n.children = buildChildren(snapshot)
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
	if chunks {
		return cloneEntry(entry), nil
	}
	entry.Chunks = nil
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
	for _, inode := range children {
		entries = append(entries, cloneEntry(n.snapshot.Entries[inode]))
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
	return entries, nil
}

func (n *Namespace) Create(ctx context.Context, parent uint64, name string, kind Kind, mode uint32, uid, gid uint32) (Entry, error) {
	if err := validateName(name); err != nil {
		return Entry{}, err
	}
	mode &= 0o7777
	if err := validateEntryData(Entry{Kind: kind, Mode: mode}); err != nil {
		return Entry{}, err
	}
	n.mutationMu.RLock()
	defer n.mutationMu.RUnlock()
	dirLock := &n.dirLocks[parent&255]
	dirLock.Lock()
	defer dirLock.Unlock()
	n.mu.Lock()
	parentEntry, ok := n.snapshot.Entries[parent]
	if !ok {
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
	inode := n.snapshot.NextInode
	entry := Entry{Inode: inode, Parent: parent, Name: name, Kind: kind, Mode: mode, UID: uid, GID: gid, ModTime: time.Now().UTC()}
	n.snapshot.NextInode = inode + 1
	n.mu.Unlock()
	if err := n.store.apply(ctx, []Entry{entry}, nil, inode+1, map[uint64][]chunk.Ref{inode: nil}); err != nil {
		return Entry{}, err
	}
	n.mu.Lock()
	n.snapshot.Entries[inode] = entry
	if n.children[parent] == nil {
		n.children[parent] = make(map[string]uint64)
	}
	n.children[parent][name] = inode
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
	return entry, ref, nil
}

// FileChunkUpdate commits attributes and at most one chunk. Index -1 changes
// attributes/length only. Count bounds the logical manifest after truncation.
type FileChunkUpdate struct {
	Size    int64
	ModTime time.Time
	Count   int
	Index   int
	Ref     chunk.Ref
}

// UpdateFileChunk avoids copying and diffing a growing file manifest for each
// chunk. Retired references are returned only after the transaction commits.
func (n *Namespace) UpdateFileChunk(ctx context.Context, inode uint64, update FileChunkUpdate) ([]chunk.Ref, error) {
	if update.Size < 0 || update.Count < 0 || update.Index < -1 || (update.Index >= 0 && update.Index >= update.Count) {
		return nil, errors.New("invalid file chunk update")
	}
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	entry, ok := n.snapshot.Entries[inode]
	if !ok {
		return nil, ErrNotFound
	}
	if entry.Kind != KindFile {
		return nil, errors.New("chunk update requires a regular file")
	}
	var retired []chunk.Ref
	if update.Index >= 0 && update.Index < len(entry.Chunks) {
		retired = append(retired, entry.Chunks[update.Index])
	}
	if update.Count < len(entry.Chunks) {
		retired = append(retired, entry.Chunks[update.Count:]...)
	}
	entry.Size = update.Size
	entry.ModTime = update.ModTime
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
	n.snapshot.Entries[inode] = entry
	return retired, nil
}

// ReplaceChunk atomically replaces exactly one expected reference. It leaves
// attributes and other chunk slots untouched, including concurrent changes.
func (n *Namespace) ReplaceChunk(ctx context.Context, inode uint64, index int, expected, replacement chunk.Ref) (bool, error) {
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	entry, ok := n.snapshot.Entries[inode]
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
	entry.Chunks[index] = replacement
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
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.updateLocked(ctx, entry)
}

// Modify changes the latest inode atomically. Background chunk replacement
// must not overwrite a concurrent write, rename, chmod, or truncation.
func (n *Namespace) Modify(ctx context.Context, inode uint64, change func(*Entry) error) (Entry, error) {
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	entry, ok := n.snapshot.Entries[inode]
	if !ok {
		return Entry{}, ErrNotFound
	}
	entry = cloneEntry(entry)
	if err := change(&entry); err != nil {
		return Entry{}, err
	}
	if entry.Inode != inode {
		return Entry{}, errors.New("cannot change inode identity")
	}
	if err := validateName(entry.Name); err != nil && inode != 1 {
		return Entry{}, err
	}
	if err := n.updateLocked(ctx, entry); err != nil {
		return Entry{}, err
	}
	return cloneEntry(entry), nil
}

func (n *Namespace) updateLocked(ctx context.Context, entry Entry) error {
	old, ok := n.snapshot.Entries[entry.Inode]
	if !ok {
		return ErrNotFound
	}
	if entry.Inode == 1 && (entry.Parent != 0 || entry.Kind != KindDirectory) {
		return ErrRootMutation
	}
	if entry.Kind != old.Kind {
		return fmt.Errorf("cannot change inode kind: %w", ErrInvalidEntry)
	}
	if err := validateEntryData(entry); err != nil {
		return err
	}
	if entry.Inode != 1 {
		parent, ok := n.snapshot.Entries[entry.Parent]
		if !ok || parent.Kind != KindDirectory {
			return ErrNotDirectory
		}
		if entry.Parent != old.Parent || entry.Name != old.Name {
			if existing, exists := n.children[entry.Parent][entry.Name]; exists && existing != entry.Inode {
				return ErrExists
			}
		}
	}
	previousChunks := map[uint64][]chunk.Ref{entry.Inode: append([]chunk.Ref(nil), old.Chunks...)}
	if err := n.store.apply(ctx, []Entry{entry}, nil, 0, previousChunks); err != nil {
		return err
	}
	if entry.Inode != 1 && (entry.Parent != old.Parent || entry.Name != old.Name) {
		delete(n.children[old.Parent], old.Name)
		if n.children[entry.Parent] == nil {
			n.children[entry.Parent] = make(map[string]uint64)
		}
		n.children[entry.Parent][entry.Name] = entry.Inode
	}
	n.snapshot.Entries[entry.Inode] = cloneEntry(entry)
	return nil
}

func (n *Namespace) Remove(ctx context.Context, inode uint64) error {
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	if inode == 1 {
		return ErrRootMutation
	}
	entry, ok := n.snapshot.Entries[inode]
	if !ok {
		return ErrNotFound
	}
	if len(n.children[inode]) != 0 {
		return ErrNotEmpty
	}
	if err := n.store.apply(ctx, nil, []uint64{inode}, 0, map[uint64][]chunk.Ref{inode: entry.Chunks}); err != nil {
		return err
	}
	delete(n.snapshot.Entries, inode)
	delete(n.children[entry.Parent], entry.Name)
	delete(n.children, inode)
	_ = entry
	return nil
}

func (n *Namespace) Rename(ctx context.Context, inode, newParent uint64, newName string) error {
	_, err := n.rename(ctx, inode, newParent, newName, false)
	return err
}

// RenameReplace atomically moves an entry, replacing an existing compatible
// target. It returns the removed entry, or an entry with Inode zero if absent.
// The caller retires removed references after the transaction is durable.
func (n *Namespace) RenameReplace(ctx context.Context, inode, newParent uint64, newName string) (Entry, error) {
	return n.rename(ctx, inode, newParent, newName, true)
}

func (n *Namespace) rename(ctx context.Context, inode, newParent uint64, newName string, replace bool) (Entry, error) {
	if err := validateName(newName); err != nil {
		return Entry{}, err
	}
	if err := ctx.Err(); err != nil {
		return Entry{}, err
	}
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	entry, ok := n.snapshot.Entries[inode]
	if !ok {
		return Entry{}, ErrNotFound
	}
	if inode == 1 {
		return Entry{}, ErrRootMutation
	}
	parent, ok := n.snapshot.Entries[newParent]
	if !ok {
		return Entry{}, ErrNotFound
	}
	if parent.Kind != KindDirectory {
		return Entry{}, ErrNotDirectory
	}
	if entry.Kind == KindDirectory {
		for ancestor := newParent; ancestor != 0; ancestor = n.snapshot.Entries[ancestor].Parent {
			if ancestor == inode {
				return Entry{}, ErrInvalidMove
			}
		}
	}
	var removed Entry
	var deletes []uint64
	previousChunks := map[uint64][]chunk.Ref{entry.Inode: entry.Chunks}
	if existing, exists := n.children[newParent][newName]; exists {
		if existing == inode {
			return Entry{}, nil
		}
		if !replace {
			return Entry{}, ErrExists
		}
		removed = n.snapshot.Entries[existing]
		if removed.Kind == KindDirectory && entry.Kind != KindDirectory {
			return Entry{}, ErrIsDirectory
		}
		if removed.Kind != KindDirectory && entry.Kind == KindDirectory {
			return Entry{}, ErrNotDirectory
		}
		if len(n.children[existing]) != 0 {
			return Entry{}, ErrNotEmpty
		}
		deletes = []uint64{existing}
		previousChunks[existing] = removed.Chunks
	}
	oldParent, oldName := entry.Parent, entry.Name
	entry.Parent, entry.Name = newParent, newName
	if err := n.store.apply(ctx, []Entry{entry}, deletes, 0, previousChunks); err != nil {
		return Entry{}, err
	}
	if removed.Inode != 0 {
		delete(n.snapshot.Entries, removed.Inode)
		delete(n.children, removed.Inode)
	}
	n.snapshot.Entries[inode] = entry
	delete(n.children[oldParent], oldName)
	if n.children[newParent] == nil {
		n.children[newParent] = make(map[string]uint64)
	}
	n.children[newParent][newName] = inode
	return cloneEntry(removed), nil
}

func (n *Namespace) Snapshot() Snapshot {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return cloneSnapshot(n.snapshot)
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
	return entry
}

func cloneSnapshot(snapshot Snapshot) Snapshot {
	copySnapshot := Snapshot{Version: snapshot.Version, NextInode: snapshot.NextInode, Entries: make(map[uint64]Entry, len(snapshot.Entries))}
	for inode, entry := range snapshot.Entries {
		copySnapshot.Entries[inode] = cloneEntry(entry)
	}
	return copySnapshot
}

func buildChildren(snapshot Snapshot) map[uint64]map[string]uint64 {
	children := make(map[uint64]map[string]uint64)
	for inode, entry := range snapshot.Entries {
		if inode == 1 {
			continue
		}
		if children[entry.Parent] == nil {
			children[entry.Parent] = make(map[string]uint64)
		}
		children[entry.Parent][entry.Name] = inode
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
	data := make([]byte, 0, 128)
	data = appendUvarint(data, entry.Inode)
	data = appendUvarint(data, entry.Parent)
	data = appendUvarint(data, uint64(entry.Kind))
	data = appendUvarint(data, uint64(entry.Mode))
	data = appendUvarint(data, uint64(entry.UID))
	data = appendUvarint(data, uint64(entry.GID))
	data = appendUvarint(data, uint64(entry.Size))
	modTime := int64(0)
	if !entry.ModTime.IsZero() {
		modTime = entry.ModTime.UnixNano()
	}
	data = appendUvarint(data, uint64(modTime))
	data = appendString(data, entry.Name)
	data = appendUvarint(data, uint64(len(entry.Chunks)))
	for _, ref := range entry.Chunks {
		data = appendString(data, ref.Hash)
		data = appendUvarint(data, uint64(ref.RawSize))
		data = appendUvarint(data, uint64(ref.StoredSize))
		data = appendString(data, ref.Codec)
		data = appendString(data, ref.ContentType)
		data = appendString(data, ref.Manifest)
	}
	return data, nil
}

func encodeEntryMetadata(entry Entry) ([]byte, error) {
	if err := validateEntryData(entry); err != nil {
		return nil, err
	}
	entry.Chunks = nil
	return encodeEntry(entry)
}

func encodeChunkRef(ref chunk.Ref) ([]byte, error) {
	data := make([]byte, 0, 96)
	data = appendString(data, ref.Hash)
	data = appendUvarint(data, uint64(ref.RawSize))
	data = appendUvarint(data, uint64(ref.StoredSize))
	data = appendString(data, ref.Codec)
	data = appendString(data, ref.ContentType)
	data = appendString(data, ref.Manifest)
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
	if kind < uint64(KindDirectory) || kind > uint64(KindFIFO) {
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
	modTime, err := read()
	if err != nil {
		return Entry{}, err
	}
	if int64(modTime) != 0 {
		entry.ModTime = time.Unix(0, int64(modTime)).UTC()
	}
	if entry.Name, err = readString(); err != nil {
		return Entry{}, err
	}
	chunkCount, err := read()
	if err != nil || chunkCount > uint64(len(data)-offset)/6 {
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
		entry.Chunks = append(entry.Chunks, ref)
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
