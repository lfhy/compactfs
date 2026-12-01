package meta

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"path"
	"strings"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
)

const (
	historyBucket         = "history_versions"
	historyInodeBucket    = "history_inodes"
	historyPathBucket     = "history_paths"
	historyTreeBucket     = "history_subtrees"
	historyStateBucket    = "history_state"
	restoreOriginsBucket  = "restore_origins"
	historyMagic          = "CPFSHV07"
	historyJournalBucket  = "history_journal"
	MaxHistoryRecordBytes = 64 << 20
	// A page may return fewer than Limit records to bound manifest memory.
	// One larger record is returned alone so callers can always advance.
	MaxHistoryPageBytes = 8 << 20
)

var ErrHistoryCapacity = errors.New("history metadata limit cannot retain this operation")

// HistoryRetention bounds retained version records, not physical backend data.
// Zero fields select 64 versions per inode, seven days, and 256 MiB of records.
// Expiration runs on append or explicit PruneHistory, not on reads.
type HistoryRetention struct {
	MaxVersions int
	MaxAge      time.Duration
	MaxBytes    int64
}

func (r HistoryRetention) Normalize() (HistoryRetention, error) {
	if r.MaxVersions < 0 || r.MaxAge < 0 || r.MaxBytes < 0 {
		return r, errors.New("history retention must not be negative")
	}
	if r.MaxVersions == 0 {
		r.MaxVersions = 64
	}
	if r.MaxAge == 0 {
		r.MaxAge = 7 * 24 * time.Hour
	}
	if r.MaxBytes == 0 {
		r.MaxBytes = 256 << 20
	}
	return r, nil
}

// HistoryVersion is an immutable PRE-operation image, or an explicit checkpoint.
// Entry and Patches only refer to immutable backend objects. Patches replay
// writes over Entry.Chunks in order; Entry attributes describe the saved image.
type HistoryVersion struct {
	ID        uint64
	Time      time.Time
	Operation string
	Label     string
	Path      string
	Offset    int64
	Length    int64
	Entry     Entry
	Patches   []HistoryPatch
}

// HistoryPatch overlays a byte range from a packed immutable data object.
// Keeping ranges avoids re-encoding the entire window for each small write.
type HistoryPatch struct {
	Offset     int64
	DataOffset int64
	Length     int64
	Ref        chunk.Ref
}

// References includes base windows and packed delta objects, for backup/GC.
func (v HistoryVersion) References() []chunk.Ref {
	refs := append([]chunk.Ref(nil), v.Entry.Chunks...)
	for _, p := range v.Patches {
		refs = append(refs, p.Ref)
	}
	return refs
}

func (v HistoryVersion) MarshalBinary() ([]byte, error) { return encodeHistory(v) }
func (v *HistoryVersion) UnmarshalBinary(data []byte) error {
	decoded, err := decodeHistory(data)
	if err == nil {
		*v = decoded
	}
	return err
}

// HistoryQuery returns an ascending, bounded page strictly after After.
// Path refers to the saved absolute path, including names no longer present.
type HistoryQuery struct {
	Inode uint64
	Path  string
	After uint64
	Limit int
	// Recursive includes Path and all saved descendant paths, even after unlink.
	Recursive bool
}

type HistoryStats struct {
	LastID        uint64
	Versions      uint64
	MetadataBytes int64
}

func historyState(tx ReadTx) (HistoryStats, error) {
	data, err := tx.Get([]byte(historyStateBucket), []byte("counters"))
	if errors.Is(err, ErrNotFound) {
		return HistoryStats{}, nil
	}
	if err != nil {
		return HistoryStats{}, err
	}
	if len(data) != 24 || binary.BigEndian.Uint64(data[16:]) > math.MaxInt64 {
		return HistoryStats{}, errors.New("invalid history counters")
	}
	return HistoryStats{binary.BigEndian.Uint64(data), binary.BigEndian.Uint64(data[8:]), int64(binary.BigEndian.Uint64(data[16:]))}, nil
}

func putHistoryState(tx Tx, s HistoryStats) error {
	data := make([]byte, 24)
	binary.BigEndian.PutUint64(data, s.LastID)
	binary.BigEndian.PutUint64(data[8:], s.Versions)
	binary.BigEndian.PutUint64(data[16:], uint64(s.MetadataBytes))
	return tx.Put([]byte(historyStateBucket), []byte("counters"), data)
}

func (s *EngineStore) HistoryStats(ctx context.Context) (result HistoryStats, err error) {
	err = s.Engine.View(ctx, func(tx ReadTx) error { result, err = historyState(tx); return err })
	return
}

func historyPathPrefix(p string) []byte { sum := sha256.Sum256([]byte(p)); return sum[:] }

// Each saved path is indexed under itself and its ancestors. Root queries use
// historyBucket directly. This keeps ID pagination local to the requested tree
// without scanning unrelated records or loading a full directory into memory.
func historyAncestors(p string, visit func([]byte) error) error {
	for p != "/" {
		if err := visit(historyPathPrefix(p)); err != nil {
			return err
		}
		p = path.Dir(p)
	}
	return nil
}

func requireHistoryTreeIndex(tx ReadTx, state HistoryStats) error {
	if state.Versions == 0 {
		return nil
	}
	version, err := tx.Get([]byte(historyStateBucket), []byte("tree_index"))
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	if err != nil || !bytes.Equal(version, []byte{1}) {
		return errors.New("history subtree index missing or unsupported; use a new development volume")
	}
	return nil
}

func historyIndexKey(prefix []byte, id uint64) []byte {
	return append(append([]byte(nil), prefix...), inodeKey(id)...)
}

// historyRange supports native Seek in both production engines and a bounded
// fallback for test/custom engines. It never retains transaction-owned slices.
func historyRange(tx ReadTx, bucket string, prefix, after []byte, visit func([]byte, []byte) (bool, error)) error {
	if ranged, ok := tx.(RangeReadTx); ok {
		return ranged.Range([]byte(bucket), prefix, after, visit)
	}
	stop := errors.New("history page complete")
	err := tx.ForEach([]byte(bucket), prefix, func(k, v []byte) error {
		if len(after) > 0 && bytes.Compare(k, after) <= 0 {
			return nil
		}
		more, err := visit(k, v)
		if err != nil {
			return err
		}
		if !more {
			return stop
		}
		return nil
	})
	if errors.Is(err, stop) {
		return nil
	}
	return err
}

// RecordHistory durably appends a group before its destructive mutation.
// The group and retention/index updates are one transaction. A failure prevents
// the caller from proceeding; recorded attempts may outlive a failed mutation.
func (s *EngineStore) RecordHistory(ctx context.Context, versions []HistoryVersion, retention HistoryRetention) ([]HistoryVersion, error) {
	return s.recordHistory(ctx, versions, retention, nil)
}

// HistoryJournalCommitted tests the last atomically applied local journal.
// Only one journal/owner may consume this store; the marker has bounded size.
func (s *EngineStore) HistoryJournalCommitted(ctx context.Context, epoch [16]byte) (bool, error) {
	var committed bool
	err := s.Engine.View(ctx, func(tx ReadTx) error {
		data, err := tx.Get([]byte(historyJournalBucket), []byte("epoch"))
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if len(data) != 16 {
			return errors.New("invalid history journal epoch")
		}
		committed = bytes.Equal(data, epoch[:])
		return nil
	})
	return committed, err
}

// ActiveHistoryJournal prevents opening a volume without its unconsumed log.
func (s *EngineStore) ActiveHistoryJournal(ctx context.Context) (epoch [16]byte, found bool, err error) {
	err = s.Engine.View(ctx, func(tx ReadTx) error {
		data, err := tx.Get([]byte(historyJournalBucket), []byte("active"))
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if len(data) != 16 {
			return errors.New("invalid active history journal")
		}
		copy(epoch[:], data)
		found = true
		return nil
	})
	return
}

// BeginHistoryJournal commits the epoch after namespace creation and before
// the first append. Like ordinary buffered writes it does not add an fsync;
// the core's local/backend sync must synchronize both metadata and the log.
func (s *EngineStore) BeginHistoryJournal(ctx context.Context, epoch [16]byte) error {
	err := s.Engine.Update(ctx, func(tx Tx) error {
		previous, err := tx.Get([]byte(historyJournalBucket), []byte("active"))
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		if len(previous) != 0 && !bytes.Equal(previous, epoch[:]) {
			return errors.New("another history journal is active")
		}
		return tx.Put([]byte(historyJournalBucket), []byte("active"), epoch[:])
	})
	if err != nil {
		return err
	}
	return nil
}

// RecordHistoryJournal commits a sealed epoch's versions and marker together.
// Retrying the same epoch never records duplicate versions.
func (s *EngineStore) RecordHistoryJournal(ctx context.Context, epoch [16]byte, versions []HistoryVersion, retention HistoryRetention) error {
	_, err := s.recordHistory(ctx, versions, retention, &epoch)
	return err
}

func (s *EngineStore) recordHistory(ctx context.Context, versions []HistoryVersion, retention HistoryRetention, epoch *[16]byte) ([]HistoryVersion, error) {
	r, err := retention.Normalize()
	if err != nil {
		return nil, err
	}
	if len(versions) == 0 && epoch == nil {
		return nil, nil
	}
	input := make([]HistoryVersion, len(versions))
	for i, v := range versions {
		input[i] = v
		input[i].Entry = cloneEntry(v.Entry)
		input[i].Entry.Nlink = 0 // path images do not encode live link topology
		input[i].Patches = append([]HistoryPatch(nil), v.Patches...)
	}
	var result []HistoryVersion
	err = s.Engine.Update(ctx, func(tx Tx) error {
		if epoch != nil {
			previous, err := tx.Get([]byte(historyJournalBucket), []byte("epoch"))
			if err != nil && !errors.Is(err, ErrNotFound) {
				return err
			}
			if bytes.Equal(previous, epoch[:]) {
				result = nil
				return nil
			}
		}
		state, err := historyState(tx)
		if err != nil {
			return err
		}
		if err := requireHistoryTreeIndex(tx, state); err != nil {
			return err
		}
		if err := tx.Put([]byte(historyStateBucket), []byte("tree_index"), []byte{1}); err != nil {
			return err
		}
		result = make([]HistoryVersion, len(input)) // callbacks may be retried
		first := state.LastID + 1
		if first == 0 || uint64(len(input)) > math.MaxUint64-state.LastID {
			return errors.New("history ID exhausted")
		}
		for i, v := range input {
			v.ID = first + uint64(i)
			if v.Time.IsZero() {
				v.Time = time.Now().UTC()
			}
			data, err := encodeHistory(v)
			if err != nil {
				return err
			}
			if err := tx.Put([]byte(historyBucket), inodeKey(v.ID), data); err != nil {
				return err
			}
			if err := tx.Put([]byte(historyInodeBucket), historyIndexKey(inodeKey(v.Entry.Inode), v.ID), inodeKey(v.ID)); err != nil {
				return err
			}
			if err := tx.Put([]byte(historyPathBucket), historyIndexKey(historyPathPrefix(v.Path), v.ID), inodeKey(v.ID)); err != nil {
				return err
			}
			if err := historyAncestors(v.Path, func(prefix []byte) error {
				return tx.Put([]byte(historyTreeBucket), historyIndexKey(prefix, v.ID), inodeKey(v.ID))
			}); err != nil {
				return err
			}
			state.LastID, state.Versions, state.MetadataBytes = v.ID, state.Versions+1, state.MetadataBytes+int64(len(data))
			result[i] = v
		}
		pruned := make(map[uint64]bool)
		for _, v := range result {
			if pruned[v.Entry.Inode] {
				continue
			}
			pruned[v.Entry.Inode] = true
			var ids []uint64
			if err := historyRange(tx, historyInodeBucket, inodeKey(v.Entry.Inode), nil, func(_, value []byte) (bool, error) {
				if len(value) != 8 {
					return false, errors.New("invalid history inode index")
				}
				ids = append(ids, binary.BigEndian.Uint64(value))
				return true, nil
			}); err != nil {
				return err
			}
			for _, id := range ids[:max(0, len(ids)-r.MaxVersions)] {
				if id >= first {
					return ErrHistoryCapacity
				}
				if err := deleteHistory(tx, id, &state); err != nil {
					return err
				}
			}
		}
		if err := pruneHistory(tx, &state, r, first); err != nil {
			return err
		}
		if epoch != nil {
			if err := tx.Put([]byte(historyJournalBucket), []byte("epoch"), epoch[:]); err != nil {
				return err
			}
			if err := tx.Delete([]byte(historyJournalBucket), []byte("active")); err != nil {
				return err
			}
		}
		return putHistoryState(tx, state)
	})
	if err != nil {
		return nil, err
	}
	if syncer, ok := s.Engine.(Syncer); ok {
		if err := syncer.Sync(ctx); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func deleteHistory(tx Tx, id uint64, state *HistoryStats) error {
	data, err := tx.Get([]byte(historyBucket), inodeKey(id))
	if err != nil {
		return err
	}
	v, err := decodeHistory(data)
	if err != nil {
		return err
	}
	if state.Versions == 0 || state.MetadataBytes < int64(len(data)) {
		return errors.New("invalid history accounting")
	}
	if err := tx.Delete([]byte(historyBucket), inodeKey(id)); err != nil {
		return err
	}
	if err := tx.Delete([]byte(historyInodeBucket), historyIndexKey(inodeKey(v.Entry.Inode), id)); err != nil {
		return err
	}
	if err := tx.Delete([]byte(historyPathBucket), historyIndexKey(historyPathPrefix(v.Path), id)); err != nil {
		return err
	}
	if err := historyAncestors(v.Path, func(prefix []byte) error {
		return tx.Delete([]byte(historyTreeBucket), historyIndexKey(prefix, id))
	}); err != nil {
		return err
	}
	state.Versions--
	state.MetadataBytes -= int64(len(data))
	return nil
}

func pruneHistory(tx Tx, state *HistoryStats, r HistoryRetention, protectFrom uint64) error {
	cutoff := time.Now().Add(-r.MaxAge)
	// Collect a bounded page before deleting: mutating an iterator's current
	// key is not portable across bbolt and Pebble indexed batches.
	for {
		var ids []uint64
		remaining := state.MetadataBytes
		err := historyRange(tx, historyBucket, nil, nil, func(key, data []byte) (bool, error) {
			v, err := decodeHistory(data)
			if err != nil {
				return false, err
			}
			if len(key) != 8 || binary.BigEndian.Uint64(key) != v.ID {
				return false, errors.New("invalid history record key")
			}
			if (protectFrom != 0 && v.ID >= protectFrom) || (!v.Time.Before(cutoff) && remaining <= r.MaxBytes) {
				return false, nil
			}
			ids = append(ids, v.ID)
			remaining -= int64(len(data))
			return len(ids) < 128, nil
		})
		if err != nil {
			return err
		}
		if len(ids) == 0 {
			break
		}
		for _, id := range ids {
			if err := deleteHistory(tx, id, state); err != nil {
				return err
			}
		}
	}
	if state.MetadataBytes > r.MaxBytes {
		return ErrHistoryCapacity
	}
	return nil
}

// PruneHistory expires old records and enforces global metadata capacity.
// Per-inode limits are applied as each inode is recorded. It never deletes
// shared backend chunks; backend garbage collection is a separate concern.
func (s *EngineStore) PruneHistory(ctx context.Context, retention HistoryRetention) (removed uint64, err error) {
	r, err := retention.Normalize()
	if err != nil {
		return 0, err
	}
	err = s.Engine.Update(ctx, func(tx Tx) error {
		state, err := historyState(tx)
		if err != nil {
			return err
		}
		before := state.Versions
		if err := pruneHistory(tx, &state, r, 0); err != nil {
			return err
		}
		removed = before - state.Versions
		return putHistoryState(tx, state)
	})
	if err == nil {
		if syncer, ok := s.Engine.(Syncer); ok {
			err = syncer.Sync(ctx)
		}
	}
	return
}

func (s *EngineStore) HistoryVersion(ctx context.Context, id uint64) (version HistoryVersion, err error) {
	err = s.Engine.View(ctx, func(tx ReadTx) error {
		data, e := tx.Get([]byte(historyBucket), inodeKey(id))
		if e != nil {
			return e
		}
		version, e = decodeHistory(data)
		if e == nil && version.ID != id {
			e = errors.New("invalid history record ID")
		}
		return e
	})
	return
}

func (s *EngineStore) ListHistory(ctx context.Context, q HistoryQuery) (result []HistoryVersion, err error) {
	if q.Limit == 0 {
		q.Limit = 100
	}
	if q.Limit < 1 || q.Limit > 4096 {
		return nil, errors.New("history page limit must be 1..4096")
	}
	if q.Path != "" && (q.Path != path.Clean(q.Path) || !strings.HasPrefix(q.Path, "/")) {
		return nil, errors.New("history path must be absolute and clean")
	}
	err = s.Engine.View(ctx, func(tx ReadTx) error {
		if q.Recursive && q.Path != "" {
			state, err := historyState(tx)
			if err != nil {
				return err
			}
			if err := requireHistoryTreeIndex(tx, state); err != nil {
				return err
			}
		}
		bucket := historyBucket
		var prefix, after []byte
		if q.Inode != 0 {
			bucket = historyInodeBucket
			prefix = inodeKey(q.Inode)
		} else if q.Path != "" && !(q.Recursive && q.Path == "/") {
			bucket = historyPathBucket
			if q.Recursive {
				bucket = historyTreeBucket
			}
			prefix = historyPathPrefix(q.Path)
		}
		if q.After > 0 {
			after = historyIndexKey(prefix, q.After)
		}
		pageBytes := 0
		return historyRange(tx, bucket, prefix, after, func(key, data []byte) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if bucket != historyBucket {
				if len(data) != 8 {
					return false, errors.New("invalid history index")
				}
				var e error
				data, e = tx.Get([]byte(historyBucket), data)
				if e != nil {
					return false, e
				}
			}
			if len(result) > 0 && pageBytes+len(data) > MaxHistoryPageBytes {
				return false, nil
			}
			v, e := decodeHistory(data)
			if e != nil {
				return false, e
			}
			if len(key) != len(prefix)+8 || binary.BigEndian.Uint64(key[len(prefix):]) != v.ID {
				return false, errors.New("invalid history index ID")
			}
			matchesPath := q.Path == "" || v.Path == q.Path || (q.Recursive && (q.Path == "/" || strings.HasPrefix(v.Path, q.Path+"/")))
			if matchesPath && (q.Inode == 0 || v.Entry.Inode == q.Inode) {
				result = append(result, v)
				pageBytes += len(data)
			}
			return len(result) < q.Limit, nil
		})
	})
	return
}

func validateHistory(v HistoryVersion) error {
	if v.ID == 0 || v.Time.IsZero() || v.Operation == "" || len(v.Operation) > 64 || len(v.Label) > 4096 || len(v.Path) > 1<<20 || v.Path != path.Clean(v.Path) || !strings.HasPrefix(v.Path, "/") || v.Offset < 0 || v.Length < 0 {
		return errors.New("invalid history header")
	}
	e := v.Entry
	if e.Inode <= 1 || e.Parent == 0 || e.Size < 0 || path.Base(v.Path) != e.Name {
		return errors.New("invalid history entry")
	}
	if err := validateName(e.Name); err != nil {
		return err
	}
	if err := validateEntryData(e); err != nil {
		return err
	}
	if e.Kind != KindFile && ((e.Kind != KindSymlink && e.Size != 0) || len(e.Chunks) > 0 || len(v.Patches) > 0) {
		return errors.New("non-file history cannot contain file data")
	}
	for _, patch := range v.Patches {
		if patch.Offset < 0 || patch.Offset > e.Size || patch.Length <= 0 || patch.Length > e.Size-patch.Offset || patch.DataOffset < 0 || patch.DataOffset > patch.Ref.RawSize || patch.Length > patch.Ref.RawSize-patch.DataOffset {
			return errors.New("invalid history patch range")
		}
	}
	for _, ref := range e.Chunks {
		if err := validateHistoryRef(ref); err != nil {
			return err
		}
	}
	for _, patch := range v.Patches {
		if err := validateHistoryRef(patch.Ref); err != nil {
			return err
		}
	}
	return nil
}

func validateHistoryRef(ref chunk.Ref) error {
	if err := chunk.ValidateLocation(ref); err != nil {
		return err
	}
	if ref.Hash == "" {
		if ref != (chunk.Ref{}) {
			return errors.New("invalid history sparse reference")
		}
		return nil
	}
	if err := chunk.ValidateHash(ref.Hash); err != nil {
		return err
	}
	if ref.RawSize <= 0 || ref.StoredSize < 0 || ref.Codec == chunk.StagedCodec {
		return errors.New("history requires immutable backend chunks")
	}
	if _, ok := chunk.LookupCodec(ref.Codec); !ok {
		return fmt.Errorf("unknown history codec %q", ref.Codec)
	}
	if ref.Codec != chunk.CDCCodec {
		if ref.Manifest != "" {
			return errors.New("leaf chunk has a CDC manifest")
		}
		return nil
	}
	leaves, err := chunk.LeafRefs(ref)
	if err != nil {
		return err
	}
	for _, leaf := range leaves {
		if err := chunk.ValidateHash(leaf.Hash); err != nil {
			return err
		}
		if leaf.Codec == chunk.StagedCodec {
			return errors.New("staged history leaf")
		}
	}
	return nil
}

func encodeHistory(v HistoryVersion) ([]byte, error) {
	if err := validateHistory(v); err != nil {
		return nil, err
	}
	entry, err := encodeEntry(v.Entry)
	if err != nil {
		return nil, err
	}
	capacity := 128 + len(entry) + len(v.Operation) + len(v.Label) + len(v.Path)
	for _, patch := range v.Patches {
		capacity += 96 + len(patch.Ref.Manifest) + len(patch.Ref.ContentType) + len(patch.Ref.DataVolumeID) + len(patch.Ref.EncodedHash)
	}
	capacity = min(capacity, MaxHistoryRecordBytes)
	data := append(make([]byte, 0, capacity), historyMagic...)
	data = append(data, inodeKey(v.ID)...)
	data = append(data, inodeKey(uint64(v.Time.UnixNano()))...)
	data = appendUvarint(data, uint64(v.Offset))
	data = appendUvarint(data, uint64(v.Length))
	for _, value := range []string{v.Operation, v.Label, v.Path} {
		data = appendString(data, value)
	}
	data = appendUvarint(data, uint64(len(entry)))
	data = append(data, entry...)
	data = appendUvarint(data, uint64(len(v.Patches)))
	for _, patch := range v.Patches {
		ref, err := encodeChunkRef(patch.Ref)
		if err != nil {
			return nil, err
		}
		data = appendUvarint(data, uint64(patch.Offset))
		data = appendUvarint(data, uint64(patch.DataOffset))
		data = appendUvarint(data, uint64(patch.Length))
		data = appendString(data, string(ref))
	}
	if len(data) > MaxHistoryRecordBytes-sha256.Size {
		return nil, ErrHistoryCapacity
	}
	sum := sha256.Sum256(data)
	return append(data, sum[:]...), nil
}

func decodeHistory(data []byte) (HistoryVersion, error) {
	var v HistoryVersion
	if len(data) < 24+sha256.Size || len(data) > MaxHistoryRecordBytes || string(data[:8]) != historyMagic {
		return v, errors.New("invalid history record")
	}
	sum := sha256.Sum256(data[:len(data)-sha256.Size])
	if !bytes.Equal(sum[:], data[len(data)-sha256.Size:]) {
		return v, errors.New("history checksum mismatch")
	}
	data = data[:len(data)-sha256.Size]
	v.ID = binary.BigEndian.Uint64(data[8:])
	v.Time = time.Unix(0, int64(binary.BigEndian.Uint64(data[16:]))).UTC()
	data = data[24:]
	read := func() (uint64, error) {
		n, size := binary.Uvarint(data)
		if size <= 0 {
			return 0, errors.New("invalid history varint")
		}
		data = data[size:]
		return n, nil
	}
	off, err := read()
	if err != nil {
		return v, err
	}
	length, err := read()
	if err != nil || off > math.MaxInt64 || length > math.MaxInt64 {
		return v, errors.New("invalid history range")
	}
	v.Offset, v.Length = int64(off), int64(length)
	var fields [3]string
	for i := range fields {
		n, e := read()
		if e != nil || n > uint64(len(data)) {
			return v, errors.New("invalid history string")
		}
		fields[i] = string(data[:int(n)])
		data = data[int(n):]
	}
	v.Operation, v.Label, v.Path = fields[0], fields[1], fields[2]
	entryLength, err := read()
	if err != nil || entryLength > uint64(len(data)) {
		return v, errors.New("invalid history entry length")
	}
	v.Entry, err = decodeEntry(data[:int(entryLength)])
	if err != nil {
		return v, err
	}
	data = data[int(entryLength):]
	count, err := read()
	if err != nil || count > uint64(len(data))/5 {
		return v, errors.New("invalid history patch count")
	}
	if count != 0 {
		v.Patches = make([]HistoryPatch, 0, int(count))
	}
	for i := uint64(0); i < count; i++ {
		offset, err := read()
		if err != nil || offset > math.MaxInt64 {
			return v, errors.New("invalid history patch offset")
		}
		within, err := read()
		if err != nil || within > math.MaxInt64 {
			return v, errors.New("invalid history data offset")
		}
		length, err := read()
		if err != nil || length > math.MaxInt64 {
			return v, errors.New("invalid history patch length")
		}
		n, err := read()
		if err != nil || n > uint64(len(data)) {
			return v, errors.New("invalid history patch reference")
		}
		ref, err := decodeChunkRef(data[:int(n)])
		if err != nil {
			return v, err
		}
		data = data[int(n):]
		v.Patches = append(v.Patches, HistoryPatch{int64(offset), int64(within), int64(length), ref})
	}
	if len(data) != 0 {
		return v, errors.New("trailing history bytes")
	}
	return v, validateHistory(v)
}

// WalkHistory validates counters and indexes while streaming retained records.
// Backups and future reference collectors must include every returned entry.
func (s *EngineStore) WalkHistory(ctx context.Context, visit func(HistoryVersion) error) error {
	return s.Engine.View(ctx, func(tx ReadTx) error {
		state, err := historyState(tx)
		if err != nil {
			return err
		}
		if err := requireHistoryTreeIndex(tx, state); err != nil {
			return err
		}
		var count uint64
		var treeCount uint64
		var size int64
		err = tx.ForEach([]byte(historyBucket), nil, func(key, data []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			v, err := decodeHistory(data)
			if err != nil {
				return err
			}
			if len(key) != 8 || binary.BigEndian.Uint64(key) != v.ID || v.ID > state.LastID {
				return errors.New("invalid history key/high water mark")
			}
			for bucket, prefix := range map[string][]byte{historyInodeBucket: inodeKey(v.Entry.Inode), historyPathBucket: historyPathPrefix(v.Path)} {
				id, e := tx.Get([]byte(bucket), historyIndexKey(prefix, v.ID))
				if e != nil {
					return e
				}
				if !bytes.Equal(id, key) {
					return errors.New("invalid history index")
				}
			}
			if err := historyAncestors(v.Path, func(prefix []byte) error {
				id, err := tx.Get([]byte(historyTreeBucket), historyIndexKey(prefix, v.ID))
				if err != nil {
					return err
				}
				if !bytes.Equal(id, key) {
					return errors.New("invalid history subtree index")
				}
				treeCount++
				return nil
			}); err != nil {
				return err
			}
			count++
			size += int64(len(data))
			if visit != nil {
				return visit(v)
			}
			return nil
		})
		if err != nil {
			return err
		}
		if count != state.Versions || size != state.MetadataBytes {
			return errors.New("history counters do not match records")
		}
		for _, bucket := range []string{historyInodeBucket, historyPathBucket} {
			var n uint64
			if err := tx.ForEach([]byte(bucket), nil, func(_, _ []byte) error { n++; return nil }); err != nil {
				return err
			}
			if n != count {
				return errors.New("history index count mismatch")
			}
		}
		var actualTreeCount uint64
		if err := tx.ForEach([]byte(historyTreeBucket), nil, func(_, _ []byte) error { actualTreeCount++; return nil }); err != nil {
			return err
		}
		if actualTreeCount != treeCount {
			return errors.New("history subtree index count mismatch")
		}
		return nil
	})
}

// Path returns the current absolute namespace path without copying manifests.
func (n *Namespace) Path(inode uint64) (string, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.pathLocked(inode)
}

func (n *Namespace) pathLocked(inode uint64) (string, error) {
	if oldPath := n.snapshot.Orphans[inode]; oldPath != "" {
		return oldPath, nil
	}
	var names []string
	for inode != 1 {
		e, ok := n.snapshot.Entries[inode]
		if !ok {
			return "", ErrNotFound
		}
		names = append(names, e.Name)
		inode = e.Parent
		if len(names) > len(n.snapshot.Entries) {
			return "", ErrInvalidMove
		}
	}
	for i, j := 0, len(names)-1; i < j; i, j = i+1, j-1 {
		names[i], names[j] = names[j], names[i]
	}
	return "/" + strings.Join(names, "/"), nil
}

// RestoreEntry atomically publishes a complete image under a fresh inode.
// Existing handles cannot write through the restored inode. The caller must
// quiesce exports before replacement and account for the returned displaced file.
func (n *Namespace) RestoreEntry(ctx context.Context, source Entry, parent uint64, name string, replace bool) (restored, displaced Entry, err error) {
	if err = validateName(name); err != nil {
		return
	}
	if err = validateEntryData(source); err != nil {
		return
	}
	if err = validateXattrs(source.Xattrs); err != nil {
		return
	}
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	if recoveryErr := n.recoveryErrLocked(); recoveryErr != nil {
		err = recoveryErr
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	dir, ok := n.snapshot.Entries[parent]
	if !ok || n.snapshot.Orphans[parent] != "" {
		err = ErrNotFound
		return
	}
	if dir.Kind != KindDirectory {
		err = ErrNotDirectory
		return
	}
	stamp := n.NewWriteStamp()
	dir.ModTime, dir.ChangeTime = stamp.ModTime, stamp.ChangeTime
	var deletes []uint64
	var target Entry
	puts := []Entry{dir}
	previous := make(map[uint64][]chunk.Ref)
	if id, ok := n.children[parent][name]; ok {
		if !replace {
			err = ErrExists
			return
		}
		target = n.snapshot.Entries[id]
		if target.Kind == KindDirectory && source.Kind != KindDirectory {
			err = ErrIsDirectory
			return
		}
		if target.Kind != KindDirectory && source.Kind == KindDirectory {
			err = ErrNotDirectory
			return
		}
		if len(n.children[id]) != 0 {
			err = ErrNotEmpty
			return
		}
		previous[id] = target.Chunks
		target.ChangeTime = stamp.ChangeTime
		if len(n.links[id]) == 1 {
			deletes = []uint64{id}
			displaced = cloneEntry(target)
			displaced.Nlink = 0
		} else {
			target = n.remainingCanonicalLocked(target, Dentry{Parent: parent, Name: name, Inode: id})
			puts = append(puts, target)
		}
	}
	restored = cloneEntry(source)
	restored.Inode = n.snapshot.NextInode
	restored.Parent, restored.Name = parent, name
	restored.Nlink = 0
	restored.ChangeTime = stamp.ChangeTime
	puts = append(puts, restored)
	previous[restored.Inode] = nil
	previous[parent] = nil
	newInode := restored.Inode
	restoredXattrs := restored.Xattrs // callback owns this immutable image
	if err = n.acceptPreparedLocked(func() error {
		// RestoreOrigin may wait for the queue barrier and a native read. Its
		// provenance lookup must not hold the RAM lock either.
		origin, originErr := n.store.RestoreOrigin(ctx, source.Inode)
		if originErr != nil {
			return originErr
		}
		return n.store.applyExtra(ctx, puts, deletes, restored.Inode+1, previous, func(tx Tx) error {
			if err := putXattrs(tx, newInode, restoredXattrs); err != nil {
				return err
			}
			if err := tx.Put([]byte(restoreOriginsBucket), inodeKey(newInode), inodeKey(origin)); err != nil {
				return err
			}
			return tx.Put([]byte(dentriesBucket), dentryKey(parent, name), inodeKey(newInode))
		})
	}); err != nil {
		return Entry{}, Entry{}, err
	}
	n.snapshot.NextInode++
	n.publishDirectoryTimesLocked(parent, stamp)
	n.acceptTimesLocked(restored.Inode, stamp, true, true)
	if target.Inode != 0 {
		n.acceptTimesLocked(target.Inode, stamp, false, true)
		n.publishEntryLocked(target)
		n.removeDentryLocked(Dentry{Parent: parent, Name: name, Inode: target.Inode})
		if displaced.Inode != 0 {
			n.removeEntryLocked(displaced.Inode)
			delete(n.timeOrders, displaced.Inode)
			delete(n.children, displaced.Inode)
			delete(n.links, displaced.Inode)
		}
	}
	n.publishEntryLocked(restored)
	n.addDentryLocked(Dentry{Parent: parent, Name: name, Inode: restored.Inode})
	restored = n.snapshot.Entries[restored.Inode]
	n.recordChangeLocked(true, Dentry{Parent: parent, Name: name}, Dentry{}, parent, restored.Inode, target.Inode)
	return cloneEntry(restored), cloneEntry(displaced), nil
}

// RestoreOrigin returns an inode's original identity for immutable,
// inode-bound extension records (for example a block volume's geometry).
// Restoration records a flattened origin in the same namespace transaction.
// This is provenance only: it must never redirect live file I/O to an old inode.
func (s *EngineStore) RestoreOrigin(ctx context.Context, inode uint64) (origin uint64, err error) {
	origin = inode
	if b, ok := s.Engine.(Barrier); ok {
		if err := b.Barrier(ctx); err != nil {
			return 0, err
		}
	}
	err = s.Engine.View(ctx, func(tx ReadTx) error {
		value, err := tx.Get([]byte(restoreOriginsBucket), inodeKey(inode))
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if len(value) != 8 || binary.BigEndian.Uint64(value) <= 1 {
			return errors.New("invalid restore origin")
		}
		origin = binary.BigEndian.Uint64(value)
		return nil
	})
	return
}
