package meta

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/lfhy/compactfs/fs/chunk"
)

// mutationSnapshotViewEngine borrows a frozen transaction only while capture or
// validation owns its enclosing View. Nested logical reads never reenter base.
type mutationSnapshotViewEngine struct{ tx ReadTx }

func (e mutationSnapshotViewEngine) View(ctx context.Context, fn func(ReadTx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return fn(e.tx)
}
func (mutationSnapshotViewEngine) Update(context.Context, func(Tx) error) error {
	return errors.New("snapshot validation is read only")
}
func (mutationSnapshotViewEngine) Close() error { return nil }

func validateMutationSnapshotEngine(ctx context.Context, base Engine, l MutationSnapshotLimits) error {
	return base.View(ctx, func(tx ReadTx) error {
		buckets, err := mutationSnapshotBuckets(tx, l)
		if err != nil {
			return err
		}
		return validateMutationSnapshotView(ctx, tx, buckets, l)
	})
}

func validateMutationSnapshotView(ctx context.Context, tx ReadTx, buckets [][]byte, l MutationSnapshotLimits) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var count, size uint64
	for _, bucket := range buckets {
		if mutationSnapshotControlBucket(bucket) {
			continue
		}
		if err := tx.ForEach(bucket, nil, func(key, value []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := mutationSnapshotRecordSize(bucket, key, value, l); err != nil {
				return err
			}
			if count >= l.MaxRecords {
				return fmt.Errorf("%w: snapshot record limit", ErrMutationSnapshot)
			}
			count++
			n := uint64(13 + len(bucket) + len(key) + len(value))
			if n > uint64(l.MaxBytes)-size {
				return fmt.Errorf("%w: snapshot byte limit", ErrMutationSnapshot)
			}
			size += n
			return nil
		}); err != nil {
			return err
		}
	}
	names, err := readNamespacesTx(tx)
	if err != nil {
		return errors.Join(ErrMutationSnapshot, err)
	}
	ids := make(map[string]bool, len(names))
	for _, id := range names {
		ids[id] = true
	}
	for _, bucket := range buckets {
		if !bytes.HasPrefix(bucket, []byte("\x00compactfs-scope-")) {
			continue
		}
		if !bytes.HasPrefix(bucket, scopeBucketPrefix) {
			return fmt.Errorf("%w: unsupported namespace scope", ErrMutationSnapshot)
		}
		tail := bucket[len(scopeBucketPrefix):]
		if len(tail) < 2 {
			return fmt.Errorf("%w: malformed namespace scope", ErrMutationSnapshot)
		}
		n := int(binary.BigEndian.Uint16(tail))
		if n == 0 || len(tail) <= 2+n || !ids[string(tail[2:2+n])] {
			return fmt.Errorf("%w: scope absent from catalog", ErrMutationSnapshot)
		}
	}
	base := mutationSnapshotViewEngine{tx}
	var slots uint64
	for id := range ids {
		scoped, err := Scope(base, id)
		if err != nil {
			return errors.Join(ErrMutationSnapshot, err)
		}
		if err := validateMutationSnapshotNamespace(ctx, scoped, l, &slots); err != nil {
			return errors.Join(ErrMutationSnapshot, fmt.Errorf("namespace %q: %w", id, err))
		}
	}
	return nil
}

func validateMutationSnapshotNamespace(ctx context.Context, engine Engine, l MutationSnapshotLimits, slots *uint64) error {
	initialized := false
	if err := engine.View(ctx, func(tx ReadTx) error {
		_, err := tx.Get([]byte(stateBucket), []byte(stateVersion))
		if errors.Is(err, ErrNotFound) {
			// Catalog-only scopes are legitimate. Partial namespace state is
			// not: never turn a missing version marker into an empty volume.
			for _, bucket := range []string{stateBucket, entriesBucket, dentriesBucket, chunksBucket, orphansBucket, xattrsBucket, formatBucket, historyBucket, historyInodeBucket, historyPathBucket, historyTreeBucket, historyStateBucket, historyJournalBucket, restoreOriginsBucket} {
				if err := tx.ForEach([]byte(bucket), nil, func([]byte, []byte) error { return errors.New("uninitialized namespace has persistent state") }); err != nil {
					return err
				}
			}
			return nil
		}
		if err != nil {
			return err
		}
		initialized = true
		// EngineStore materializes sparse manifests. Bound decoded slots
		// before Load so a tiny malicious chunk key cannot force a huge
		// allocation independent of the stream's own byte/count limits.
		if err := tx.ForEach([]byte(entriesBucket), nil, func(_, value []byte) error {
			count, err := mutationSnapshotEntrySlots(value)
			if err != nil {
				return err
			}
			if count != 0 {
				return errors.New("noncanonical inline namespace chunks")
			}
			return nil
		}); err != nil {
			return err
		}
		high := map[uint64]uint64{}
		if err := tx.ForEach([]byte(chunksBucket), nil, func(key, _ []byte) error {
			inode, index, err := decodeChunkKey(key)
			if err != nil {
				return err
			}
			if index >= l.MaxRecords {
				return errors.New("snapshot manifest slot limit")
			}
			n := index + 1
			if n > high[inode] {
				delta := n - high[inode]
				if delta > l.MaxRecords-*slots {
					return errors.New("snapshot manifest slot limit")
				}
				*slots += delta
				high[inode] = n
			}
			return nil
		}); err != nil {
			return err
		}
		return tx.ForEach([]byte(historyBucket), nil, func(_, value []byte) error {
			n, err := mutationSnapshotHistorySlots(value)
			if err != nil {
				return err
			}
			if n > l.MaxRecords-*slots {
				return errors.New("snapshot history manifest slot limit")
			}
			*slots += n
			return nil
		})
	}); err != nil {
		return err
	}
	if !initialized {
		return nil
	}
	volume, found, err := ReadFormat(ctx, engine)
	if err != nil {
		return err
	}
	if !found {
		return ErrLegacyVolume
	}
	if err := volume.Validate(); err != nil {
		return err
	}
	store := &EngineStore{Engine: engine}
	snapshot, err := store.Load(ctx)
	if err != nil {
		return err
	}
	if err := snapshot.Validate(); err != nil {
		return err
	}
	if err := engine.View(ctx, func(tx ReadTx) error {
		id, err := tx.Get([]byte(stateBucket), []byte(stateVolumeID))
		if err != nil {
			return err
		}
		if !validVolumeID(string(id)) {
			return errors.New("invalid namespace volume ID")
		}
		return nil
	}); err != nil {
		return err
	}
	if _, active, err := store.ActiveHistoryJournal(ctx); err != nil {
		return err
	} else if active {
		return errors.New("snapshot has an unconsumed history journal")
	}
	checkRefs := func(entry Entry) error {
		if entry.Inode >= snapshot.NextInode {
			return errors.New("namespace/history inode exceeds allocator")
		}
		for _, ref := range entry.Chunks {
			if ref.Hash == "" {
				if ref != (chunk.Ref{}) {
					return errors.New("invalid sparse snapshot reference")
				}
				continue
			}
			if _, err := chunk.Key(ref.Hash); err != nil {
				return err
			}
			if ref.RawSize <= 0 || uint64(ref.RawSize) > volume.ChunkSize || ref.StoredSize < 0 {
				return errors.New("invalid snapshot chunk size")
			}
			if ref.Codec == chunk.StagedCodec {
				return errors.New("snapshot depends on local raw cache")
			}
			if _, ok := chunk.LookupCodec(ref.Codec); !ok {
				return fmt.Errorf("unknown snapshot codec %q", ref.Codec)
			}
			if _, err := chunk.LeafRefs(ref); err != nil {
				return err
			}
		}
		return nil
	}
	for _, entry := range snapshot.Entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := checkRefs(entry); err != nil {
			return err
		}
	}
	return store.WalkHistory(ctx, func(v HistoryVersion) error { entry := v.Entry; entry.Chunks = v.References(); return checkRefs(entry) })
}

// Preflight only the allocation counts; ordinary decoders still validate every
// field/checksum afterwards. These readers never materialize refs or strings.
func mutationSnapshotEntrySlots(data []byte) (uint64, error) {
	offset := 0
	read := func() (uint64, error) {
		if offset >= len(data) {
			return 0, errors.New("truncated snapshot inode")
		}
		n, size := binary.Uvarint(data[offset:])
		if size <= 0 {
			return 0, errors.New("invalid snapshot inode varint")
		}
		offset += size
		return n, nil
	}
	for range 7 {
		if _, err := read(); err != nil {
			return 0, err
		}
	}
	for range 3 {
		if _, err := readTimestamp(data, &offset); err != nil {
			return 0, err
		}
	}
	for range 2 {
		n, err := read()
		if err != nil || n > uint64(len(data)-offset) {
			return 0, errors.New("invalid snapshot inode string")
		}
		offset += int(n)
	}
	if _, err := read(); err != nil {
		return 0, err
	}
	return read()
}

func mutationSnapshotHistorySlots(data []byte) (uint64, error) {
	if len(data) < 24+32 || string(data[:8]) != historyMagic {
		return 0, errors.New("invalid snapshot history")
	}
	data = data[24 : len(data)-32]
	read := func() (uint64, error) {
		n, size := binary.Uvarint(data)
		if size <= 0 {
			return 0, errors.New("invalid snapshot history varint")
		}
		data = data[size:]
		return n, nil
	}
	for range 2 {
		if _, err := read(); err != nil {
			return 0, err
		}
	}
	for range 3 {
		n, err := read()
		if err != nil || n > uint64(len(data)) {
			return 0, errors.New("invalid snapshot history string")
		}
		data = data[int(n):]
	}
	n, err := read()
	if err != nil || n > uint64(len(data)) {
		return 0, errors.New("invalid snapshot history inode")
	}
	chunks, err := mutationSnapshotEntrySlots(data[:int(n)])
	if err != nil {
		return 0, err
	}
	data = data[int(n):]
	patches, err := read()
	if err != nil || patches > uint64(len(data))/5 || chunks > ^uint64(0)-patches {
		return 0, errors.New("invalid snapshot history patch count")
	}
	return chunks + patches, nil
}
