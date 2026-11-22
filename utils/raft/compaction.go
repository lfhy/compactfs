package raft

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

const (
	compactionMarkerVersion = 1
	compactionMarkerKey     = "marker"
)

// compactionMarker is an independent, versioned record of the last safe WAL
// prefix deletion. It deliberately does not change the v1 hard state or
// snapshot envelope. A later snapshot generation may advance beyond this
// historical frontier; the marker still proves where deletion began.
type compactionMarker struct {
	Version          int    `json:"version"`
	ClusterID        string `json:"cluster_id"`
	NodeID           string `json:"node_id"`
	ConfigHash       string `json:"config_hash"`
	CompactedIndex   uint64 `json:"compacted_index"`
	CompactedTerm    uint64 `json:"compacted_term"`
	AnchorGeneration uint64 `json:"anchor_generation"`
	AnchorIndex      uint64 `json:"anchor_index"`
	AnchorTerm       uint64 `json:"anchor_term"`
	AnchorChecksum   string `json:"anchor_checksum"`
	Checksum         string `json:"checksum"`
}

type snapshotProof struct {
	Generation        uint64
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Checksum          string
}

func weightedCompactionChecksum(marker compactionMarker) string {
	marker.Checksum = ""
	return weightedChecksum(marker)
}

func (marker compactionMarker) validate(cfg Config) error {
	if marker.Version != compactionMarkerVersion || marker.ClusterID != cfg.ClusterID || marker.NodeID != cfg.NodeID ||
		marker.ConfigHash != weightedConfigHash(cfg.ClusterID, cfg.Members) || marker.CompactedIndex == 0 ||
		marker.CompactedTerm == 0 || marker.AnchorGeneration == 0 || marker.AnchorIndex == 0 || marker.AnchorTerm == 0 ||
		marker.CompactedIndex > marker.AnchorIndex || marker.CompactedTerm > marker.AnchorTerm ||
		(marker.CompactedIndex == marker.AnchorIndex && marker.CompactedTerm != marker.AnchorTerm) ||
		!validSnapshotChecksum(marker.AnchorChecksum) || marker.Checksum != weightedCompactionChecksum(marker) {
		return fmt.Errorf("%w: invalid weighted raft compaction marker", ErrDiverged)
	}
	return nil
}

func bindCompactionMarkerAnchor(marker compactionMarker, active snapshotState) (compactionMarker, error) {
	if marker.CompactedIndex == 0 {
		return compactionMarker{}, nil
	}
	if marker.CompactedIndex > active.LastIncludedIndex || active.Generation < marker.AnchorGeneration ||
		active.LastIncludedIndex < marker.AnchorIndex || marker.CompactedTerm > active.LastIncludedTerm ||
		(marker.CompactedIndex == active.LastIncludedIndex && marker.CompactedTerm != active.LastIncludedTerm) {
		return compactionMarker{}, fmt.Errorf("%w: weighted raft compaction marker cannot bind to a regressing snapshot", ErrDiverged)
	}
	marker.AnchorGeneration = active.Generation
	marker.AnchorIndex = active.LastIncludedIndex
	marker.AnchorTerm = active.LastIncludedTerm
	marker.AnchorChecksum = active.Checksum
	marker.Checksum = weightedCompactionChecksum(marker)
	return marker, nil
}

func snapshotProofFor(state snapshotState) snapshotProof {
	return snapshotProof{
		Generation:        state.Generation,
		LastIncludedIndex: state.LastIncludedIndex,
		LastIncludedTerm:  state.LastIncludedTerm,
		Checksum:          state.Checksum,
	}
}

func (r *Node) snapshotProofLocked() snapshotProof {
	return snapshotProofFor(r.snapshot)
}

// compactionIntegrityError distinguishes durable corruption from cancellation,
// transient I/O and a rolled-back transaction. Integrity failures poison this
// process instead of allowing later reads, writes or a retry to trust the same
// node state.
func compactionIntegrityError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return errors.Is(err, ErrSequence) || errors.Is(err, ErrDiverged)
}

// markSnapshotVerifiedLocked records that this process restored exactly the
// current snapshot generation and then replayed every committed index above it.
// A configured RestoreSnapshot callback alone is never proof of a successful
// restore.
func (r *Node) markSnapshotVerifiedLocked() {
	proof := r.snapshotProofLocked()
	if proof.Generation == 0 || r.restoredSnapshot != proof || r.applied < r.state.Commit {
		return
	}
	r.verifiedSnapshot = proof
}

func (r *Node) loadCompactionMarkerLocked(raw []byte, found bool) error {
	if !found {
		return nil
	}
	if len(raw) == 0 {
		return fmt.Errorf("%w: empty weighted raft compaction marker", ErrDiverged)
	}
	var marker compactionMarker
	if err := json.Unmarshal(raw, &marker); err != nil {
		return fmt.Errorf("%w: decode weighted raft compaction marker: %v", ErrDiverged, err)
	}
	if err := marker.validate(r.cfg); err != nil {
		return err
	}
	r.compaction = marker
	return nil
}

// validateCompactionMarkerLocked verifies that the marker is still bound to the
// exact active snapshot anchor and that its deleted prefix remains absent.
func (r *Node) validateCompactionMarkerLocked(logFirst, logGapFrom uint64) error {
	marker := r.compaction
	if marker.CompactedIndex == 0 {
		return nil
	}
	active := r.snapshot
	if active.Generation == 0 || active.LastIncludedIndex == 0 {
		return fmt.Errorf("%w: weighted raft compaction marker has no active snapshot", ErrDiverged)
	}
	if marker.AnchorGeneration != active.Generation || marker.AnchorIndex != active.LastIncludedIndex ||
		marker.AnchorTerm != active.LastIncludedTerm || marker.AnchorChecksum != active.Checksum {
		return fmt.Errorf("%w: stale weighted raft compaction marker generation or anchor", ErrDiverged)
	}
	if marker.CompactedIndex > marker.AnchorIndex || marker.CompactedTerm > marker.AnchorTerm || marker.CompactedIndex > r.state.Commit {
		return fmt.Errorf("%w: weighted raft compaction marker exceeds snapshot or durable commit", ErrDiverged)
	}
	if marker.CompactedIndex == active.LastIncludedIndex && marker.CompactedTerm != active.LastIncludedTerm {
		return fmt.Errorf("%w: weighted raft compaction term disagrees with the active snapshot", ErrDiverged)
	}
	if logFirst > 0 && logFirst <= marker.CompactedIndex {
		return fmt.Errorf("%w: weighted raft compacted log prefix remains", ErrDiverged)
	}
	if logGapFrom > 0 && logGapFrom <= marker.CompactedIndex {
		return fmt.Errorf("%w: weighted raft compacted log prefix has a gap", ErrDiverged)
	}
	return nil
}

func (r *Node) compactEligibilityLocked() (snapshotState, error) {
	if err := r.availableLocked(); err != nil {
		return snapshotState{}, err
	}
	if !r.started || r.starting {
		return snapshotState{}, ErrNotReady
	}
	active := r.snapshot
	if active.Generation == 0 || active.LastIncludedIndex == 0 {
		return snapshotState{}, errors.New("weighted raft has no active applied snapshot")
	}
	if active.Checksum == "" || !validSnapshotChecksum(active.Checksum) {
		return snapshotState{}, fmt.Errorf("%w: active weighted raft snapshot has no verified header checksum", ErrDiverged)
	}
	if r.verifiedSnapshot != snapshotProofFor(active) {
		return snapshotState{}, ErrSnapshotUnverified
	}
	if active.LastIncludedIndex > r.state.Commit || active.LastIncludedIndex > r.applied {
		return snapshotState{}, fmt.Errorf("%w: active weighted raft snapshot exceeds commit or applied", ErrDiverged)
	}
	return active, nil
}

// verifyCompactionSnapshot streams the active envelope and binds its header,
// exact length, payload checksum, bbolt anchor and in-memory state. It does not
// trust a previous snapshot load or a merely configured restore callback.
func (r *Node) verifyCompactionSnapshot(active snapshotState) (snapshotHeader, error) {
	var rawAnchor []byte
	if err := r.db.View(func(tx *bolt.Tx) error {
		if value := tx.Bucket(weightedSnapshotBucket).Get([]byte("anchor")); value != nil {
			rawAnchor = append([]byte(nil), value...)
		}
		return nil
	}); err != nil {
		return snapshotHeader{}, err
	}
	if rawAnchor == nil {
		return snapshotHeader{}, fmt.Errorf("%w: weighted raft compaction requires a durable snapshot anchor", ErrDiverged)
	}
	var anchor snapshotHeader
	if err := json.Unmarshal(rawAnchor, &anchor); err != nil {
		return snapshotHeader{}, fmt.Errorf("%w: decode weighted raft snapshot anchor for compaction: %v", ErrDiverged, err)
	}
	if err := anchor.validate(r.cfg); err != nil {
		return snapshotHeader{}, fmt.Errorf("%w: weighted raft snapshot anchor for compaction: %v", ErrDiverged, err)
	}
	header, file, err := openSnapshotPayloadFile(r.snapshotPath(), r.cfg.MaxSnapshotBytes)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return snapshotHeader{}, fmt.Errorf("%w: active weighted raft snapshot file missing during compaction: %v", ErrDiverged, err)
		}
		var pathErr *os.PathError
		if errors.As(err, &pathErr) {
			return snapshotHeader{}, err
		}
		return snapshotHeader{}, fmt.Errorf("%w: invalid active weighted raft snapshot during compaction: %v", ErrDiverged, err)
	}
	defer file.Close()
	if err := header.validate(r.cfg); err != nil {
		return snapshotHeader{}, fmt.Errorf("%w: active weighted raft snapshot header invalid during compaction: %v", ErrDiverged, err)
	}
	if header != anchor {
		return snapshotHeader{}, fmt.Errorf("%w: weighted raft active snapshot file and anchor differ during compaction", ErrDiverged)
	}
	if active.Generation != header.Generation || active.LastIncludedIndex != header.LastIncludedIndex ||
		active.LastIncludedTerm != header.LastIncludedTerm || active.Commit != header.Commit ||
		active.Applied != header.Applied || active.PayloadLength != header.PayloadLength ||
		active.PayloadChecksum != header.PayloadChecksum || active.Checksum != header.Checksum {
		return snapshotHeader{}, fmt.Errorf("%w: weighted raft in-memory snapshot differs from its persisted file during compaction", ErrDiverged)
	}
	hasher := xxh3.New128()
	copied, err := io.CopyN(hasher, file, header.PayloadLength)
	if err != nil || copied != header.PayloadLength {
		if copied != header.PayloadLength || errors.Is(err, io.EOF) {
			return snapshotHeader{}, fmt.Errorf("%w: weighted raft snapshot payload length changed during compaction", ErrDiverged)
		}
		return snapshotHeader{}, errors.Join(errors.New("verify weighted raft snapshot payload during compaction"), err)
	}
	if fmt.Sprintf("%x", hasher.Sum128().Bytes()) != header.PayloadChecksum {
		return snapshotHeader{}, fmt.Errorf("%w: weighted raft snapshot payload checksum mismatch during compaction", ErrDiverged)
	}
	return header, nil
}

// scanCompactionLogLocked validates every retained entry and proves that all
// indexes above compactThrough form one contiguous tail. It reports whether the
// compacted prefix is still present; deletion is safe only after this scan.
func (r *Node) scanCompactionLogLocked(compactThrough uint64) (prefix bool, first, last uint64, err error) {
	last = compactThrough
	wantTail := compactThrough + 1
	err = r.db.View(func(tx *bolt.Tx) error {
		cursor := tx.Bucket(weightedLogBucket).Cursor()
		for key, value := cursor.First(); key != nil; key, value = cursor.Next() {
			if len(key) != 8 {
				return fmt.Errorf("%w: weighted raft log key length", ErrSequence)
			}
			index := binary.BigEndian.Uint64(key)
			var entry Entry
			if err := json.Unmarshal(value, &entry); err != nil {
				return fmt.Errorf("%w: decode weighted raft log entry for compaction: %v", ErrSequence, err)
			}
			if entry.Index != index {
				return ErrSequence
			}
			if err := r.validateEntry(entry); err != nil {
				return fmt.Errorf("%w: invalid weighted raft log entry for compaction: %v", ErrSequence, err)
			}
			if first == 0 {
				first = index
			}
			if index <= compactThrough {
				prefix = true
				continue
			}
			if index != wantTail {
				return fmt.Errorf("%w: weighted raft retained tail has a gap before %d", ErrSequence, index)
			}
			wantTail = index + 1
			last = index
		}
		return nil
	})
	if err != nil {
		return false, 0, 0, err
	}
	if r.state.Commit < compactThrough || r.state.Commit > last {
		return false, 0, 0, fmt.Errorf("%w: weighted raft commit is outside the retained tail", ErrSequence)
	}
	if r.last != last {
		return false, 0, 0, fmt.Errorf("%w: weighted raft live tail %d disagrees with retained log %d", ErrSequence, r.last, last)
	}
	return prefix, first, last, nil
}

func (r *Node) compactionMarkerLocked() compactionMarker {
	marker := compactionMarker{
		Version:          compactionMarkerVersion,
		ClusterID:        r.cfg.ClusterID,
		NodeID:           r.cfg.NodeID,
		ConfigHash:       r.state.ConfigHash,
		CompactedIndex:   r.snapshot.LastIncludedIndex,
		CompactedTerm:    r.snapshot.LastIncludedTerm,
		AnchorGeneration: r.snapshot.Generation,
		AnchorIndex:      r.snapshot.LastIncludedIndex,
		AnchorTerm:       r.snapshot.LastIncludedTerm,
		AnchorChecksum:   r.snapshot.Checksum,
	}
	marker.Checksum = weightedCompactionChecksum(marker)
	return marker
}

// compactWALTransaction makes prefix deletion and marker publication one bbolt
// transaction. afterDelete is a package-private test seam; production always
// passes nil. Any returned error rolls back both changes.
func (r *Node) compactWALTransaction(compactThrough uint64, marker compactionMarker, afterDelete func() error) error {
	body, err := json.Marshal(marker)
	if err != nil {
		return err
	}
	return r.db.Update(func(tx *bolt.Tx) error {
		logs := tx.Bucket(weightedLogBucket)
		cursor := logs.Cursor()
		for key, _ := cursor.First(); key != nil; key, _ = cursor.Next() {
			if len(key) != 8 {
				return ErrSequence
			}
			if binary.BigEndian.Uint64(key) > compactThrough {
				break
			}
			if err := cursor.Delete(); err != nil {
				return err
			}
		}
		compaction := tx.Bucket(weightedCompactionBucket)
		if compaction == nil {
			return fmt.Errorf("%w: weighted raft compaction bucket missing", ErrDiverged)
		}
		if err := compaction.Put([]byte(compactionMarkerKey), body); err != nil {
			return err
		}
		if afterDelete != nil {
			return afterDelete()
		}
		return nil
	})
}

// CompactWAL deletes only the WAL prefix at or below the current active applied
// snapshot LastIncludedIndex. It requires an in-process proof that this exact
// snapshot generation was restored and every committed tail entry was applied.
// It never accepts a caller-selected cutoff and never deletes S+1 or later.
// Repeating it is idempotent. Page reclamation is left to bbolt's freelist;
// this primitive makes no claim that the database file becomes smaller.
func (r *Node) CompactWAL(ctx context.Context) error {
	return r.compactWAL(ctx, nil)
}

func (r *Node) compactWAL(ctx context.Context, afterDelete func() error) error {
	return r.compactWALWithHook(ctx, afterDelete, nil)
}

// compactWALWithHook exposes the exact post-commit, pre-memory-publication
// boundary to crash tests. Production always passes nil for both hooks.
func (r *Node) compactWALWithHook(ctx context.Context, afterDelete func() error, afterCommit func()) (err error) {
	defer func() {
		if !compactionIntegrityError(err) {
			return
		}
		r.mu.Lock()
		r.failLocked(err)
		r.mu.Unlock()
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	// Publish another snapshot or install one must not race file/anchor checks.
	r.snapshotMu.Lock()
	defer r.snapshotMu.Unlock()

	r.mu.Lock()
	active, err := r.compactEligibilityLocked()
	if err != nil {
		r.mu.Unlock()
		return err
	}
	existing := r.compaction
	r.mu.Unlock()

	if _, err := r.verifyCompactionSnapshot(active); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	current, err := r.compactEligibilityLocked()
	if err != nil {
		return err
	}
	if current != active {
		return fmt.Errorf("%w: active weighted raft snapshot changed during compaction", ErrDiverged)
	}
	if existing.CompactedIndex > active.LastIncludedIndex {
		return fmt.Errorf("%w: weighted raft compaction marker is ahead of the active snapshot", ErrDiverged)
	}
	prefix, first, _, err := r.scanCompactionLogLocked(active.LastIncludedIndex)
	if err != nil {
		return err
	}
	if existing.CompactedIndex > 0 && first > 0 && first <= existing.CompactedIndex {
		return fmt.Errorf("%w: weighted raft compacted prefix reappeared", ErrDiverged)
	}
	if existing.CompactedIndex == active.LastIncludedIndex {
		if prefix {
			return fmt.Errorf("%w: weighted raft compaction marker disagrees with retained prefix", ErrDiverged)
		}
		if existing.AnchorGeneration == active.Generation && existing.AnchorIndex == active.LastIncludedIndex &&
			existing.AnchorTerm == active.LastIncludedTerm && existing.AnchorChecksum == active.Checksum {
			return nil
		}
	}
	marker := r.compactionMarkerLocked()
	if err := r.compactWALTransaction(active.LastIncludedIndex, marker, afterDelete); err != nil {
		return err
	}
	if afterCommit != nil {
		afterCommit()
	}
	r.compaction = marker
	return nil
}
