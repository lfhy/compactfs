package raft

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/lfhy/compactfs/utils"
	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

const (
	snapshotFormatVersion = 1
	maxSnapshotHeaderSize = 64 << 10
	snapshotFilename      = "weighted-raft.snapshot"
)

var snapshotMagic = [8]byte{'C', 'P', 'F', 'S', 'R', 'S', 'N', '1'}

// Snapshot identifies one applied prefix and carries an opaque, application
// defined state-machine payload. Payload must describe exactly the native state
// after LastIncludedIndex; Raft indexes are not application sequence numbers.
// Restoring a snapshot never grants a vote, commit acknowledgement or read
// lease. The caller must still complete the normal quorum and read barriers.
type Snapshot struct {
	Generation        uint64 `json:"generation"`
	LastIncludedIndex uint64 `json:"last_included_index"`
	LastIncludedTerm  uint64 `json:"last_included_term"`
	Commit            uint64 `json:"commit"`
	Applied           uint64 `json:"applied"`
	Payload           []byte `json:"payload,omitempty"`
}

type snapshotHeader struct {
	Format            string `json:"format"`
	Version           int    `json:"version"`
	ClusterID         string `json:"cluster_id"`
	NodeID            string `json:"node_id"`
	ConfigHash        string `json:"config_hash"`
	Generation        uint64 `json:"generation"`
	LastIncludedIndex uint64 `json:"last_included_index"`
	LastIncludedTerm  uint64 `json:"last_included_term"`
	Commit            uint64 `json:"commit"`
	Applied           uint64 `json:"applied"`
	PayloadLength     int64  `json:"payload_length"`
	PayloadChecksum   string `json:"payload_checksum"`
	Checksum          string `json:"checksum"`
}

type snapshotState struct {
	Generation        uint64
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Commit            uint64
	Applied           uint64
	PayloadLength     int64
	PayloadChecksum   string
	Checksum          string
}

func weightedSnapshotChecksum(h snapshotHeader) string {
	h.Checksum = ""
	return weightedChecksum(h)
}

func weightedBytesChecksum(data []byte) string {
	sum := xxh3.Hash128(data).Bytes()
	return fmt.Sprintf("%x", sum[:])
}

func (h snapshotHeader) snapshot() Snapshot {
	return Snapshot{
		Generation:        h.Generation,
		LastIncludedIndex: h.LastIncludedIndex,
		LastIncludedTerm:  h.LastIncludedTerm,
		Commit:            h.Commit,
		Applied:           h.Applied,
	}
}

func (r *Node) snapshotPath() string { return filepath.Join(r.cfg.Directory, snapshotFilename) }

func (h snapshotHeader) validate(cfg Config) error {
	if h.Format != "compactfs-weighted-raft-snapshot" || h.Version != snapshotFormatVersion ||
		h.ClusterID != cfg.ClusterID || h.NodeID != cfg.NodeID || h.ConfigHash != weightedConfigHash(cfg.ClusterID, cfg.Members) {
		return errors.New("weighted raft snapshot identity or version mismatch")
	}
	if h.Generation == 0 || h.LastIncludedIndex == 0 || h.LastIncludedTerm == 0 || h.Applied != h.LastIncludedIndex || h.Commit < h.Applied ||
		h.PayloadLength < 0 || h.PayloadLength > int64(cfg.MaxSnapshotBytes) || h.PayloadChecksum == "" || h.Checksum != weightedSnapshotChecksum(h) {
		return errors.New("invalid weighted raft snapshot header")
	}
	return nil
}

func (r *Node) loadSnapshotLocked(logFirst, logLast, logLastTerm uint64) error {
	path := r.snapshotPath()
	rawAnchor := []byte(nil)
	if err := r.db.View(func(tx *bolt.Tx) error {
		if value := tx.Bucket(weightedSnapshotBucket).Get([]byte("anchor")); value != nil {
			rawAnchor = append([]byte(nil), value...)
		}
		return nil
	}); err != nil {
		return err
	}
	var anchor snapshotHeader
	if rawAnchor != nil {
		if err := json.Unmarshal(rawAnchor, &anchor); err != nil {
			return fmt.Errorf("decode weighted raft snapshot anchor: %w", err)
		}
		if err := anchor.validate(r.cfg); err != nil {
			return fmt.Errorf("weighted raft snapshot anchor: %w", err)
		}
	}
	header, payload, exists, err := readSnapshotFile(path, r.cfg.MaxSnapshotBytes)
	if err != nil {
		return err
	}
	if !exists {
		if rawAnchor != nil {
			return errors.New("weighted raft snapshot anchor exists without snapshot file")
		}
		return nil
	}
	if err := header.validate(r.cfg); err != nil {
		return err
	}
	previousCommit := r.state.Commit
	if rawAnchor != nil {
		if header.Generation < anchor.Generation {
			return errors.New("stale weighted raft snapshot generation")
		}
		if header.Generation == anchor.Generation && header != anchor {
			return errors.New("weighted raft snapshot and anchor disagree")
		}
		if header.Generation > anchor.Generation && (header.LastIncludedIndex < anchor.LastIncludedIndex || header.Applied < anchor.Applied || header.Commit < anchor.Commit) {
			return errors.New("weighted raft snapshot regresses durable anchor")
		}
	}
	effectiveLogLast, effectiveLogTerm := logLast, logLastTerm
	supersedesUncommitted := previousCommit < header.LastIncludedIndex && logLast >= header.LastIncludedIndex
	if supersedesUncommitted {
		effectiveLogLast = header.LastIncludedIndex - 1
		effectiveLogTerm = 0
	}
	r.last, r.lastTerm = r.snapshot.LastIncludedIndex, r.snapshot.LastIncludedTerm
	if effectiveLogLast >= r.last {
		r.last, r.lastTerm = effectiveLogLast, effectiveLogTerm
	}
	if header.LastIncludedIndex > r.last {
		r.last, r.lastTerm = header.LastIncludedIndex, header.LastIncludedTerm
	}
	if previousCommit >= header.LastIncludedIndex && header.LastIncludedIndex >= logFirst && logFirst > 0 && header.LastIncludedIndex <= logLast {
		entry, found, err := r.entryOptionalLocked(header.LastIncludedIndex)
		if err != nil {
			return err
		}
		if found && entry.Term != header.LastIncludedTerm {
			return errors.New("weighted raft snapshot term does not match retained log")
		}
	}
	commit := previousCommit
	if header.Commit > commit {
		commit = header.Commit
	}
	if commit > r.last {
		return errors.New("weighted raft snapshot beyond durable log tail")
	}
	r.state.Commit = commit
	nextSnapshot := snapshotState{
		Generation: header.Generation, LastIncludedIndex: header.LastIncludedIndex,
		LastIncludedTerm: header.LastIncludedTerm, Commit: header.Commit, Applied: header.Applied,
		PayloadLength: header.PayloadLength, PayloadChecksum: header.PayloadChecksum,
		Checksum: header.Checksum,
	}
	anchorChanged := rawAnchor == nil || header.Generation > anchor.Generation
	nextMarker := r.compaction
	markerChanged := false
	if anchorChanged && nextMarker.CompactedIndex > 0 {
		nextMarker, err = bindCompactionMarkerAnchor(nextMarker, nextSnapshot)
		if err != nil {
			return err
		}
		markerChanged = true
	}
	update := anchorChanged || commit != previousCommit || supersedesUncommitted
	if update {
		body, err := json.Marshal(header)
		if err != nil {
			return err
		}
		var markerBody []byte
		if markerChanged {
			markerBody, err = json.Marshal(nextMarker)
			if err != nil {
				return err
			}
		}
		if err := r.db.Update(func(tx *bolt.Tx) error {
			if supersedesUncommitted {
				cursor := tx.Bucket(weightedLogBucket).Cursor()
				for key, _ := cursor.Seek(weightedKey(header.LastIncludedIndex)); key != nil; key, _ = cursor.Next() {
					if err := cursor.Delete(); err != nil {
						return err
					}
				}
			}
			if anchorChanged {
				if err := tx.Bucket(weightedSnapshotBucket).Put([]byte("anchor"), body); err != nil {
					return err
				}
			}
			if markerChanged {
				if err := tx.Bucket(weightedCompactionBucket).Put([]byte(compactionMarkerKey), markerBody); err != nil {
					return err
				}
			}
			return r.putHard(tx)
		}); err != nil {
			return err
		}
	}
	if markerChanged {
		r.compaction = nextMarker
	}
	r.snapshot = nextSnapshot
	r.applied = header.LastIncludedIndex
	snapshot := header.snapshot()
	snapshot.Payload = append([]byte(nil), payload...)
	r.pendingSnapshot = &snapshot
	if r.cfg.RestoreSnapshot == nil {
		return errors.New("weighted raft snapshot requires a RestoreSnapshot callback")
	}
	return nil
}

func (r *Node) restoreSnapshot(ctx context.Context) error {
	r.mu.Lock()
	pending := r.pendingSnapshot
	if pending != nil {
		copy := *pending
		copy.Payload = append([]byte(nil), pending.Payload...)
		pending = &copy
	}
	r.mu.Unlock()
	if pending == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := r.cfg.RestoreSnapshot(ctx, *pending); err != nil {
		return fmt.Errorf("restore weighted raft snapshot: %w", err)
	}
	r.mu.Lock()
	if r.snapshot.Generation == pending.Generation && r.snapshot.LastIncludedIndex == pending.LastIncludedIndex &&
		r.snapshot.LastIncludedTerm == pending.LastIncludedTerm {
		r.restoredSnapshot = r.snapshotProofLocked()
	}
	r.pendingSnapshot = nil
	r.signalLocked()
	r.mu.Unlock()
	return nil
}

// PendingSnapshot returns a defensive copy of the validated applied snapshot
// loaded by Open. Start restores and clears it before replaying the retained
// tail. An unstarted Node may be closed after inspection without applying it.
func (r *Node) PendingSnapshot() (Snapshot, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.pendingSnapshot == nil {
		return Snapshot{}, false
	}
	snapshot := *r.pendingSnapshot
	snapshot.Payload = append([]byte(nil), r.pendingSnapshot.Payload...)
	return snapshot, true
}

// InspectPendingSnapshot opens and validates the durable Raft state without
// starting elections or replaying Apply, then returns any pending applied
// snapshot. The caller must provide the same RestoreSnapshot callback it will
// use for Start when a snapshot file exists. Opening may update the durable
// snapshot anchor, but this helper never restores the payload or applies a
// committed entry.
func InspectPendingSnapshot(cfg Config) (snapshot *Snapshot, err error) {
	if cfg.Apply == nil {
		cfg.Apply = func(context.Context, uint64, uint64, []byte) error { return nil }
	}
	node, err := Open(cfg)
	if err != nil {
		return nil, err
	}
	defer func() {
		err = errors.Join(err, node.Close())
		if err != nil {
			snapshot = nil
		}
	}()
	pending, found := node.PendingSnapshot()
	if !found {
		return nil, nil
	}
	return &pending, nil
}

// CreateSnapshot captures native state at the current applied prefix, writes a
// versioned snapshot with a checksummed opaque payload, and publishes it and a
// local anchor durably. It serializes with Apply, but does not compact the WAL,
// grant leadership, or permit a snapshot to count as a vote/ACK. The retained
// log or a previously installed snapshot must still supply LastIncludedIndex's
// term; a leader may stream this file to lagging followers through a separate
// bounded InstallSnapshot operation.
func (r *Node) CreateSnapshot(ctx context.Context, capture func(context.Context, Snapshot) ([]byte, error)) (Snapshot, error) {
	if capture == nil {
		return Snapshot{}, errors.New("weighted raft snapshot capture callback required")
	}
	r.snapshotMu.Lock()
	defer r.snapshotMu.Unlock()
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	r.applyMu.Lock()
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		r.applyMu.Unlock()
		return Snapshot{}, ErrClosed
	}
	if r.fatal != nil {
		err := r.fatal
		r.mu.Unlock()
		r.applyMu.Unlock()
		return Snapshot{}, err
	}
	if !r.started || r.starting || r.applied == 0 {
		r.mu.Unlock()
		r.applyMu.Unlock()
		return Snapshot{}, errors.New("weighted raft snapshot requires an applied started prefix")
	}
	meta := Snapshot{
		Generation: r.snapshot.Generation + 1, LastIncludedIndex: r.applied,
		LastIncludedTerm: 0, Commit: r.state.Commit, Applied: r.applied,
	}
	lastIncludedTerm, err := r.termAtLocked(meta.LastIncludedIndex)
	if err != nil {
		r.failLocked(err)
		r.mu.Unlock()
		r.applyMu.Unlock()
		return Snapshot{}, err
	}
	meta.LastIncludedTerm = lastIncludedTerm
	r.mu.Unlock()
	captureCtx, cancelCapture := context.WithCancel(ctx)
	stopCapture := context.AfterFunc(r.ctx, cancelCapture)
	payload, err := capture(captureCtx, meta)
	stopCapture()
	cancelCapture()
	r.applyMu.Unlock()
	if err != nil {
		return Snapshot{}, err
	}
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	if len(payload) > r.cfg.MaxSnapshotBytes {
		return Snapshot{}, errors.New("weighted raft snapshot payload exceeds limit")
	}
	header := snapshotHeader{
		Format: "compactfs-weighted-raft-snapshot", Version: snapshotFormatVersion,
		ClusterID: r.cfg.ClusterID, NodeID: r.cfg.NodeID, ConfigHash: r.state.ConfigHash,
		Generation: meta.Generation, LastIncludedIndex: meta.LastIncludedIndex, LastIncludedTerm: meta.LastIncludedTerm,
		Commit: meta.Commit, Applied: meta.Applied, PayloadLength: int64(len(payload)),
		PayloadChecksum: weightedBytesChecksum(payload),
	}
	header.Checksum = weightedSnapshotChecksum(header)
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return Snapshot{}, ErrClosed
	}
	if r.fatal != nil {
		err := r.fatal
		r.mu.Unlock()
		return Snapshot{}, err
	}
	r.mu.Unlock()
	if err := publishSnapshot(r.cfg.Directory, header, payload); err != nil {
		return Snapshot{}, err
	}
	body, err := json.Marshal(header)
	if err != nil {
		return Snapshot{}, err
	}
	nextSnapshot := snapshotState{
		Generation: meta.Generation, LastIncludedIndex: meta.LastIncludedIndex,
		LastIncludedTerm: meta.LastIncludedTerm, Commit: meta.Commit, Applied: meta.Applied,
		PayloadLength: header.PayloadLength, PayloadChecksum: header.PayloadChecksum,
		Checksum: header.Checksum,
	}
	nextMarker := r.compaction
	markerChanged := false
	if nextMarker.CompactedIndex > 0 {
		nextMarker, err = bindCompactionMarkerAnchor(nextMarker, nextSnapshot)
		if err != nil {
			return Snapshot{}, err
		}
		markerChanged = true
	}
	var markerBody []byte
	if markerChanged {
		markerBody, err = json.Marshal(nextMarker)
		if err != nil {
			return Snapshot{}, err
		}
	}
	if err := r.db.Update(func(tx *bolt.Tx) error {
		if err := tx.Bucket(weightedSnapshotBucket).Put([]byte("anchor"), body); err != nil {
			return err
		}
		if markerChanged {
			return tx.Bucket(weightedCompactionBucket).Put([]byte(compactionMarkerKey), markerBody)
		}
		return nil
	}); err != nil {
		return Snapshot{}, err
	}
	meta.Payload = append([]byte(nil), payload...)
	r.mu.Lock()
	r.snapshot = nextSnapshot
	if markerChanged {
		r.compaction = nextMarker
	}
	r.restoredSnapshot = snapshotProof{}
	r.verifiedSnapshot = snapshotProof{}
	r.signalLocked()
	r.mu.Unlock()
	return meta, nil
}

func publishSnapshot(directory string, header snapshotHeader, payload []byte) (result error) {
	body, err := json.Marshal(header)
	if err != nil {
		return err
	}
	if len(body) == 0 || len(body) > maxSnapshotHeaderSize {
		return errors.New("weighted raft snapshot header exceeds limit")
	}
	file, err := os.CreateTemp(directory, ".weighted-raft.snapshot-*")
	if err != nil {
		return err
	}
	temp := file.Name()
	defer func() {
		_ = file.Close()
		if result != nil {
			_ = os.Remove(temp)
		}
	}()
	if err := file.Chmod(0600); err != nil {
		return err
	}
	var prefix [12]byte
	copy(prefix[:8], snapshotMagic[:])
	binary.BigEndian.PutUint32(prefix[8:], uint32(len(body)))
	if _, err := file.Write(prefix[:]); err != nil {
		return err
	}
	if _, err := file.Write(body); err != nil {
		return err
	}
	if _, err := file.Write(payload); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	checkHeader, checkPayload, exists, err := readSnapshotFile(temp, len(payload))
	if err != nil || !exists {
		return errors.Join(errors.New("verify staged weighted raft snapshot failed"), err)
	}
	if checkHeader != header || !bytes.Equal(checkPayload, payload) {
		return errors.New("staged weighted raft snapshot verification mismatch")
	}
	if err := os.Rename(temp, filepath.Join(directory, snapshotFilename)); err != nil {
		return err
	}
	if err := utils.SyncDir(directory); err != nil {
		return err
	}
	return nil
}

func readSnapshotFile(path string, maxPayload int) (snapshotHeader, []byte, bool, error) {
	header, file, err := openSnapshotPayloadFile(path, maxPayload)
	if errors.Is(err, os.ErrNotExist) {
		return snapshotHeader{}, nil, false, nil
	}
	if err != nil {
		return snapshotHeader{}, nil, false, err
	}
	defer file.Close()
	payload := make([]byte, int(header.PayloadLength))
	if _, err := io.ReadFull(file, payload); err != nil {
		return header, nil, false, fmt.Errorf("read weighted raft snapshot payload: %w", err)
	}
	var trailing [1]byte
	if n, err := file.Read(trailing[:]); n != 0 || !errors.Is(err, io.EOF) {
		return header, nil, false, errors.New("weighted raft snapshot has trailing data")
	}
	if weightedBytesChecksum(payload) != header.PayloadChecksum {
		return header, nil, false, errors.New("weighted raft snapshot payload checksum mismatch")
	}
	return header, payload, true, nil
}

// openSnapshotPayloadFile validates the envelope and leaves the returned file
// positioned at the first payload byte. Callers can stream a bounded payload
// without allocating the full snapshot in memory.
func openSnapshotPayloadFile(path string, maxPayload int) (snapshotHeader, *os.File, error) {
	var header snapshotHeader
	file, err := os.Open(path)
	if err != nil {
		return header, nil, err
	}
	fail := func(err error) (snapshotHeader, *os.File, error) {
		_ = file.Close()
		return snapshotHeader{}, nil, err
	}
	var prefix [12]byte
	if _, err := io.ReadFull(file, prefix[:]); err != nil {
		return fail(fmt.Errorf("read weighted raft snapshot prefix: %w", err))
	}
	if !bytes.Equal(prefix[:8], snapshotMagic[:]) {
		return fail(errors.New("weighted raft snapshot magic mismatch"))
	}
	headerLength := binary.BigEndian.Uint32(prefix[8:])
	if headerLength == 0 || headerLength > maxSnapshotHeaderSize {
		return fail(errors.New("weighted raft snapshot header length invalid"))
	}
	body := make([]byte, headerLength)
	if _, err := io.ReadFull(file, body); err != nil {
		return fail(fmt.Errorf("read weighted raft snapshot header: %w", err))
	}
	if err := json.Unmarshal(body, &header); err != nil {
		return fail(err)
	}
	if header.PayloadLength < 0 || header.PayloadLength > int64(maxPayload) {
		return fail(errors.New("weighted raft snapshot payload length invalid"))
	}
	info, err := file.Stat()
	if err != nil {
		return fail(err)
	}
	wantSize := int64(12) + int64(headerLength) + header.PayloadLength
	if info.Size() != wantSize {
		return fail(errors.New("weighted raft snapshot length does not match file"))
	}
	return header, file, nil
}
