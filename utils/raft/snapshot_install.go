package raft

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lfhy/compactfs/utils"
	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

const (
	snapshotInstallFilename       = ".weighted-raft.snapshot-install"
	snapshotInstallEnvelopePrefix = ".weighted-raft.snapshot-install-envelope-"
	snapshotChunkAttempts         = 3
)

type snapshotInstallState struct {
	id         string
	file       *os.File
	size       int64
	totalBytes int64
}

func validSnapshotChecksum(value string) bool {
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == 16
}

func snapshotInstallID(chunk *SnapshotInstall) string {
	return weightedChecksum(struct {
		Generation        uint64
		LastIncludedIndex uint64
		LastIncludedTerm  uint64
		Commit            uint64
		Applied           uint64
		TotalBytes        int64
		PayloadChecksum   string
	}{chunk.Generation, chunk.LastIncludedIndex, chunk.LastIncludedTerm, chunk.Commit, chunk.Applied, chunk.TotalBytes, chunk.PayloadChecksum})
}

func validateSnapshotInstallChunk(chunk *SnapshotInstall, term uint64, cfg Config) error {
	if chunk == nil || chunk.Generation == 0 || chunk.LastIncludedIndex == 0 || chunk.LastIncludedTerm == 0 ||
		chunk.LastIncludedTerm > term || chunk.Commit != chunk.LastIncludedIndex || chunk.Applied != chunk.LastIncludedIndex ||
		chunk.TotalBytes < 0 || chunk.TotalBytes > int64(cfg.MaxSnapshotBytes) || chunk.Offset < 0 || chunk.Offset > chunk.TotalBytes ||
		int64(len(chunk.Data)) > chunk.TotalBytes-chunk.Offset || len(chunk.Data) > cfg.MaxSnapshotChunkBytes ||
		(chunk.TotalBytes > 0 && len(chunk.Data) == 0) || !validSnapshotChecksum(chunk.PayloadChecksum) ||
		!validSnapshotChecksum(chunk.ChunkChecksum) || weightedBytesChecksum(chunk.Data) != chunk.ChunkChecksum {
		return errors.New("invalid weighted raft snapshot chunk")
	}
	return nil
}

func (r *Node) snapshotMatchesLocked(chunk *SnapshotInstall) bool {
	s := r.snapshot
	return s.Generation > 0 && s.Generation == chunk.Generation && s.LastIncludedIndex == chunk.LastIncludedIndex &&
		s.LastIncludedTerm == chunk.LastIncludedTerm && s.PayloadLength == chunk.TotalBytes && s.PayloadChecksum == chunk.PayloadChecksum
}

func (r *Node) validateIncomingSnapshotLocked(chunk *SnapshotInstall) error {
	active := r.snapshot
	if active.Generation > 0 {
		if chunk.Generation < active.Generation {
			return fmt.Errorf("%w: stale weighted raft snapshot generation", ErrDiverged)
		}
		if chunk.Generation == active.Generation {
			if !r.snapshotMatchesLocked(chunk) {
				return fmt.Errorf("%w: weighted raft snapshot generation disagrees", ErrDiverged)
			}
			return nil
		}
		if chunk.LastIncludedIndex < active.LastIncludedIndex ||
			(chunk.LastIncludedIndex == active.LastIncludedIndex && chunk.LastIncludedTerm != active.LastIncludedTerm) {
			return fmt.Errorf("%w: weighted raft snapshot regresses the applied base", ErrDiverged)
		}
	}
	if chunk.LastIncludedIndex < r.state.Commit {
		return fmt.Errorf("%w: weighted raft snapshot is behind durable commit", ErrDiverged)
	}
	if chunk.LastIncludedIndex == r.state.Commit && r.state.Commit > 0 {
		term, err := r.termAtLocked(chunk.LastIncludedIndex)
		if err != nil {
			return err
		}
		if term != chunk.LastIncludedTerm {
			return fmt.Errorf("%w: weighted raft snapshot conflicts with committed term", ErrDiverged)
		}
	}
	return nil
}

func (r *Node) snapshotInstallPath() string {
	return filepath.Join(r.cfg.Directory, snapshotInstallFilename)
}

// removeSnapshotInstallArtifacts removes only unpublished per-install files.
// Open calls it before reading hard state: a crash may leave the payload
// staging file or a fully verified envelope temp that was never renamed into
// the active snapshot path. Neither is authoritative, so leader retry starts a
// fresh install from offset zero.
func removeSnapshotInstallArtifacts(directory string) {
	_ = os.Remove(filepath.Join(directory, snapshotInstallFilename))
	entries, err := os.ReadDir(directory)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasPrefix(entry.Name(), snapshotInstallEnvelopePrefix) {
			continue
		}
		_ = os.Remove(filepath.Join(directory, entry.Name()))
	}
}

// dropSnapshotInstall abandons only the unpublished staging file. The active
// snapshot and WAL are never changed by a failed or cancelled chunk transfer.
func (r *Node) dropSnapshotInstall() {
	state := r.snapshotInstall
	r.snapshotInstall = nil
	if state != nil && state.file != nil {
		_ = state.file.Close()
	}
	_ = os.Remove(r.snapshotInstallPath())
}

func (r *Node) snapshotSuccessLocked(chunk *SnapshotInstall, final bool) Response {
	resp := r.responseLocked()
	resp.Success = true
	resp.SnapshotGeneration = chunk.Generation
	if final {
		resp.MatchIndex = chunk.LastIncludedIndex
	}
	return resp
}

// handleInstallSnapshot is separated from the append lock path because the
// final chunk must durably publish and restore application state without
// holding the state mutex across native I/O.
func (r *Node) handleInstallSnapshot(ctx context.Context, from string, q Request) (Response, error) {
	chunk := q.Snapshot
	installCtx, cancel := context.WithCancel(ctx)
	stopNodeCancel := context.AfterFunc(r.ctx, cancel)
	defer func() {
		stopNodeCancel()
		cancel()
	}()
	ctx = installCtx
	r.mu.Lock()
	if err := r.availableLocked(); err != nil {
		resp := r.responseLocked()
		r.mu.Unlock()
		return resp, err
	}
	member, ok := r.members[from]
	if !ok || from == r.cfg.NodeID || q.NodeID != from || q.ClusterID != r.cfg.ClusterID || q.ConfigHash != r.state.ConfigHash {
		resp := r.responseLocked()
		r.mu.Unlock()
		return resp, ErrDiverged
	}
	if q.Term == 0 {
		resp := r.responseLocked()
		r.mu.Unlock()
		return resp, ErrSequence
	}
	if q.Term < r.state.Term {
		resp := r.responseLocked()
		r.mu.Unlock()
		return resp, nil
	}
	if q.Term > r.state.Term {
		if err := r.stepDownLocked(q.Term); err != nil {
			resp := r.responseLocked()
			r.mu.Unlock()
			return resp, err
		}
	}
	if member.Weight == 0 || member.Priority == 0 {
		resp := r.responseLocked()
		r.mu.Unlock()
		return resp, errors.New("ineligible weighted raft snapshot sender")
	}
	if r.cfg.RestoreSnapshot == nil {
		resp := r.responseLocked()
		r.mu.Unlock()
		return resp, errors.New("weighted raft snapshot install requires a RestoreSnapshot callback")
	}
	if err := validateSnapshotInstallChunk(chunk, q.Term, r.cfg); err != nil {
		resp := r.responseLocked()
		r.mu.Unlock()
		return resp, err
	}
	if r.snapshotMatchesLocked(chunk) {
		r.role = "follower"
		r.pending = nil
		r.leader = from
		r.heardLeader = time.Now()
		r.activity++
		r.resetElectionLocked()
		r.signalLocked()
		resp := r.snapshotSuccessLocked(chunk, true)
		r.mu.Unlock()
		return resp, nil
	}
	if err := r.validateIncomingSnapshotLocked(chunk); err != nil {
		resp := r.responseLocked()
		r.mu.Unlock()
		return resp, err
	}
	r.role = "follower"
	r.pending = nil
	r.leader = from
	r.heardLeader = time.Now()
	r.activity++
	r.resetElectionLocked()
	r.signalLocked()
	r.mu.Unlock()

	r.snapshotMu.Lock()
	defer r.snapshotMu.Unlock()
	return r.consumeSnapshotChunk(ctx, from, q.Term, chunk)
}

func (r *Node) consumeSnapshotChunk(ctx context.Context, from string, term uint64, chunk *SnapshotInstall) (Response, error) {
	if err := ctx.Err(); err != nil {
		return Response{}, err
	}
	r.mu.Lock()
	if err := r.availableLocked(); err != nil {
		resp := r.responseLocked()
		r.mu.Unlock()
		return resp, err
	}
	if r.role != "follower" || r.leader != from || r.state.Term != term {
		resp := r.responseLocked()
		r.mu.Unlock()
		return resp, ErrNotLeader
	}
	if r.snapshotMatchesLocked(chunk) {
		resp := r.snapshotSuccessLocked(chunk, true)
		r.mu.Unlock()
		return resp, nil
	}
	r.mu.Unlock()

	id := snapshotInstallID(chunk)
	state := r.snapshotInstall
	if state == nil || state.id != id {
		if chunk.Offset != 0 {
			r.dropSnapshotInstall()
			return Response{}, fmt.Errorf("%w: weighted raft snapshot chunk has no matching install", ErrSequence)
		}
		r.dropSnapshotInstall()
		file, err := os.OpenFile(r.snapshotInstallPath(), os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0600)
		if err != nil {
			return Response{}, err
		}
		r.snapshotInstall = &snapshotInstallState{
			id: id, file: file, totalBytes: chunk.TotalBytes,
		}
		state = r.snapshotInstall
	}
	duplicate := chunk.Offset < state.size
	if duplicate {
		if chunk.Offset+int64(len(chunk.Data)) > state.size {
			r.dropSnapshotInstall()
			return Response{}, fmt.Errorf("%w: weighted raft snapshot duplicate crosses staged bytes", ErrSequence)
		}
		existing := make([]byte, len(chunk.Data))
		if _, err := state.file.ReadAt(existing, chunk.Offset); err != nil {
			r.dropSnapshotInstall()
			return Response{}, err
		}
		if weightedBytesChecksum(existing) != chunk.ChunkChecksum {
			r.dropSnapshotInstall()
			return Response{}, fmt.Errorf("%w: weighted raft snapshot retry differs", ErrDiverged)
		}
	} else if chunk.Offset == state.size {
		if err := writeSnapshotChunk(ctx, state.file, chunk.Offset, chunk.Data); err != nil {
			r.dropSnapshotInstall()
			return Response{}, err
		}
		state.size += int64(len(chunk.Data))
	} else {
		r.dropSnapshotInstall()
		return Response{}, fmt.Errorf("%w: weighted raft snapshot chunk gap", ErrSequence)
	}
	if !duplicate && state.size != chunk.Offset+int64(len(chunk.Data)) {
		r.dropSnapshotInstall()
		return Response{}, fmt.Errorf("%w: weighted raft snapshot staged length mismatch", ErrSequence)
	}
	if state.size < state.totalBytes {
		r.mu.Lock()
		resp := r.snapshotSuccessLocked(chunk, false)
		r.mu.Unlock()
		return resp, nil
	}
	return r.finishSnapshotInstall(ctx, from, term, chunk, state)
}

func writeSnapshotChunk(ctx context.Context, file io.WriterAt, offset int64, data []byte) error {
	for len(data) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := file.WriteAt(data, offset)
		if n < 0 || n > len(data) {
			return io.ErrShortWrite
		}
		if n > 0 {
			offset += int64(n)
			data = data[n:]
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

// readSnapshotInstallPayload reads exactly the declared payload once. The
// staging path is private, but stat-before-read and the trailing-byte check keep
// a concurrent or corrupted file from turning os.ReadFile into an unbounded
// allocation. RestoreSnapshot still requires one in-memory payload, bounded by
// MaxSnapshotBytes.
func readSnapshotInstallPayload(path string, size int64, checksum string) ([]byte, error) {
	if size < 0 || size > 1<<30 {
		return nil, errors.New("weighted raft snapshot install payload exceeds the 1 GiB hard limit")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() != size {
		return nil, errors.New("weighted raft snapshot install length mismatch")
	}
	payload := make([]byte, int(size))
	if _, err := io.ReadFull(file, payload); err != nil {
		return nil, fmt.Errorf("read weighted raft snapshot install payload: %w", err)
	}
	var trailing [1]byte
	if n, err := file.Read(trailing[:]); n != 0 || !errors.Is(err, io.EOF) {
		return nil, errors.New("weighted raft snapshot install payload changed during verification")
	}
	if weightedBytesChecksum(payload) != checksum {
		return nil, errors.New("weighted raft snapshot install checksum mismatch")
	}
	return payload, nil
}

func (r *Node) finishSnapshotInstall(ctx context.Context, from string, term uint64, chunk *SnapshotInstall, state *snapshotInstallState) (Response, error) {
	if state.file == nil {
		r.dropSnapshotInstall()
		return Response{}, errors.New("weighted raft snapshot install file is closed")
	}
	if err := state.file.Sync(); err != nil {
		r.dropSnapshotInstall()
		return Response{}, err
	}
	if err := state.file.Close(); err != nil {
		state.file = nil
		r.dropSnapshotInstall()
		return Response{}, err
	}
	state.file = nil
	stagingPath := r.snapshotInstallPath()
	payload, err := readSnapshotInstallPayload(stagingPath, chunk.TotalBytes, chunk.PayloadChecksum)
	if err != nil {
		r.dropSnapshotInstall()
		return Response{}, err
	}
	if err := ctx.Err(); err != nil {
		r.dropSnapshotInstall()
		return Response{}, err
	}
	header := snapshotHeader{
		Format: "compactfs-weighted-raft-snapshot", Version: snapshotFormatVersion,
		ClusterID: r.cfg.ClusterID, NodeID: r.cfg.NodeID, ConfigHash: r.state.ConfigHash,
		Generation: chunk.Generation, LastIncludedIndex: chunk.LastIncludedIndex, LastIncludedTerm: chunk.LastIncludedTerm,
		Commit: chunk.LastIncludedIndex, Applied: chunk.LastIncludedIndex,
		PayloadLength: chunk.TotalBytes, PayloadChecksum: chunk.PayloadChecksum,
	}
	header.Checksum = weightedSnapshotChecksum(header)
	temp, err := stageSnapshotEnvelope(ctx, r.cfg.Directory, header, payload)
	if err != nil {
		r.dropSnapshotInstall()
		return Response{}, err
	}
	r.dropSnapshotInstall() // The staged payload was copied into the verified envelope.
	r.applyMu.Lock()
	defer r.applyMu.Unlock()
	r.mu.Lock()
	if err := r.availableLocked(); err != nil {
		_ = os.Remove(temp)
		resp := r.responseLocked()
		r.mu.Unlock()
		return resp, err
	}
	if r.role != "follower" || r.leader != from || r.state.Term != term {
		_ = os.Remove(temp)
		resp := r.responseLocked()
		r.mu.Unlock()
		return resp, ErrNotLeader
	}
	if r.snapshotMatchesLocked(chunk) {
		_ = os.Remove(temp)
		resp := r.snapshotSuccessLocked(chunk, true)
		r.mu.Unlock()
		return resp, nil
	}
	if err := r.validateIncomingSnapshotLocked(chunk); err != nil {
		_ = os.Remove(temp)
		resp := r.responseLocked()
		r.mu.Unlock()
		return resp, err
	}
	if ctx.Err() != nil {
		_ = os.Remove(temp)
		resp := r.responseLocked()
		r.mu.Unlock()
		return resp, ctx.Err()
	}
	if err := r.publishStagedSnapshotLocked(temp, header); err != nil {
		r.failLocked(err)
		resp := r.responseLocked()
		r.mu.Unlock()
		return resp, err
	}
	r.snapshot = snapshotState{
		Generation: chunk.Generation, LastIncludedIndex: chunk.LastIncludedIndex, LastIncludedTerm: chunk.LastIncludedTerm,
		Commit: chunk.LastIncludedIndex, Applied: chunk.LastIncludedIndex,
		PayloadLength: chunk.TotalBytes, PayloadChecksum: chunk.PayloadChecksum, Checksum: header.Checksum,
	}
	r.restoredSnapshot = snapshotProof{}
	r.verifiedSnapshot = snapshotProof{}
	r.state.Commit = chunk.LastIncludedIndex
	r.last, r.lastTerm = chunk.LastIncludedIndex, chunk.LastIncludedTerm
	r.pendingSnapshot = nil
	r.signalLocked()
	r.mu.Unlock()

	meta := Snapshot{
		Generation: chunk.Generation, LastIncludedIndex: chunk.LastIncludedIndex, LastIncludedTerm: chunk.LastIncludedTerm,
		Commit: chunk.LastIncludedIndex, Applied: chunk.LastIncludedIndex, Payload: payload,
	}
	// Publication is irreversible. Finish the native restore under the node
	// lifecycle even if the caller cancels after the durable publish; another
	// retry or restart must observe a fully restored or fail-closed node.
	restoreCtx, cancelRestore := context.WithTimeout(r.ctx, r.cfg.SnapshotInstallTimeout)
	defer cancelRestore()
	if err := r.cfg.RestoreSnapshot(restoreCtx, meta); err != nil {
		err = fmt.Errorf("restore installed weighted raft snapshot: %w", err)
		r.mu.Lock()
		r.failLocked(err)
		resp := r.responseLocked()
		r.mu.Unlock()
		return resp, err
	}

	r.mu.Lock()
	if r.fatal != nil {
		err := r.fatal
		resp := r.responseLocked()
		r.mu.Unlock()
		return resp, err
	}
	r.restoredSnapshot = r.snapshotProofLocked()
	r.applied = chunk.LastIncludedIndex
	r.markSnapshotVerifiedLocked()
	r.signalLocked()
	if r.state.Commit > r.applied {
		r.notifyApply()
	}
	resp := r.snapshotSuccessLocked(chunk, true)
	r.mu.Unlock()
	return resp, nil
}

func stageSnapshotEnvelope(ctx context.Context, directory string, header snapshotHeader, payload []byte) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	body, err := encodeSnapshotHeader(header)
	if err != nil {
		return "", err
	}
	if int64(len(payload)) != header.PayloadLength || weightedBytesChecksum(payload) != header.PayloadChecksum {
		return "", errors.New("weighted raft snapshot staged payload differs from its header")
	}
	file, err := os.CreateTemp(directory, snapshotInstallEnvelopePrefix+"*")
	if err != nil {
		return "", err
	}
	temp := file.Name()
	ok := false
	defer func() {
		_ = file.Close()
		if !ok {
			_ = os.Remove(temp)
		}
	}()
	if err := file.Chmod(0600); err != nil {
		return "", err
	}
	var prefix [12]byte
	copy(prefix[:8], snapshotMagic[:])
	prefixLen := len(body)
	if prefixLen == 0 || prefixLen > maxSnapshotHeaderSize {
		return "", errors.New("weighted raft snapshot header exceeds limit")
	}
	binary.BigEndian.PutUint32(prefix[8:], uint32(prefixLen))
	if _, err := file.Write(prefix[:]); err != nil {
		return "", err
	}
	if _, err := file.Write(body); err != nil {
		return "", err
	}
	if err := writeSnapshotChunk(ctx, file, int64(len(prefix)+len(body)), payload); err != nil {
		return "", err
	}
	if err := file.Sync(); err != nil {
		return "", err
	}
	if err := file.Close(); err != nil {
		return "", err
	}
	checkHeader, checkFile, err := openSnapshotPayloadFile(temp, int(header.PayloadLength))
	if err != nil {
		return "", err
	}
	defer checkFile.Close()
	if checkHeader != header {
		return "", errors.New("weighted raft snapshot staged envelope header mismatch")
	}
	hasher := xxh3.New128()
	if copied, err := io.CopyN(hasher, checkFile, header.PayloadLength); err != nil || copied != header.PayloadLength {
		return "", errors.Join(errors.New("verify weighted raft snapshot staged payload"), err)
	}
	if fmt.Sprintf("%x", hasher.Sum128().Bytes()) != header.PayloadChecksum {
		return "", errors.New("weighted raft snapshot staged payload checksum mismatch")
	}
	ok = true
	return temp, nil
}

func encodeSnapshotHeader(header snapshotHeader) ([]byte, error) {
	body, err := json.Marshal(header)
	if err != nil {
		return nil, err
	}
	if len(body) == 0 || len(body) > maxSnapshotHeaderSize {
		return nil, errors.New("weighted raft snapshot header exceeds limit")
	}
	return body, nil
}

func (r *Node) publishStagedSnapshotLocked(temp string, header snapshotHeader) error {
	if err := os.Rename(temp, r.snapshotPath()); err != nil {
		_ = os.Remove(temp)
		return err
	}
	if err := utils.SyncDir(r.cfg.Directory); err != nil {
		return err
	}
	body, err := encodeSnapshotHeader(header)
	if err != nil {
		return err
	}
	nextSnapshot := snapshotState{
		Generation: header.Generation, LastIncludedIndex: header.LastIncludedIndex,
		LastIncludedTerm: header.LastIncludedTerm, Commit: header.Commit, Applied: header.Applied,
		PayloadLength: header.PayloadLength, PayloadChecksum: header.PayloadChecksum, Checksum: header.Checksum,
	}
	nextMarker := r.compaction
	markerChanged := false
	if nextMarker.CompactedIndex > 0 {
		nextMarker, err = bindCompactionMarkerAnchor(nextMarker, nextSnapshot)
		if err != nil {
			return err
		}
		markerChanged = true
	}
	var markerBody []byte
	if markerChanged {
		markerBody, err = json.Marshal(nextMarker)
		if err != nil {
			return err
		}
	}
	truncateFrom := header.LastIncludedIndex + 1
	if r.state.Commit < header.LastIncludedIndex {
		truncateFrom = header.LastIncludedIndex
	}
	if err := r.db.Update(func(tx *bolt.Tx) error {
		logs := tx.Bucket(weightedLogBucket)
		cursor := logs.Cursor()
		for key, _ := cursor.Seek(weightedKey(truncateFrom)); key != nil; key, _ = cursor.Next() {
			if err := cursor.Delete(); err != nil {
				return err
			}
		}
		if err := tx.Bucket(weightedSnapshotBucket).Put([]byte("anchor"), body); err != nil {
			return err
		}
		if markerChanged {
			if err := tx.Bucket(weightedCompactionBucket).Put([]byte(compactionMarkerKey), markerBody); err != nil {
				return err
			}
		}
		r.state.Commit = header.LastIncludedIndex
		return r.putHard(tx)
	}); err != nil {
		return err
	}
	if markerChanged {
		r.compaction = nextMarker
	}
	return nil
}

func (r *Node) persistedSnapshotForInstall(term uint64) (snapshotHeader, *os.File, error) {
	r.snapshotMu.Lock()
	defer r.snapshotMu.Unlock()
	r.mu.Lock()
	if r.availableLocked() != nil || r.role != "leader" || r.state.Term != term {
		r.mu.Unlock()
		return snapshotHeader{}, nil, ErrNotLeader
	}
	active := r.snapshot
	r.mu.Unlock()
	if active.Generation == 0 || active.LastIncludedIndex == 0 {
		return snapshotHeader{}, nil, errors.New("weighted raft has no persisted applied snapshot")
	}
	header, file, err := openSnapshotPayloadFile(r.snapshotPath(), r.cfg.MaxSnapshotBytes)
	if err != nil {
		return snapshotHeader{}, nil, err
	}
	if err := header.validate(r.cfg); err != nil {
		_ = file.Close()
		return snapshotHeader{}, nil, err
	}
	if header.Generation != active.Generation || header.LastIncludedIndex != active.LastIncludedIndex ||
		header.LastIncludedTerm != active.LastIncludedTerm || header.Commit != active.Commit ||
		header.Applied != active.Applied || header.PayloadLength != active.PayloadLength ||
		header.PayloadChecksum != active.PayloadChecksum {
		_ = file.Close()
		return snapshotHeader{}, nil, errors.New("live weighted raft snapshot differs from its persisted file")
	}
	return header, file, nil
}

func (r *Node) sendSnapshotToPeer(target string, term uint64, header snapshotHeader, file *os.File) error {
	defer file.Close()
	chunkSize := r.cfg.MaxSnapshotChunkBytes
	for offset := int64(0); ; {
		if err := r.ctx.Err(); err != nil {
			return ErrClosed
		}
		size := int64(chunkSize)
		if remaining := header.PayloadLength - offset; remaining < size {
			size = remaining
		}
		data := make([]byte, int(size))
		if size > 0 {
			if _, err := io.ReadFull(file, data); err != nil {
				return err
			}
		}
		chunk := &SnapshotInstall{
			Generation: header.Generation, LastIncludedIndex: header.LastIncludedIndex,
			LastIncludedTerm: header.LastIncludedTerm, Commit: header.LastIncludedIndex, Applied: header.LastIncludedIndex,
			TotalBytes: header.PayloadLength, Offset: offset, PayloadChecksum: header.PayloadChecksum,
			ChunkChecksum: weightedBytesChecksum(data), Data: data,
		}
		final := offset+size == header.PayloadLength
		resp, err := r.callSnapshotChunk(target, term, chunk, final)
		if err != nil {
			return err
		}
		if final {
			if !resp.Success || resp.NodeID != target || resp.ConfigHash != header.ConfigHash || resp.Term != term ||
				resp.SnapshotGeneration != header.Generation || resp.MatchIndex != header.LastIncludedIndex ||
				resp.Commit < header.LastIncludedIndex {
				return errors.New("weighted raft snapshot install was not acknowledged as durable")
			}
			return nil
		}
		offset += size
	}
}

func (r *Node) callSnapshotChunk(target string, term uint64, chunk *SnapshotInstall, final bool) (Response, error) {
	var lastErr error
	for attempt := 0; attempt < snapshotChunkAttempts; attempt++ {
		if attempt > 0 {
			select {
			case <-r.ctx.Done():
				return Response{}, ErrClosed
			case <-time.After(5 * time.Millisecond):
			}
		}
		r.mu.Lock()
		if r.role != "leader" || r.state.Term != term || r.availableLocked() != nil {
			r.mu.Unlock()
			return Response{}, ErrNotLeader
		}
		configHash := r.state.ConfigHash
		q := r.requestLocked("install_snapshot")
		q.Snapshot = chunk
		r.mu.Unlock()
		timeout := r.cfg.RPCTimeout
		if final {
			timeout = r.cfg.SnapshotInstallTimeout
		}
		ctx, cancel := context.WithTimeout(r.ctx, timeout)
		resp, err := r.cfg.Call(ctx, target, q)
		cancel()
		if err != nil {
			lastErr = err
			continue
		}
		r.mu.Lock()
		if resp.Term > r.state.Term {
			_ = r.stepDownLocked(resp.Term)
		}
		valid := r.role == "leader" && r.state.Term == term && resp.NodeID == target && resp.ConfigHash == configHash &&
			resp.Term == term && resp.Success && resp.SnapshotGeneration == chunk.Generation && (!final || resp.MatchIndex == chunk.LastIncludedIndex)
		r.mu.Unlock()
		if valid {
			return resp, nil
		}
		lastErr = errors.New("weighted raft snapshot chunk rejected")
	}
	if lastErr == nil {
		lastErr = errors.New("weighted raft snapshot chunk failed")
	}
	return Response{}, lastErr
}
