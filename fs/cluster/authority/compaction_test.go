package authority

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

type compactionTestMarker struct {
	CompactedIndex   uint64 `json:"compacted_index"`
	CompactedTerm    uint64 `json:"compacted_term"`
	AnchorGeneration uint64 `json:"anchor_generation"`
	AnchorIndex      uint64 `json:"anchor_index"`
}

type compactionTestWAL struct {
	First       uint64
	Last        uint64
	HasLog      bool
	Marker      compactionTestMarker
	MarkerFound bool
}

func inspectCompactionTestWAL(t *testing.T, directory string) compactionTestWAL {
	t.Helper()
	path := filepath.Join(directory, "authority", "raft", "weighted-raft.db")
	db, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		t.Fatalf("open Raft WAL for inspection: %v", err)
	}
	defer db.Close()
	var got compactionTestWAL
	if err = db.View(func(tx *bolt.Tx) error {
		logs := tx.Bucket([]byte("weighted-raft-log-v1"))
		if logs != nil {
			key, _ := logs.Cursor().First()
			if key != nil {
				if len(key) != 8 {
					return errors.New("Raft WAL key has invalid length")
				}
				got.First, got.HasLog = binary.BigEndian.Uint64(key), true
				key, _ = logs.Cursor().Last()
				got.Last = binary.BigEndian.Uint64(key)
			}
		}
		markers := tx.Bucket([]byte("weighted-raft-compaction-v1"))
		if markers != nil {
			if value := markers.Get([]byte("marker")); value != nil {
				if err := json.Unmarshal(value, &got.Marker); err != nil {
					return err
				}
				got.MarkerFound = true
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("inspect Raft WAL: %v", err)
	}
	return got
}

func closeCompactionTestNode(t *testing.T, node *localSnapshotTestNode) {
	t.Helper()
	if err := node.authority.Close(); err != nil {
		t.Fatal(err)
	}
}

// prepareCompactionTestDirectory builds a snapshot at application sequence 2,
// commits one tail entry at sequence 3, and closes the node. Reopening it must
// restore the snapshot, replay the committed tail and establish the
// process-local verified snapshot proof required by CompactWAL.
func prepareCompactionTestDirectory(t *testing.T, ctx context.Context, directory string) (raft.Snapshot, uint64) {
	t.Helper()
	first := openLocalSnapshotNode(t, ctx, directory, true, false)
	commitLocalSnapshotValue(t, ctx, first.authority, "alpha", "alpha-1")
	commitLocalSnapshotValue(t, ctx, first.authority, "beta", "beta-1")
	waitLocalSnapshotApplied(t, ctx, first.authority, 2)
	snapshot, err := first.authority.CreateLocalSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	commitLocalSnapshotValue(t, ctx, first.authority, "alpha", "alpha-tail")
	waitLocalSnapshotApplied(t, ctx, first.authority, 3)
	tailIndex := first.authority.RaftStatus().Last
	closeCompactionTestNode(t, first)
	return snapshot, tailIndex
}

func TestAuthorityCompactRaftWALRejectsUnverifiedFreshSnapshot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	node := openLocalSnapshotNode(t, ctx, directory, true, false)
	commitLocalSnapshotValue(t, ctx, node.authority, "alpha", "alpha-1")
	commitLocalSnapshotValue(t, ctx, node.authority, "beta", "beta-1")
	waitLocalSnapshotApplied(t, ctx, node.authority, 2)
	if _, err := node.authority.CreateLocalSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	before := node.authority.RaftStatus()

	result, err := node.authority.CompactRaftWAL(ctx)
	if !errors.Is(err, raft.ErrSnapshotUnverified) {
		t.Fatalf("fresh in-process snapshot was accepted for compaction: result=%+v err=%v", result, err)
	}
	after := node.authority.RaftStatus()
	if after.Last != before.Last || after.Commit != before.Commit || after.SnapshotGeneration != before.SnapshotGeneration {
		t.Fatalf("rejected compaction changed Raft state: before=%+v after=%+v", before, after)
	}
	closeCompactionTestNode(t, node)
	wal := inspectCompactionTestWAL(t, directory)
	if wal.MarkerFound || !wal.HasLog || wal.First != 1 || wal.Last != before.Last {
		t.Fatalf("rejected compaction changed the WAL: %+v before=%+v", wal, before)
	}
}

func TestAuthorityCompactRaftWALRestoresSnapshotAndRetainsCommittedTail(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	snapshot, tailIndex := prepareCompactionTestDirectory(t, ctx, directory)

	node := openLocalSnapshotNode(t, ctx, directory, false, true)
	waitLocalSnapshotApplied(t, ctx, node.authority, 3)
	before := node.authority.RaftStatus()
	result, err := node.authority.CompactRaftWAL(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if result.SnapshotGeneration != before.SnapshotGeneration || result.CompactedThrough != snapshot.LastIncludedIndex ||
		result.CompactedTerm != snapshot.LastIncludedTerm || result.RetainedFirst != snapshot.LastIncludedIndex+1 {
		t.Fatalf("unexpected compaction result: %+v snapshot=%+v status=%+v", result, snapshot, before)
	}
	closeCompactionTestNode(t, node)

	wal := inspectCompactionTestWAL(t, directory)
	if !wal.MarkerFound || wal.Marker.CompactedIndex != snapshot.LastIncludedIndex ||
		wal.Marker.CompactedTerm != snapshot.LastIncludedTerm ||
		wal.Marker.AnchorGeneration != snapshot.Generation || wal.Marker.AnchorIndex != snapshot.LastIncludedIndex {
		t.Fatalf("unexpected durable compaction marker: wal=%+v snapshot=%+v", wal, snapshot)
	}
	if !wal.HasLog || wal.First != snapshot.LastIncludedIndex+1 || wal.Last < tailIndex {
		t.Fatalf("compaction did not retain the complete committed tail: wal=%+v snapshot=%+v tail=%d", wal, snapshot, tailIndex)
	}

	reopened := openLocalSnapshotNode(t, ctx, directory, false, true)
	defer closeCompactionTestNode(t, reopened)
	waitLocalSnapshotApplied(t, ctx, reopened.authority, 3)
	if reopened.alpha.marker != 3 || reopened.alpha.value != "alpha-tail" ||
		reopened.beta.marker != 2 || reopened.beta.value != "beta-1" {
		t.Fatalf("native state was not restored from snapshot+tail after compaction: alpha=%d/%q beta=%d/%q",
			reopened.alpha.marker, reopened.alpha.value, reopened.beta.marker, reopened.beta.value)
	}
}

func TestAuthorityCompactRaftWALRejectsFollower(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	directory := t.TempDir()
	a, err := Open(localSnapshotAuthorityConfig(directory))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	domain := &localSnapshotTestDomain{}
	if err = a.Register("alpha", domain.apply); err != nil {
		t.Fatal(err)
	}
	if err = a.RegisterWatermark("alpha", domain.watermark); err != nil {
		t.Fatal(err)
	}
	if err = a.RegisterSnapshotParticipant("alpha", domain.participant()); err != nil {
		t.Fatal(err)
	}
	cfg := localSnapshotRaftConfig(directory)
	cfg.Members = []raft.Member{{ID: "meta", Weight: 1, Priority: 0}, {ID: "peer", Weight: 1, Priority: 1}}
	cfg.Call = func(context.Context, string, raft.Request) (raft.Response, error) {
		return raft.Response{}, errors.New("isolated follower")
	}
	if err = raft.Initialize(cfg); err != nil {
		t.Fatal(err)
	}
	if err = a.StartWeightedRaft(ctx, cfg, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	for {
		status := a.Status()
		if status.Role == Follower && a.RaftStatus().Ready {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("followers never became ready: authority=%+v raft=%+v", status, a.RaftStatus())
		case <-time.After(10 * time.Millisecond):
		}
	}
	before := a.RaftStatus()
	if result, err := a.CompactRaftWAL(ctx); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("follower was admitted to compaction: result=%+v err=%v", result, err)
	}
	after := a.RaftStatus()
	if after.Last != before.Last || after.Commit != before.Commit || after.SnapshotGeneration != before.SnapshotGeneration {
		t.Fatalf("follower rejection changed Raft state: before=%+v after=%+v", before, after)
	}
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	wal := inspectCompactionTestWAL(t, directory)
	if wal.MarkerFound || wal.HasLog {
		t.Fatalf("follower rejection changed the WAL: %+v", wal)
	}
}

func TestAuthorityCompactRaftWALCanceledContextDoesNotDelete(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	snapshot, tailIndex := prepareCompactionTestDirectory(t, ctx, directory)
	node := openLocalSnapshotNode(t, ctx, directory, false, true)
	waitLocalSnapshotApplied(t, ctx, node.authority, 3)

	canceled, stop := context.WithCancel(ctx)
	stop()
	if result, err := node.authority.CompactRaftWAL(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled compaction was admitted: result=%+v err=%v", result, err)
	}
	closeCompactionTestNode(t, node)
	wal := inspectCompactionTestWAL(t, directory)
	if wal.MarkerFound || !wal.HasLog || wal.First != 1 || wal.Last < tailIndex {
		t.Fatalf("canceled compaction deleted WAL bytes: wal=%+v snapshot=%+v tail=%d", wal, snapshot, tailIndex)
	}
}

func TestAuthorityCompactRaftWALIsIdempotentAndDoesNotExpandBoundary(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	snapshot, _ := prepareCompactionTestDirectory(t, ctx, directory)
	node := openLocalSnapshotNode(t, ctx, directory, false, true)
	waitLocalSnapshotApplied(t, ctx, node.authority, 3)

	first, err := node.authority.CompactRaftWAL(ctx)
	if err != nil {
		t.Fatal(err)
	}
	commitLocalSnapshotValue(t, ctx, node.authority, "beta", "beta-later-tail")
	waitLocalSnapshotApplied(t, ctx, node.authority, 4)
	second, err := node.authority.CompactRaftWAL(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if second.CompactedThrough != first.CompactedThrough || second.CompactedThrough != snapshot.LastIncludedIndex ||
		second.CompactedTerm != first.CompactedTerm || second.SnapshotGeneration != first.SnapshotGeneration {
		t.Fatalf("repeat compaction expanded the boundary: first=%+v second=%+v snapshot=%+v", first, second, snapshot)
	}
	closeCompactionTestNode(t, node)
	wal := inspectCompactionTestWAL(t, directory)
	if !wal.MarkerFound || wal.Marker.CompactedIndex != snapshot.LastIncludedIndex ||
		wal.Marker.CompactedTerm != snapshot.LastIncludedTerm ||
		!wal.HasLog || wal.First != snapshot.LastIncludedIndex+1 {
		t.Fatalf("repeat compaction changed the durable boundary: wal=%+v snapshot=%+v", wal, snapshot)
	}

	reopened := openLocalSnapshotNode(t, ctx, directory, false, true)
	defer closeCompactionTestNode(t, reopened)
	waitLocalSnapshotApplied(t, ctx, reopened.authority, 4)
	if reopened.alpha.marker != 3 || reopened.alpha.value != "alpha-tail" ||
		reopened.beta.marker != 4 || reopened.beta.value != "beta-later-tail" {
		t.Fatalf("snapshot+tail after repeat compaction is wrong: alpha=%d/%q beta=%d/%q",
			reopened.alpha.marker, reopened.alpha.value, reopened.beta.marker, reopened.beta.value)
	}
}

func TestAuthorityCompactRaftWALRejectsNativeWatermarkMismatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	snapshot, tailIndex := prepareCompactionTestDirectory(t, ctx, directory)
	node := openLocalSnapshotNode(t, ctx, directory, false, true)
	waitLocalSnapshotApplied(t, ctx, node.authority, 3)

	node.alpha.mu.Lock()
	node.alpha.marker++
	node.alpha.mu.Unlock()
	if result, err := node.authority.CompactRaftWAL(ctx); !errors.Is(err, ErrDiverged) {
		t.Fatalf("native watermark mismatch was admitted: result=%+v err=%v", result, err)
	}
	closeCompactionTestNode(t, node)
	wal := inspectCompactionTestWAL(t, directory)
	if wal.MarkerFound || !wal.HasLog || wal.First != 1 || wal.Last < tailIndex {
		t.Fatalf("watermark rejection changed the WAL: wal=%+v snapshot=%+v", wal, snapshot)
	}
}

func TestAuthorityCompactRaftWALPreservesIntegrityFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	snapshot, tailIndex := prepareCompactionTestDirectory(t, ctx, directory)
	node := openLocalSnapshotNode(t, ctx, directory, false, true)
	waitLocalSnapshotApplied(t, ctx, node.authority, 3)

	path := filepath.Join(directory, "authority", "raft", "weighted-raft.snapshot")
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	var last [1]byte
	if _, err = file.ReadAt(last[:], info.Size()-1); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	last[0] ^= 0xff
	if _, err = file.WriteAt(last[:], info.Size()-1); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err = file.Close(); err != nil {
		t.Fatal(err)
	}

	result, err := node.authority.CompactRaftWAL(ctx)
	if !errors.Is(err, raft.ErrDiverged) || !errors.Is(err, ErrDiverged) {
		t.Fatalf("Raft integrity error was lost at the Authority boundary: result=%+v err=%v", result, err)
	}
	if status := node.authority.RaftStatus(); status.Ready || status.Error == "" {
		t.Fatalf("Raft integrity failure did not fail closed: %+v", status)
	}
	closeCompactionTestNode(t, node)
	wal := inspectCompactionTestWAL(t, directory)
	if wal.MarkerFound || !wal.HasLog || wal.First != 1 || wal.Last < tailIndex {
		t.Fatalf("integrity failure changed the WAL: wal=%+v snapshot=%+v", wal, snapshot)
	}
}
