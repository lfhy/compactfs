package raft

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

func compactionTestConfig(directory string, machine *weightedTestMachine, bootstrap bool) Config {
	return Config{
		Directory: directory, ClusterID: "compaction-test", NodeID: "a",
		Members: []Member{{ID: "a", Weight: 1, Priority: 100}}, Bootstrap: bootstrap,
		Apply: machine.apply, RestoreSnapshot: machine.restore,
		ElectionTimeout: 40 * time.Millisecond, HeartbeatInterval: 10 * time.Millisecond,
		RPCTimeout: 80 * time.Millisecond, MaxSnapshotBytes: 1 << 20,
	}
}

func openCompactionNode(t *testing.T, directory string, machine *weightedTestMachine, bootstrap bool) *Node {
	t.Helper()
	node, err := Open(compactionTestConfig(directory, machine, bootstrap))
	if err != nil {
		t.Fatal(err)
	}
	if err = node.Start(context.Background()); err != nil {
		_ = node.Close()
		t.Fatal(err)
	}
	weightedWait(t, func() bool {
		status := node.Status()
		return status.Ready && status.Role == "leader"
	})
	return node
}

func closeCompactionNode(t *testing.T, node *Node) {
	t.Helper()
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
}

func createCompactionSnapshot(t *testing.T, node *Node, machine *weightedTestMachine) Snapshot {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	snapshot, err := node.CreateSnapshot(ctx, machine.capture)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func compactionLogIndexes(t *testing.T, node *Node) []uint64 {
	t.Helper()
	var indexes []uint64
	err := node.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(weightedLogBucket).ForEach(func(key, _ []byte) error {
			if len(key) != 8 {
				return errors.New("bad log key")
			}
			indexes = append(indexes, binary.BigEndian.Uint64(key))
			return nil
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	return indexes
}

func readNodeCompactionMarker(t *testing.T, node *Node) (compactionMarker, bool) {
	t.Helper()
	return compactionMarkerFromDB(t, node.db)
}

func compactionMarkerFromDB(t *testing.T, db *bolt.DB) (compactionMarker, bool) {
	t.Helper()
	var marker compactionMarker
	found := false
	if err := db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(weightedCompactionBucket)
		if bucket == nil {
			return nil
		}
		raw := bucket.Get([]byte(compactionMarkerKey))
		if raw == nil {
			return nil
		}
		found = true
		return json.Unmarshal(raw, &marker)
	}); err != nil {
		t.Fatal(err)
	}
	return marker, found
}

func rewriteCompactionMarker(t *testing.T, directory string, mutate func(*compactionMarker)) {
	t.Helper()
	db, err := bolt.Open(filepath.Join(directory, "weighted-raft.db"), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(weightedCompactionBucket)
		if bucket == nil {
			return errors.New("missing compaction bucket")
		}
		raw := bucket.Get([]byte(compactionMarkerKey))
		if raw == nil {
			return errors.New("missing compaction marker")
		}
		var marker compactionMarker
		if err := json.Unmarshal(raw, &marker); err != nil {
			return err
		}
		mutate(&marker)
		body, err := json.Marshal(marker)
		if err != nil {
			return err
		}
		return bucket.Put([]byte(compactionMarkerKey), body)
	}); err != nil {
		t.Fatal(err)
	}
}

func writeCompactionMarkerRaw(t *testing.T, directory string, body []byte) {
	t.Helper()
	db, err := bolt.Open(filepath.Join(directory, "weighted-raft.db"), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(weightedCompactionBucket).Put([]byte(compactionMarkerKey), body)
	}); err != nil {
		t.Fatal(err)
	}
}

func deleteCompactionLogThrough(t *testing.T, directory string, through uint64) {
	t.Helper()
	db, err := bolt.Open(filepath.Join(directory, "weighted-raft.db"), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = db.Update(func(tx *bolt.Tx) error {
		cursor := tx.Bucket(weightedLogBucket).Cursor()
		for key, _ := cursor.First(); key != nil; key, _ = cursor.Next() {
			if binary.BigEndian.Uint64(key) > through {
				break
			}
			if err := cursor.Delete(); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func deleteCompactionLogIndex(t *testing.T, directory string, index uint64) {
	t.Helper()
	db, err := bolt.Open(filepath.Join(directory, "weighted-raft.db"), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(weightedLogBucket).Delete(weightedKey(index))
	}); err != nil {
		t.Fatal(err)
	}
}

func copyCompactionDirectory(t *testing.T, source string) string {
	t.Helper()
	target := t.TempDir()
	entries, err := os.ReadDir(source)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			t.Fatalf("unexpected directory in raft fixture: %s", entry.Name())
		}
		body, err := os.ReadFile(filepath.Join(source, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(target, entry.Name()), body, 0600); err != nil {
			t.Fatal(err)
		}
	}
	return target
}

func makeCompactedDirectory(t *testing.T, tail int) (string, Snapshot) {
	t.Helper()
	directory := t.TempDir()
	first := &weightedTestMachine{data: map[uint64]string{}}
	node := openCompactionNode(t, directory, first, true)
	for _, payload := range []string{"one", "two", "three"} {
		weightedPropose(t, node, payload)
	}
	snapshot := createCompactionSnapshot(t, node, first)
	for i := 0; i < tail; i++ {
		weightedPropose(t, node, strings.Repeat("tail-", i+1))
	}
	closeCompactionNode(t, node)

	reopened := openCompactionNode(t, directory, &weightedTestMachine{data: map[uint64]string{}}, false)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	err := reopened.CompactWAL(ctx)
	cancel()
	if err != nil {
		_ = reopened.Close()
		t.Fatal(err)
	}
	closeCompactionNode(t, reopened)
	return directory, snapshot
}

func TestRaftCompactWALRequiresVerifiedRestore(t *testing.T) {
	directory := t.TempDir()
	machine := &weightedTestMachine{data: map[uint64]string{}}
	node := openCompactionNode(t, directory, machine, true)
	weightedPropose(t, node, "one")
	weightedPropose(t, node, "two")
	snapshot := createCompactionSnapshot(t, node, machine)

	before := compactionLogIndexes(t, node)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	err := node.CompactWAL(ctx)
	cancel()
	if !errors.Is(err, ErrSnapshotUnverified) {
		t.Fatalf("compaction without a successful restore proof: %v", err)
	}
	if got := compactionLogIndexes(t, node); !reflect.DeepEqual(got, before) {
		t.Fatalf("unverified compaction changed the WAL: before=%v after=%v", before, got)
	}
	closeCompactionNode(t, node)

	reopened := openCompactionNode(t, directory, &weightedTestMachine{data: map[uint64]string{}}, false)
	defer closeCompactionNode(t, reopened)
	ctx, cancel = context.WithTimeout(context.Background(), 3*time.Second)
	err = reopened.CompactWAL(ctx)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	marker, found := readNodeCompactionMarker(t, reopened)
	if !found || marker.CompactedIndex != snapshot.LastIncludedIndex ||
		marker.AnchorGeneration != snapshot.Generation || marker.CompactedTerm != snapshot.LastIncludedTerm {
		t.Fatalf("compaction marker=%+v found=%v snapshot=%+v", marker, found, snapshot)
	}
	for _, index := range compactionLogIndexes(t, reopened) {
		if index <= snapshot.LastIncludedIndex {
			t.Fatalf("compacted prefix index %d remains (snapshot=%d)", index, snapshot.LastIncludedIndex)
		}
	}
}

func TestRaftCompactWALPreservesCommittedAndUncommittedTail(t *testing.T) {
	directory := t.TempDir()
	first := &weightedTestMachine{data: map[uint64]string{}}
	node := openCompactionNode(t, directory, first, true)
	weightedPropose(t, node, "one")
	weightedPropose(t, node, "two")
	snapshot := createCompactionSnapshot(t, node, first)
	closeCompactionNode(t, node)

	machine := &weightedTestMachine{data: map[uint64]string{}}
	node = openCompactionNode(t, directory, machine, false)
	defer closeCompactionNode(t, node)
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	var releaseOnce sync.Once
	releaseApply := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseApply()
	machine.mu.Lock()
	machine.block = release
	machine.entered = entered
	machine.mu.Unlock()

	proposalDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, err := node.Propose(ctx, []byte("committed-unapplied"))
		proposalDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("Apply did not block")
	}
	node.mu.Lock()
	committedIndex := node.last
	term := node.state.Term
	node.mu.Unlock()
	weightedWait(t, func() bool { return node.Status().Commit >= committedIndex })
	if applied := node.Status().Applied; applied >= committedIndex {
		t.Fatalf("test did not create a committed-unapplied entry: commit=%d applied=%d", committedIndex, applied)
	}
	appliedBefore := node.Status().Applied

	node.mu.Lock()
	uncommitted := Entry{Index: committedIndex + 1, Term: term, Kind: "command", Data: []byte("uncommitted-tail")}
	uncommitted.Checksum = weightedEntryChecksum(uncommitted)
	err := node.persistLocked([]Entry{uncommitted}, 0)
	node.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	err = node.CompactWAL(ctx)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	wantIndexes := []uint64{snapshot.LastIncludedIndex + 1, snapshot.LastIncludedIndex + 2, snapshot.LastIncludedIndex + 3}
	if got := compactionLogIndexes(t, node); !reflect.DeepEqual(got, wantIndexes) {
		t.Fatalf("compaction deleted protected tail: got=%v want=%v snapshot=%d", got, wantIndexes, snapshot.LastIncludedIndex)
	}
	status := node.Status()
	if status.Commit != committedIndex || status.Applied != appliedBefore || status.Last != committedIndex+1 {
		t.Fatalf("compaction changed tail watermarks: %+v", status)
	}
	marker, found := readNodeCompactionMarker(t, node)
	if !found || marker.CompactedIndex != snapshot.LastIncludedIndex {
		t.Fatalf("missing compaction marker: %+v", marker)
	}
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	err = node.CompactWAL(ctx)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	if got := compactionLogIndexes(t, node); !reflect.DeepEqual(got, wantIndexes) {
		t.Fatalf("idempotent compaction changed tail: got=%v want=%v", got, wantIndexes)
	}

	releaseApply()
	select {
	case err := <-proposalDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("blocked proposal did not finish")
	}
	weightedWait(t, func() bool { return node.Status().Applied >= committedIndex })
}

func TestRaftCompactWALRestartRestoresSnapshotAndRetainedTail(t *testing.T) {
	directory := t.TempDir()
	first := &weightedTestMachine{data: map[uint64]string{}}
	node := openCompactionNode(t, directory, first, true)
	for _, payload := range []string{"one", "two", "three"} {
		weightedPropose(t, node, payload)
	}
	snapshot := createCompactionSnapshot(t, node, first)
	weightedPropose(t, node, "tail-a")
	weightedPropose(t, node, "tail-b")
	want := first.snapshot()
	closeCompactionNode(t, node)

	beforeCompact := openCompactionNode(t, directory, &weightedTestMachine{data: map[uint64]string{}}, false)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	if err := beforeCompact.CompactWAL(ctx); err != nil {
		cancel()
		_ = beforeCompact.Close()
		t.Fatal(err)
	}
	cancel()
	retained := compactionLogIndexes(t, beforeCompact)
	if len(retained) == 0 {
		_ = beforeCompact.Close()
		t.Fatal("compaction removed the committed tail")
	}
	for _, index := range retained {
		if index <= snapshot.LastIncludedIndex {
			_ = beforeCompact.Close()
			t.Fatalf("compaction retained index %d at or below snapshot %d", index, snapshot.LastIncludedIndex)
		}
	}
	closeCompactionNode(t, beforeCompact)

	restored := &weightedTestMachine{data: map[uint64]string{}}
	reopened := openCompactionNode(t, directory, restored, false)
	defer closeCompactionNode(t, reopened)
	if got := restored.snapshot(); !reflect.DeepEqual(got, want) {
		t.Fatalf("restart after compaction lost snapshot or tail\n got=%v\nwant=%v", got, want)
	}
	if got := restored.restoreCount(); got != 1 {
		t.Fatalf("restart restore count=%d want=1", got)
	}
	status := reopened.Status()
	if status.SnapshotGeneration != snapshot.Generation || status.SnapshotIndex != snapshot.LastIncludedIndex ||
		status.Applied < status.SnapshotIndex || status.Commit < status.SnapshotIndex {
		t.Fatalf("restart watermarks after compaction: %+v snapshot=%+v", status, snapshot)
	}
}

func TestRaftCompactWALOldDatabaseWithoutMarkerCompatibility(t *testing.T) {
	t.Run("snapshot covers missing prefix", func(t *testing.T) {
		directory := t.TempDir()
		machine := &weightedTestMachine{data: map[uint64]string{}}
		node := openCompactionNode(t, directory, machine, true)
		weightedPropose(t, node, "one")
		weightedPropose(t, node, "two")
		snapshot := createCompactionSnapshot(t, node, machine)
		weightedPropose(t, node, "tail")
		want := machine.snapshot()
		closeCompactionNode(t, node)

		deleteCompactionLogThrough(t, directory, snapshot.LastIncludedIndex)
		db, err := bolt.Open(filepath.Join(directory, "weighted-raft.db"), 0600, &bolt.Options{Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		if marker, found := compactionMarkerFromDB(t, db); found {
			_ = db.Close()
			t.Fatalf("legacy fixture unexpectedly has marker %+v", marker)
		}
		_ = db.Close()

		restored := &weightedTestMachine{data: map[uint64]string{}}
		reopened := openCompactionNode(t, directory, restored, false)
		defer closeCompactionNode(t, reopened)
		if got := restored.snapshot(); !reflect.DeepEqual(got, want) {
			t.Fatalf("legacy snapshot-covered prefix lost state\n got=%v\nwant=%v", got, want)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		err = reopened.CompactWAL(ctx)
		cancel()
		if err != nil {
			t.Fatalf("legacy missing prefix with snapshot coverage was rejected: %v", err)
		}
	})

	t.Run("missing prefix without snapshot", func(t *testing.T) {
		directory := t.TempDir()
		machine := &weightedTestMachine{data: map[uint64]string{}}
		node := openCompactionNode(t, directory, machine, true)
		weightedPropose(t, node, "one")
		weightedPropose(t, node, "two")
		closeCompactionNode(t, node)
		deleteCompactionLogIndex(t, directory, 1)
		if reopened, err := Open(compactionTestConfig(directory, &weightedTestMachine{data: map[uint64]string{}}, false)); err == nil {
			_ = reopened.Close()
			t.Fatal("missing prefix without snapshot coverage was accepted")
		}
	})
}

func TestRaftCompactWALOpenRejectsInvalidMarkerState(t *testing.T) {
	base, _ := makeCompactedDirectory(t, 4)
	for _, test := range []struct {
		name   string
		mutate func(t *testing.T, directory string)
	}{
		{
			name: "bad marker checksum",
			mutate: func(t *testing.T, directory string) {
				rewriteCompactionMarker(t, directory, func(marker *compactionMarker) {
					marker.Checksum = strings.Repeat("0", 32)
				})
			},
		},
		{
			name: "empty marker value",
			mutate: func(t *testing.T, directory string) {
				writeCompactionMarkerRaw(t, directory, nil)
			},
		},
		{
			name: "compacted term exceeds anchor term",
			mutate: func(t *testing.T, directory string) {
				rewriteCompactionMarker(t, directory, func(marker *compactionMarker) {
					marker.AnchorTerm = marker.CompactedTerm - 1
					marker.Checksum = weightedCompactionChecksum(*marker)
				})
			},
		},
		{
			name: "stale generation",
			mutate: func(t *testing.T, directory string) {
				rewriteCompactionMarker(t, directory, func(marker *compactionMarker) {
					marker.AnchorGeneration++
					marker.Checksum = weightedCompactionChecksum(*marker)
				})
			},
		},
		{
			name: "anchor checksum mismatch",
			mutate: func(t *testing.T, directory string) {
				rewriteCompactionMarker(t, directory, func(marker *compactionMarker) {
					marker.AnchorChecksum = weightedBytesChecksum([]byte("wrong-anchor"))
					marker.Checksum = weightedCompactionChecksum(*marker)
				})
			},
		},
		{
			name: "missing snapshot",
			mutate: func(t *testing.T, directory string) {
				if err := os.Remove(filepath.Join(directory, snapshotFilename)); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "compacted prefix remains",
			mutate: func(t *testing.T, directory string) {
				marker := readCompactionMarkerFromDirectory(t, directory)
				entry := Entry{Index: 1, Term: 1, Kind: "command", Data: []byte("old-prefix")}
				entry.Checksum = weightedEntryChecksum(entry)
				db, err := bolt.Open(filepath.Join(directory, "weighted-raft.db"), 0600, &bolt.Options{Timeout: time.Second})
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				body, err := json.Marshal(entry)
				if err != nil {
					t.Fatal(err)
				}
				if err = db.Update(func(tx *bolt.Tx) error {
					return tx.Bucket(weightedLogBucket).Put(weightedKey(1), body)
				}); err != nil {
					t.Fatal(err)
				}
				if marker.CompactedIndex < 1 {
					t.Fatalf("unexpected marker %+v", marker)
				}
			},
		},
		{
			name: "tail gap",
			mutate: func(t *testing.T, directory string) {
				marker := readCompactionMarkerFromDirectory(t, directory)
				deleteCompactionLogIndex(t, directory, marker.CompactedIndex+2)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			directory := copyCompactionDirectory(t, base)
			test.mutate(t, directory)
			node, err := Open(compactionTestConfig(directory, &weightedTestMachine{data: map[uint64]string{}}, false))
			if err == nil {
				_ = node.Close()
				t.Fatal("invalid compaction marker state was accepted")
			}
		})
	}
}

func readCompactionMarkerFromDirectory(t *testing.T, directory string) compactionMarker {
	t.Helper()
	db, err := bolt.Open(filepath.Join(directory, "weighted-raft.db"), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	marker, found := compactionMarkerFromDB(t, db)
	if !found {
		t.Fatal("missing compaction marker")
	}
	return marker
}

func TestRaftCompactWALTransactionErrorRollsBack(t *testing.T) {
	directory := t.TempDir()
	first := &weightedTestMachine{data: map[uint64]string{}}
	node := openCompactionNode(t, directory, first, true)
	weightedPropose(t, node, "one")
	weightedPropose(t, node, "two")
	snapshot := createCompactionSnapshot(t, node, first)
	weightedPropose(t, node, "tail")
	closeCompactionNode(t, node)

	machine := &weightedTestMachine{data: map[uint64]string{}}
	node = openCompactionNode(t, directory, machine, false)
	defer closeCompactionNode(t, node)
	before := compactionLogIndexes(t, node)
	injected := errors.New("injected compaction transaction failure")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	err := node.compactWAL(ctx, func() error { return injected })
	cancel()
	if !errors.Is(err, injected) {
		t.Fatalf("transaction failure was not returned: %v", err)
	}
	if got := compactionLogIndexes(t, node); !reflect.DeepEqual(got, before) {
		t.Fatalf("failed transaction did not roll back log deletion: before=%v after=%v", before, got)
	}
	if marker, found := readNodeCompactionMarker(t, node); found {
		t.Fatalf("failed transaction published marker %+v", marker)
	}
	if !node.Status().Ready {
		t.Fatalf("transaction rollback failed closed the node: %+v", node.Status())
	}
	weightedPropose(t, node, "after-rollback")

	ctx, cancel = context.WithTimeout(context.Background(), 3*time.Second)
	err = node.CompactWAL(ctx)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	marker, found := readNodeCompactionMarker(t, node)
	if !found || marker.CompactedIndex != snapshot.LastIncludedIndex {
		t.Fatalf("retry after rollback marker=%+v found=%v", marker, found)
	}
}

func TestRaftCompactWALIntegrityErrorFailsClosed(t *testing.T) {
	directory := t.TempDir()
	first := &weightedTestMachine{data: map[uint64]string{}}
	node := openCompactionNode(t, directory, first, true)
	weightedPropose(t, node, "one")
	weightedPropose(t, node, "two")
	createCompactionSnapshot(t, node, first)
	weightedPropose(t, node, "tail")
	closeCompactionNode(t, node)

	node = openCompactionNode(t, directory, &weightedTestMachine{data: map[uint64]string{}}, false)
	before := compactionLogIndexes(t, node)
	integrity := fmt.Errorf("%w: injected persistent integrity failure", ErrSequence)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	err := node.compactWAL(ctx, func() error { return integrity })
	cancel()
	if !errors.Is(err, ErrSequence) {
		t.Fatalf("integrity failure was not returned: %v", err)
	}
	if got := compactionLogIndexes(t, node); !reflect.DeepEqual(got, before) {
		t.Fatalf("integrity transaction did not roll back log deletion: before=%v after=%v", before, got)
	}
	if marker, found := readNodeCompactionMarker(t, node); found {
		t.Fatalf("integrity transaction published marker %+v", marker)
	}
	if status := node.Status(); status.Ready || status.Error == "" {
		t.Fatalf("integrity failure did not poison the node: %+v", status)
	}
	closeCompactionNode(t, node)
}

func TestRaftCompactWALVerifiesSnapshotBeforeMutation(t *testing.T) {
	directory := t.TempDir()
	first := &weightedTestMachine{data: map[uint64]string{}}
	node := openCompactionNode(t, directory, first, true)
	weightedPropose(t, node, "one")
	weightedPropose(t, node, "two")
	createCompactionSnapshot(t, node, first)
	weightedPropose(t, node, "tail")
	closeCompactionNode(t, node)

	node = openCompactionNode(t, directory, &weightedTestMachine{data: map[uint64]string{}}, false)
	before := compactionLogIndexes(t, node)
	path := filepath.Join(directory, snapshotFilename)
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	tampered := append([]byte(nil), body...)
	tampered[len(tampered)-1] ^= 0xff
	if err = os.WriteFile(path, tampered, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	err = node.CompactWAL(ctx)
	cancel()
	if err == nil {
		t.Fatal("compaction accepted a tampered snapshot payload")
	}
	if got := compactionLogIndexes(t, node); !reflect.DeepEqual(got, before) {
		t.Fatalf("failed snapshot verification changed the WAL: before=%v after=%v", before, got)
	}
	if marker, found := readNodeCompactionMarker(t, node); found {
		t.Fatalf("failed snapshot verification published marker %+v", marker)
	}
	if status := node.Status(); status.Ready {
		t.Fatalf("snapshot integrity failure left the node ready: %+v", status)
	}
	closeCompactionNode(t, node)

	if err = os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	reopened := openCompactionNode(t, directory, &weightedTestMachine{data: map[uint64]string{}}, false)
	defer closeCompactionNode(t, reopened)
	ctx, cancel = context.WithTimeout(context.Background(), 3*time.Second)
	err = reopened.CompactWAL(ctx)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
}

func TestRaftCompactWALAfterInstallSnapshot(t *testing.T) {
	fsm := newSnapshotTestFSM()
	directory := t.TempDir()
	node := openSnapshotInstallAuditNode(t, snapshotInstallAuditConfig(directory, true, fsm), true)
	defer closeSnapshotInstallAuditNode(t, node)

	payload := snapshotInstallAuditPayload(t, 1, 5)
	response, err := handleSnapshotInstallAuditRequest(t, node, "a",
		snapshotInstallAuditRequest(node, "a", 1, 1, 5, 1, payload))
	if err != nil || !response.Success {
		t.Fatalf("install snapshot: resp=%+v err=%v", response, err)
	}
	appendSnapshotInstallAuditEntries(t, node, "a", 1, 5, 1, 7,
		Entry{Index: 6, Term: 1, Kind: "command", Data: []byte("six")},
		Entry{Index: 7, Term: 1, Kind: "command", Data: []byte("seven")},
	)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	err = node.CompactWAL(ctx)
	cancel()
	if err != nil {
		t.Fatalf("compaction after InstallSnapshot: %v", err)
	}
	if got, want := compactionLogIndexes(t, node), []uint64{6, 7}; !reflect.DeepEqual(got, want) {
		t.Fatalf("InstallSnapshot compaction retained wrong tail: got=%v want=%v", got, want)
	}
	marker, found := readNodeCompactionMarker(t, node)
	if !found || marker.AnchorGeneration != 1 || marker.CompactedIndex != 5 || marker.CompactedTerm != 1 {
		t.Fatalf("InstallSnapshot compaction marker=%+v found=%v", marker, found)
	}
}

func TestRaftCompactWALMarkerTracksNewSnapshot(t *testing.T) {
	directory, oldSnapshot := makeCompactedDirectory(t, 1)
	machine := &weightedTestMachine{data: map[uint64]string{}}
	node := openCompactionNode(t, directory, machine, false)
	newer := createCompactionSnapshot(t, node, machine)
	if newer.Generation <= oldSnapshot.Generation {
		t.Fatalf("new snapshot did not advance generation: old=%+v new=%+v", oldSnapshot, newer)
	}
	closeCompactionNode(t, node)

	reopened := openCompactionNode(t, directory, &weightedTestMachine{data: map[uint64]string{}}, false)
	defer closeCompactionNode(t, reopened)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	err := reopened.CompactWAL(ctx)
	cancel()
	if err != nil {
		t.Fatalf("marker after newer snapshot: %v", err)
	}
	marker, found := readNodeCompactionMarker(t, reopened)
	if !found || marker.AnchorGeneration != newer.Generation || marker.AnchorIndex != newer.LastIncludedIndex {
		t.Fatalf("marker was not advanced to the current verified snapshot: marker=%+v newer=%+v", marker, newer)
	}
}

func TestRaftCompactWALAdoptsPublishedFileBeforeMarkerAnchor(t *testing.T) {
	directory, _ := makeCompactedDirectory(t, 2)
	path := filepath.Join(directory, snapshotFilename)
	header, payload, exists, err := readSnapshotFile(path, 1<<20)
	if err != nil || !exists {
		t.Fatalf("read active snapshot: exists=%v err=%v", exists, err)
	}
	next := header
	next.Generation++
	next.Checksum = weightedSnapshotChecksum(next)
	// Simulate the post-rename, pre-bbolt crash window. Open must adopt the
	// complete file and move the compaction marker's anchor in the same repair
	// transaction instead of treating the older marker as authoritative.
	if err = publishSnapshot(directory, next, payload); err != nil {
		t.Fatal(err)
	}
	node, err := Open(compactionTestConfig(directory, &weightedTestMachine{data: map[uint64]string{}}, false))
	if err != nil {
		t.Fatal(err)
	}
	defer closeCompactionNode(t, node)
	if status := node.Status(); status.SnapshotGeneration != next.Generation || status.SnapshotIndex != next.LastIncludedIndex {
		t.Fatalf("published file was not adopted: %+v want generation=%d index=%d", status, next.Generation, next.LastIncludedIndex)
	}
	marker, found := readNodeCompactionMarker(t, node)
	if !found || marker.AnchorGeneration != next.Generation || marker.AnchorIndex != next.LastIncludedIndex {
		t.Fatalf("file-only publication did not refresh marker anchor: marker=%+v next=%+v", marker, next)
	}
}
