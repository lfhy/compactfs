package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

type snapshotTestFSM struct {
	mu         sync.Mutex
	data       map[uint64]string
	applied    []uint64
	restores   int
	restoreErr error
}

func newSnapshotTestFSM() *snapshotTestFSM {
	return &snapshotTestFSM{data: map[uint64]string{}}
}

func (m *snapshotTestFSM) apply(_ context.Context, index, _ uint64, data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.data[index]; ok {
		return errors.New("snapshot test command applied twice")
	}
	m.data[index] = string(data)
	m.applied = append(m.applied, index)
	return nil
}

func (m *snapshotTestFSM) capture(context.Context, Snapshot) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return json.Marshal(m.data)
}

func (m *snapshotTestFSM) restore(_ context.Context, snapshot Snapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.restores++
	if m.restoreErr != nil {
		return m.restoreErr
	}
	if snapshot.Payload == nil {
		return errors.New("missing snapshot payload")
	}
	var data map[uint64]string
	if err := json.Unmarshal(snapshot.Payload, &data); err != nil {
		return err
	}
	for index, value := range data {
		if index > snapshot.LastIncludedIndex {
			return errors.New("snapshot supplied a future command")
		}
		m.data[index] = value
	}
	return nil
}

func (m *snapshotTestFSM) view() (map[uint64]string, []uint64, int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data := map[uint64]string{}
	for index, value := range m.data {
		data[index] = value
	}
	return data, append([]uint64(nil), m.applied...), m.restores
}

func snapshotTestConfig(directory string, fsm *snapshotTestFSM, restore bool) Config {
	cfg := Config{
		Directory: directory, ClusterID: "snapshot-test", NodeID: "a",
		Members:         []Member{{ID: "a", Weight: 1, Priority: 100}},
		Bootstrap:       true,
		Apply:           fsm.apply,
		ElectionTimeout: 40 * time.Millisecond, HeartbeatInterval: 10 * time.Millisecond,
		RPCTimeout: 80 * time.Millisecond, MaxSnapshotBytes: 1 << 20,
	}
	if restore {
		cfg.RestoreSnapshot = fsm.restore
	}
	return cfg
}

func openSnapshotTestNode(t *testing.T, directory string, fsm *snapshotTestFSM, bootstrap, restore bool) *Node {
	t.Helper()
	cfg := snapshotTestConfig(directory, fsm, restore)
	cfg.Bootstrap = bootstrap
	node, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = node.Start(context.Background()); err != nil {
		_ = node.Close()
		t.Fatal(err)
	}
	weightedWait(t, func() bool { return node.Status().Role == "leader" })
	return node
}

func closeSnapshotTestNode(t *testing.T, node *Node) {
	t.Helper()
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestRaftSnapshotRestoresAppliedPrefixAndReplaysTail(t *testing.T) {
	directory := t.TempDir()
	firstFSM := newSnapshotTestFSM()
	node := openSnapshotTestNode(t, directory, firstFSM, true, false)
	var last uint64
	for _, payload := range []string{"one", "two", "three"} {
		last = weightedPropose(t, node, payload)
	}
	contextBefore, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	snapshot, err := node.CreateSnapshot(contextBefore, firstFSM.capture)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.LastIncludedIndex != last || snapshot.Applied != last || snapshot.LastIncludedTerm == 0 || snapshot.Generation != 1 {
		t.Fatalf("unexpected applied snapshot metadata: %+v last=%d", snapshot, last)
	}
	for _, payload := range []string{"four", "five"} {
		weightedPropose(t, node, payload)
	}
	before, _, _ := firstFSM.view()
	status := node.Status()
	if status.Commit != status.Applied || status.SnapshotIndex != snapshot.LastIncludedIndex || status.SnapshotGeneration != snapshot.Generation {
		t.Fatalf("snapshot changed live commit/apply boundary: %+v snapshot=%+v", status, snapshot)
	}
	closeSnapshotTestNode(t, node)

	inspected, err := InspectPendingSnapshot(snapshotTestConfig(directory, newSnapshotTestFSM(), true))
	if err != nil {
		t.Fatal(err)
	}
	if inspected == nil || inspected.Generation != snapshot.Generation || inspected.LastIncludedIndex != snapshot.LastIncludedIndex ||
		inspected.Applied != snapshot.Applied || !bytes.Equal(inspected.Payload, snapshot.Payload) {
		t.Fatalf("pending snapshot inspection=%+v want=%+v", inspected, snapshot)
	}

	secondFSM := newSnapshotTestFSM()
	reopened, err := Open(snapshotTestConfig(directory, secondFSM, true))
	if err != nil {
		t.Fatal(err)
	}
	status = reopened.Status()
	if status.Applied != snapshot.LastIncludedIndex || status.SnapshotIndex != snapshot.LastIncludedIndex || status.SnapshotTerm != snapshot.LastIncludedTerm || status.SnapshotGeneration != snapshot.Generation || status.Ready {
		t.Fatalf("reopened snapshot watermark is wrong: %+v snapshot=%+v", status, snapshot)
	}
	if err = reopened.Start(context.Background()); err != nil {
		_ = reopened.Close()
		t.Fatal(err)
	}
	defer closeSnapshotTestNode(t, reopened)
	after, applied, restores := secondFSM.view()
	if restores != 1 || !reflect.DeepEqual(before, after) {
		t.Fatalf("snapshot state or call count changed: restores=%d before=%v after=%v", restores, before, after)
	}
	wantTail := []uint64{snapshot.LastIncludedIndex + 1, snapshot.LastIncludedIndex + 2}
	if !reflect.DeepEqual(applied, wantTail) {
		t.Fatalf("restored prefix was applied again or tail was lost: got=%v want=%v", applied, wantTail)
	}
	if reopened.Status().Applied != reopened.Status().Commit {
		t.Fatalf("committed tail was not applied: %+v", reopened.Status())
	}
}

func TestRaftSnapshotInspectionWithoutCheckpoint(t *testing.T) {
	directory := t.TempDir()
	snapshot, err := InspectPendingSnapshot(snapshotTestConfig(directory, newSnapshotTestFSM(), true))
	if err != nil {
		t.Fatal(err)
	}
	if snapshot != nil {
		t.Fatalf("fresh directory exposed pending snapshot %+v", snapshot)
	}
}

func TestRaftSnapshotCaptureSerializesWithApply(t *testing.T) {
	directory := t.TempDir()
	fsm := newSnapshotTestFSM()
	node := openSnapshotTestNode(t, directory, fsm, true, false)
	defer closeSnapshotTestNode(t, node)
	weightedPropose(t, node, "captured")
	initialApplied := node.Status().Applied
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseCapture := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseCapture()
	result := make(chan struct {
		snapshot Snapshot
		err      error
	}, 1)
	go func() {
		snapshot, err := node.CreateSnapshot(context.Background(), func(ctx context.Context, meta Snapshot) ([]byte, error) {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return fsm.capture(ctx, meta)
		})
		result <- struct {
			snapshot Snapshot
			err      error
		}{snapshot, err}
	}()
	<-entered
	proposalDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, err := node.Propose(ctx, []byte("after-capture"))
		proposalDone <- err
	}()
	select {
	case err := <-proposalDone:
		t.Fatalf("proposal completed while snapshot capture held the apply boundary: %v", err)
	case <-time.After(80 * time.Millisecond):
	}
	if got := node.Status().Applied; got != initialApplied {
		t.Fatalf("uncommitted command leaked into captured apply prefix: %d", got)
	}
	releaseCapture()
	completed := <-result
	if completed.err != nil {
		t.Fatal(completed.err)
	}
	if completed.snapshot.LastIncludedIndex != initialApplied {
		t.Fatalf("snapshot crossed blocked apply: %+v", completed.snapshot)
	}
	if err := <-proposalDone; err != nil {
		t.Fatal(err)
	}
	if node.Status().Applied != initialApplied+1 {
		t.Fatalf("tail did not resume after snapshot capture: %+v", node.Status())
	}
}

func TestRaftSnapshotRejectsCorruptStaleAndUnrestorableFiles(t *testing.T) {
	t.Run("payload checksum", func(t *testing.T) {
		directory := snapshotFixture(t)
		path := filepath.Join(directory, snapshotFilename)
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		body[len(body)-1] ^= 0xff
		if err = os.WriteFile(path, body, 0600); err != nil {
			t.Fatal(err)
		}
		if _, err = Open(snapshotTestConfig(directory, newSnapshotTestFSM(), true)); err == nil {
			t.Fatal("corrupt snapshot payload was accepted")
		}
	})
	t.Run("trailing bytes", func(t *testing.T) {
		directory := snapshotFixture(t)
		path := filepath.Join(directory, snapshotFilename)
		file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = file.Write([]byte("unexpected")); err != nil {
			_ = file.Close()
			t.Fatal(err)
		}
		if err = file.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err = Open(snapshotTestConfig(directory, newSnapshotTestFSM(), true)); err == nil {
			t.Fatal("snapshot with trailing bytes was accepted")
		}
	})
	t.Run("stale generation", func(t *testing.T) {
		directory := t.TempDir()
		fsm := newSnapshotTestFSM()
		node := openSnapshotTestNode(t, directory, fsm, true, false)
		weightedPropose(t, node, "first")
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		first, err := node.CreateSnapshot(ctx, fsm.capture)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(directory, snapshotFilename)
		old, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
		second, err := node.CreateSnapshot(ctx, fsm.capture)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		if second.Generation != first.Generation+1 {
			t.Fatalf("snapshot generation did not advance: first=%+v second=%+v", first, second)
		}
		closeSnapshotTestNode(t, node)
		if err = os.WriteFile(path, old, 0600); err != nil {
			t.Fatal(err)
		}
		if _, err = Open(snapshotTestConfig(directory, newSnapshotTestFSM(), true)); err == nil {
			t.Fatal("stale snapshot generation was accepted")
		}
	})
	t.Run("missing restore callback", func(t *testing.T) {
		directory := snapshotFixture(t)
		if _, err := Open(snapshotTestConfig(directory, newSnapshotTestFSM(), false)); err == nil {
			t.Fatal("snapshot opened without a native restore callback")
		}
	})
	t.Run("anchor without file", func(t *testing.T) {
		directory := snapshotFixture(t)
		if err := os.Remove(filepath.Join(directory, snapshotFilename)); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(snapshotTestConfig(directory, newSnapshotTestFSM(), true)); err == nil {
			t.Fatal("snapshot anchor without its payload file was accepted")
		}
	})
	t.Run("published file before anchor", func(t *testing.T) {
		directory := snapshotFixture(t)
		db, err := bolt.Open(filepath.Join(directory, "weighted-raft.db"), 0600, &bolt.Options{Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		if err = db.Update(func(tx *bolt.Tx) error {
			return tx.Bucket(weightedSnapshotBucket).Delete([]byte("anchor"))
		}); err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		if err = db.Close(); err != nil {
			t.Fatal(err)
		}
		fsm := newSnapshotTestFSM()
		node, err := Open(snapshotTestConfig(directory, fsm, true))
		if err != nil {
			t.Fatal(err)
		}
		if node.Status().SnapshotGeneration == 0 {
			t.Fatal("complete snapshot file was not adopted after a missing anchor")
		}
		if err = node.Start(context.Background()); err != nil {
			_ = node.Close()
			t.Fatal(err)
		}
		if err = node.Close(); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("restore failure", func(t *testing.T) {
		directory := snapshotFixture(t)
		fsm := newSnapshotTestFSM()
		fsm.restoreErr = errors.New("injected native restore failure")
		node, err := Open(snapshotTestConfig(directory, fsm, true))
		if err != nil {
			t.Fatal(err)
		}
		if err = node.Start(context.Background()); err == nil {
			_ = node.Close()
			t.Fatal("native restore failure was ignored")
		}
		if err = node.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestRaftSnapshotFailurePublishesNoCheckpoint(t *testing.T) {
	directory := t.TempDir()
	fsm := newSnapshotTestFSM()
	node := openSnapshotTestNode(t, directory, fsm, true, false)
	weightedPropose(t, node, "durable")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	_, err := node.CreateSnapshot(ctx, func(context.Context, Snapshot) ([]byte, error) {
		return nil, errors.New("injected capture failure")
	})
	cancel()
	if err == nil {
		t.Fatal("capture failure was ignored")
	}
	if _, err = os.Stat(filepath.Join(directory, snapshotFilename)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed capture published a snapshot: %v", err)
	}
	if node.Status().SnapshotIndex != 0 || node.Status().SnapshotGeneration != 0 {
		t.Fatalf("failed capture advanced the live snapshot anchor: %+v", node.Status())
	}
	closeSnapshotTestNode(t, node)
	reopenedFSM := newSnapshotTestFSM()
	var replayed []uint64
	cfg := snapshotTestConfig(directory, reopenedFSM, true)
	cfg.Apply = func(ctx context.Context, index, term uint64, data []byte) error {
		replayed = append(replayed, index)
		return reopenedFSM.apply(ctx, index, term, data)
	}
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = reopened.Start(context.Background()); err != nil {
		_ = reopened.Close()
		t.Fatal(err)
	}
	defer closeSnapshotTestNode(t, reopened)
	if len(replayed) == 0 {
		t.Fatal("failure to capture incorrectly persisted an applied-prefix shortcut")
	}
}

func snapshotFixture(t *testing.T) string {
	t.Helper()
	directory := t.TempDir()
	fsm := newSnapshotTestFSM()
	node := openSnapshotTestNode(t, directory, fsm, true, false)
	weightedPropose(t, node, "snapshot-data")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	if _, err := node.CreateSnapshot(ctx, fsm.capture); err != nil {
		cancel()
		t.Fatal(err)
	}
	cancel()
	closeSnapshotTestNode(t, node)
	return directory
}
