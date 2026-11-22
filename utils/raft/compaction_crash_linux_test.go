//go:build linux

package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

const (
	compactionCrashModeEnv  = "CPFS_RAFT_COMPACTION_CRASH_MODE"
	compactionCrashDirEnv   = "CPFS_RAFT_COMPACTION_CRASH_DIR"
	compactionCrashReadyEnv = "CPFS_RAFT_COMPACTION_CRASH_READY"
)

// compactionCrashConfig never campaigns: a one-hour election timeout keeps a
// recovered node from appending a leader noop, so the durable WAL, commit and
// snapshot frontier stay exactly what the killed child left behind.
func compactionCrashConfig(directory string, machine *weightedTestMachine) Config {
	cfg := compactionTestConfig(directory, machine, false)
	cfg.ElectionTimeout = time.Hour
	cfg.HeartbeatInterval = time.Minute
	cfg.RPCTimeout = time.Minute
	return cfg
}

// compactionCrashDisk is a raw, Open-free view of the durable files. Reading it
// must never normalize, truncate or otherwise rewrite the database, so callers
// only hold it while no Node is open.
type compactionCrashDisk struct {
	logs        []Entry
	hard        weightedHardState
	anchor      []byte
	marker      []byte
	markerFound bool
}

func readCompactionCrashDisk(t *testing.T, directory string) compactionCrashDisk {
	t.Helper()
	db, err := bolt.Open(filepath.Join(directory, "weighted-raft.db"), 0600, &bolt.Options{Timeout: time.Second, ReadOnly: true})
	if err != nil {
		t.Fatalf("open crashed weighted raft database read-only: %v", err)
	}
	var disk compactionCrashDisk
	err = db.View(func(tx *bolt.Tx) error {
		raw := tx.Bucket(weightedStateBucket).Get([]byte("hard"))
		if raw == nil {
			return errors.New("crashed weighted raft database has no hard state")
		}
		if err := json.Unmarshal(raw, &disk.hard); err != nil {
			return err
		}
		if raw = tx.Bucket(weightedSnapshotBucket).Get([]byte("anchor")); raw != nil {
			disk.anchor = append([]byte(nil), raw...)
		}
		if bucket := tx.Bucket(weightedCompactionBucket); bucket != nil {
			if raw = bucket.Get([]byte(compactionMarkerKey)); raw != nil {
				disk.marker = append([]byte(nil), raw...)
				disk.markerFound = true
			}
		}
		return tx.Bucket(weightedLogBucket).ForEach(func(key, value []byte) error {
			var entry Entry
			if err := json.Unmarshal(value, &entry); err != nil {
				return err
			}
			disk.logs = append(disk.logs, entry)
			return nil
		})
	})
	closeErr := db.Close()
	if err != nil {
		t.Fatalf("read crashed weighted raft database: %v", err)
	}
	if closeErr != nil {
		t.Fatalf("close crashed weighted raft database: %v", closeErr)
	}
	return disk
}

type compactionCrashFixture struct {
	directory     string
	snapshot      Snapshot
	header        snapshotHeader
	snapshotBytes []byte
	data          map[uint64]string
	commit        uint64
	last          uint64
	disk          compactionCrashDisk
}

func prepareCompactionCrashFixture(t *testing.T) compactionCrashFixture {
	t.Helper()
	directory := t.TempDir()
	machine := &weightedTestMachine{data: map[uint64]string{}}
	node := openCompactionNode(t, directory, machine, true)
	for _, payload := range []string{"one", "two", "three"} {
		weightedPropose(t, node, payload)
	}
	snapshot := createCompactionSnapshot(t, node, machine)
	for _, payload := range []string{"tail-a", "tail-b"} {
		weightedPropose(t, node, payload)
	}
	status := node.Status()
	data := machine.snapshot()
	closeCompactionNode(t, node)

	fixture := compactionCrashFixture{
		directory: directory,
		snapshot:  snapshot,
		data:      data,
		commit:    status.Commit,
		last:      status.Last,
	}
	fixture.disk = readCompactionCrashDisk(t, directory)
	if fixture.disk.markerFound {
		t.Fatalf("fixture unexpectedly started with a compaction marker: %+v", fixture.disk.marker)
	}
	if err := json.Unmarshal(fixture.disk.anchor, &fixture.header); err != nil {
		t.Fatalf("decode fixture snapshot anchor: %v", err)
	}
	if fixture.header.Generation != snapshot.Generation || fixture.header.LastIncludedIndex != snapshot.LastIncludedIndex ||
		fixture.header.LastIncludedTerm != snapshot.LastIncludedTerm {
		t.Fatalf("fixture anchor %+v disagrees with snapshot %+v", fixture.header, snapshot)
	}
	raw, err := os.ReadFile(filepath.Join(directory, snapshotFilename))
	if err != nil {
		t.Fatalf("read fixture snapshot file: %v", err)
	}
	fixture.snapshotBytes = raw
	if snapshot.LastIncludedIndex == 0 || snapshot.LastIncludedIndex >= status.Last {
		t.Fatalf("fixture needs a non-empty prefix and retained tail: snapshot=%d last=%d", snapshot.LastIncludedIndex, status.Last)
	}
	if status.Commit != status.Last || len(fixture.disk.logs) == 0 || fixture.disk.logs[0].Index != 1 ||
		fixture.disk.logs[len(fixture.disk.logs)-1].Index != status.Last {
		t.Fatalf("fixture WAL is not a complete committed prefix: status=%+v logs=%v", status, compactionLogIndexesFromEntries(fixture.disk.logs))
	}
	return fixture
}

func compactionLogIndexesFromEntries(entries []Entry) []uint64 {
	indexes := make([]uint64, len(entries))
	for i, entry := range entries {
		indexes[i] = entry.Index
	}
	return indexes
}

func runCompactionCrashChild(t *testing.T, directory, mode, ready string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRaftCompactWALCrashHelper$", "-test.count=1")
	cmd.Env = append(os.Environ(),
		compactionCrashModeEnv+"="+mode,
		compactionCrashDirEnv+"="+directory,
		compactionCrashReadyEnv+"="+ready,
	)
	output, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("compaction crash child timed out: %v\n%s", ctx.Err(), output)
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("compaction crash child did not die from a signal: err=%v\n%s", err, output)
	}
	status, ok := exitErr.ProcessState.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("compaction crash child exit=%v\n%s", exitErr.ProcessState, output)
	}
	if data, readErr := os.ReadFile(ready); readErr != nil || string(data) != "hook-reached" {
		t.Fatalf("compaction crash child never reached its hook before SIGKILL: %q %v\n%s", data, readErr, output)
	}
}

// TestRaftCompactWALCrashHelper is the child-process entry point. It is skipped
// in ordinary runs and deliberately SIGKILLs itself once the requested boundary
// executes, without Close, recovery or defers.
func TestRaftCompactWALCrashHelper(t *testing.T) {
	mode := os.Getenv(compactionCrashModeEnv)
	if mode == "" {
		t.Skip("compaction crash helper")
	}
	directory := os.Getenv(compactionCrashDirEnv)
	ready := os.Getenv(compactionCrashReadyEnv)
	if directory == "" || ready == "" {
		t.Fatal("compaction crash helper environment is incomplete")
	}
	machine := &weightedTestMachine{data: map[uint64]string{}}
	node, err := Open(compactionCrashConfig(directory, machine))
	if err != nil {
		t.Fatal(err)
	}
	if err = node.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	crash := func() {
		if err := os.WriteFile(ready, []byte("hook-reached"), 0600); err != nil {
			t.Fatalf("write crash hook marker: %v", err)
		}
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	}
	switch mode {
	case "before-commit":
		err = node.compactWAL(ctx, func() error {
			crash()
			return errors.New("SIGKILL did not terminate the compaction transaction")
		})
		t.Fatalf("before-commit helper survived SIGKILL: %v", err)
	case "after-commit":
		err = node.compactWALWithHook(ctx, nil, crash)
		t.Fatalf("after-commit helper survived SIGKILL: %v", err)
	default:
		t.Fatalf("unknown compaction crash mode %q", mode)
	}
}

func openCompactionCrashNode(t *testing.T, directory string, machine *weightedTestMachine) *Node {
	t.Helper()
	node, err := Open(compactionCrashConfig(directory, machine))
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func startCompactionCrashNode(t *testing.T, node *Node) {
	t.Helper()
	if err := node.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func assertCompactionCrashDiskEqual(t *testing.T, got, want compactionCrashDisk, stage string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s changed durable state: logs got=%v want=%v markerFound got=%v want=%v hard got=%+v want=%+v anchor got=%x want=%x",
			stage, compactionLogIndexesFromEntries(got.logs), compactionLogIndexesFromEntries(want.logs),
			got.markerFound, want.markerFound, got.hard, want.hard, got.anchor, want.anchor)
	}
}

func assertCompactionCrashSnapshotBytes(t *testing.T, fixture compactionCrashFixture) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(fixture.directory, snapshotFilename))
	if err != nil {
		t.Fatalf("read snapshot after crash: %v", err)
	}
	if !bytes.Equal(raw, fixture.snapshotBytes) {
		t.Fatalf("snapshot file changed: got %d bytes want %d bytes", len(raw), len(fixture.snapshotBytes))
	}
}

func assertCompactionCrashMarker(t *testing.T, disk compactionCrashDisk, fixture compactionCrashFixture) {
	t.Helper()
	if !disk.markerFound {
		t.Fatal("compaction marker missing after durable commit")
	}
	var marker compactionMarker
	if err := json.Unmarshal(disk.marker, &marker); err != nil {
		t.Fatalf("decode compaction marker: %v", err)
	}
	want := compactionMarker{
		Version:          compactionMarkerVersion,
		ClusterID:        "compaction-test",
		NodeID:           "a",
		ConfigHash:       fixture.header.ConfigHash,
		CompactedIndex:   fixture.snapshot.LastIncludedIndex,
		CompactedTerm:    fixture.snapshot.LastIncludedTerm,
		AnchorGeneration: fixture.header.Generation,
		AnchorIndex:      fixture.header.LastIncludedIndex,
		AnchorTerm:       fixture.header.LastIncludedTerm,
		AnchorChecksum:   fixture.header.Checksum,
	}
	want.Checksum = weightedCompactionChecksum(want)
	if !reflect.DeepEqual(marker, want) {
		t.Fatalf("compaction marker fields\n got=%+v\nwant=%+v", marker, want)
	}
	cfg := compactionCrashConfig(fixture.directory, &weightedTestMachine{data: map[uint64]string{}})
	if err := marker.validate(cfg); err != nil {
		t.Fatalf("published compaction marker does not validate: %v", err)
	}
}

func assertCompactionCrashTail(t *testing.T, disk compactionCrashDisk, fixture compactionCrashFixture) {
	t.Helper()
	var want []Entry
	for _, entry := range fixture.disk.logs {
		if entry.Index > fixture.snapshot.LastIncludedIndex {
			want = append(want, entry)
		}
	}
	if len(want) == 0 {
		t.Fatal("fixture has no retained tail")
	}
	if !reflect.DeepEqual(disk.logs, want) {
		t.Fatalf("retained WAL\n got=%v\nwant=%v", compactionLogIndexesFromEntries(disk.logs), compactionLogIndexesFromEntries(want))
	}
}

func assertCompactionCrashOpenState(t *testing.T, node *Node, fixture compactionCrashFixture) {
	t.Helper()
	status := node.Status()
	if status.Ready || status.Commit != fixture.commit || status.Last != fixture.last || status.Applied != fixture.snapshot.LastIncludedIndex {
		t.Fatalf("Open state before Start: %+v, snapshot=%+v commit=%d last=%d", status, fixture.snapshot, fixture.commit, fixture.last)
	}
}

func assertCompactionCrashStarted(t *testing.T, node *Node, machine *weightedTestMachine, fixture compactionCrashFixture) {
	t.Helper()
	status := node.Status()
	if !status.Ready || status.Commit != fixture.commit || status.Last != fixture.last || status.Applied != fixture.commit {
		t.Fatalf("state after Start: %+v, commit=%d last=%d", status, fixture.commit, fixture.last)
	}
	if got := machine.snapshot(); !reflect.DeepEqual(got, fixture.data) {
		t.Fatalf("recovered native data\n got=%v\nwant=%v", got, fixture.data)
	}
	if restores := machine.restoreCount(); restores != 1 {
		t.Fatalf("snapshot restore calls=%d want=1", restores)
	}
	tail := 0
	for _, entry := range fixture.disk.logs {
		if entry.Index > fixture.snapshot.LastIncludedIndex {
			tail++
		}
	}
	machine.mu.Lock()
	calls := machine.calls
	machine.mu.Unlock()
	if calls != tail {
		t.Fatalf("replayed tail commands=%d want=%d", calls, tail)
	}
}

// assertCompactionCrashPreStart opens the crashed node, proves CompactWAL is
// rejected before Start, closes it, and only then inspects the raw database.
func assertCompactionCrashPreStart(t *testing.T, fixture compactionCrashFixture, want compactionCrashDisk) {
	t.Helper()
	machine := &weightedTestMachine{data: map[uint64]string{}}
	node := openCompactionCrashNode(t, fixture.directory, machine)
	assertCompactionCrashOpenState(t, node, fixture)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	err := node.CompactWAL(ctx)
	cancel()
	if !errors.Is(err, ErrNotReady) {
		_ = node.Close()
		t.Fatalf("compaction before Start err=%v want ErrNotReady", err)
	}
	if err := node.Close(); err != nil {
		t.Fatalf("close node after rejected pre-Start compaction: %v", err)
	}
	assertCompactionCrashDiskEqual(t, readCompactionCrashDisk(t, fixture.directory), want, "rejected pre-Start compaction")
}

func TestRaftCompactWALCrashBeforeTransactionCommitRollsBack(t *testing.T) {
	fixture := prepareCompactionCrashFixture(t)
	ready := filepath.Join(fixture.directory, "crash-ready-before-commit")
	runCompactionCrashChild(t, fixture.directory, "before-commit", ready)

	disk := readCompactionCrashDisk(t, fixture.directory)
	assertCompactionCrashDiskEqual(t, disk, fixture.disk, "killed transaction")
	assertCompactionCrashSnapshotBytes(t, fixture)
	assertCompactionCrashPreStart(t, fixture, fixture.disk)

	machine := &weightedTestMachine{data: map[uint64]string{}}
	node := openCompactionCrashNode(t, fixture.directory, machine)
	startCompactionCrashNode(t, node)
	assertCompactionCrashStarted(t, node, machine, fixture)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	err := node.CompactWAL(ctx)
	cancel()
	if err != nil {
		_ = node.Close()
		t.Fatalf("retry compaction after killed transaction: %v", err)
	}
	closeCompactionNode(t, node)

	compacted := readCompactionCrashDisk(t, fixture.directory)
	assertCompactionCrashMarker(t, compacted, fixture)
	assertCompactionCrashTail(t, compacted, fixture)
	if !reflect.DeepEqual(compacted.hard, fixture.disk.hard) || !bytes.Equal(compacted.anchor, fixture.disk.anchor) {
		t.Fatalf("compaction changed hard state or snapshot anchor: hard=%+v anchor=%x", compacted.hard, compacted.anchor)
	}
	assertCompactionCrashSnapshotBytes(t, fixture)

	reopenedMachine := &weightedTestMachine{data: map[uint64]string{}}
	reopened := openCompactionCrashNode(t, fixture.directory, reopenedMachine)
	assertCompactionCrashOpenState(t, reopened, fixture)
	startCompactionCrashNode(t, reopened)
	assertCompactionCrashStarted(t, reopened, reopenedMachine, fixture)
	ctx, cancel = context.WithTimeout(context.Background(), 3*time.Second)
	err = reopened.CompactWAL(ctx)
	cancel()
	if err != nil {
		_ = reopened.Close()
		t.Fatalf("idempotent compaction after restart: %v", err)
	}
	closeCompactionNode(t, reopened)
	assertCompactionCrashDiskEqual(t, readCompactionCrashDisk(t, fixture.directory), compacted, "idempotent compaction")
}

func TestRaftCompactWALCrashAfterTransactionCommitReopens(t *testing.T) {
	fixture := prepareCompactionCrashFixture(t)
	ready := filepath.Join(fixture.directory, "crash-ready-after-commit")
	runCompactionCrashChild(t, fixture.directory, "after-commit", ready)

	committed := readCompactionCrashDisk(t, fixture.directory)
	assertCompactionCrashMarker(t, committed, fixture)
	assertCompactionCrashTail(t, committed, fixture)
	if !reflect.DeepEqual(committed.hard, fixture.disk.hard) || !bytes.Equal(committed.anchor, fixture.disk.anchor) {
		t.Fatalf("compaction changed hard state or snapshot anchor: hard=%+v anchor=%x", committed.hard, committed.anchor)
	}
	assertCompactionCrashSnapshotBytes(t, fixture)
	assertCompactionCrashPreStart(t, fixture, committed)

	machine := &weightedTestMachine{data: map[uint64]string{}}
	node := openCompactionCrashNode(t, fixture.directory, machine)
	startCompactionCrashNode(t, node)
	assertCompactionCrashStarted(t, node, machine, fixture)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	err := node.CompactWAL(ctx)
	cancel()
	if err != nil {
		_ = node.Close()
		t.Fatalf("idempotent compaction after killed process: %v", err)
	}
	closeCompactionNode(t, node)
	assertCompactionCrashDiskEqual(t, readCompactionCrashDisk(t, fixture.directory), committed, "idempotent compaction")

	reopenedMachine := &weightedTestMachine{data: map[uint64]string{}}
	reopened := openCompactionCrashNode(t, fixture.directory, reopenedMachine)
	assertCompactionCrashOpenState(t, reopened, fixture)
	startCompactionCrashNode(t, reopened)
	assertCompactionCrashStarted(t, reopened, reopenedMachine, fixture)
	if status := reopened.Status(); status.Commit != fixture.commit || status.Applied != fixture.commit {
		_ = reopened.Close()
		t.Fatalf("second reopen watermarks: %+v", status)
	}
	closeCompactionNode(t, reopened)
}
