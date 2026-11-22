package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func (m *snapshotTestFSM) installAuditRestoreCount() int {
	_, _, restores := m.view()
	return restores
}

func snapshotInstallAuditConfig(directory string, bootstrap bool, fsm *snapshotTestFSM) Config {
	return Config{
		Directory: directory, ClusterID: "snapshot-install-audit", NodeID: "b",
		Members:   []Member{{ID: "a", Weight: 1, Priority: 1}, {ID: "b", Weight: 1, Priority: 100}},
		Bootstrap: bootstrap,
		Call: func(context.Context, string, Request) (Response, error) {
			return Response{}, errors.New("audit transport disabled")
		},
		Apply: fsm.apply, RestoreSnapshot: fsm.restore,
		ElectionTimeout: 2 * time.Second, HeartbeatInterval: 50 * time.Millisecond, RPCTimeout: 100 * time.Millisecond,
		MaxSnapshotBytes: 1 << 20, MaxSnapshotChunkBytes: 1 << 20,
	}
}

func openSnapshotInstallAuditNode(t *testing.T, cfg Config, start bool) *Node {
	t.Helper()
	node, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if start {
		if err = node.Start(context.Background()); err != nil {
			_ = node.Close()
			t.Fatal(err)
		}
	}
	return node
}

func closeSnapshotInstallAuditNode(t *testing.T, node *Node) {
	t.Helper()
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
}

func snapshotInstallAuditPayload(t *testing.T, generation, last uint64) []byte {
	t.Helper()
	data := make(map[uint64]string, last)
	for index := uint64(1); index <= last; index++ {
		data[index] = fmt.Sprintf("generation-%d-index-%d-%s", generation, index, strings.Repeat("x", 16))
	}
	payload, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func snapshotInstallAuditRequest(node *Node, from string, term, generation, last, lastTerm uint64, payload []byte) Request {
	return Request{
		Operation: "install_snapshot", ClusterID: node.cfg.ClusterID, ConfigHash: node.Status().ConfigHash,
		NodeID: from, Term: term,
		Snapshot: &SnapshotInstall{
			Generation: generation, LastIncludedIndex: last, LastIncludedTerm: lastTerm,
			Commit: last, Applied: last, TotalBytes: int64(len(payload)), Offset: 0,
			PayloadChecksum: weightedBytesChecksum(payload), ChunkChecksum: weightedBytesChecksum(payload),
			Data: append([]byte(nil), payload...),
		},
	}
}

func handleSnapshotInstallAuditRequest(t *testing.T, node *Node, from string, request Request) (Response, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	return node.Handle(ctx, from, request)
}

func appendSnapshotInstallAuditEntries(t *testing.T, node *Node, from string, term, prevIndex, prevTerm, leaderCommit uint64, entries ...Entry) {
	t.Helper()
	for i := range entries {
		entries[i].Checksum = weightedEntryChecksum(entries[i])
	}
	request := Request{
		Operation: "append", ClusterID: node.cfg.ClusterID, ConfigHash: node.Status().ConfigHash,
		NodeID: from, Term: term, PrevLogIndex: prevIndex, PrevLogTerm: prevTerm,
		Entries: entries, LeaderCommit: leaderCommit,
	}
	response, err := handleSnapshotInstallAuditRequest(t, node, from, request)
	if err != nil || !response.Success {
		t.Fatalf("append audit entries: resp=%+v err=%v", response, err)
	}
	weightedWait(t, func() bool { return node.Status().Applied >= leaderCommit })
}

func TestWeightedRaftInstallSnapshotDurableCommitNeverRegresses(t *testing.T) {
	const (
		from  = "a"
		term1 = uint64(1)
	)
	fsm := newSnapshotTestFSM()
	node := openSnapshotInstallAuditNode(t, snapshotInstallAuditConfig(t.TempDir(), true, fsm), true)
	defer closeSnapshotInstallAuditNode(t, node)

	payload5 := snapshotInstallAuditPayload(t, 1, 5)
	response, err := handleSnapshotInstallAuditRequest(t, node, from,
		snapshotInstallAuditRequest(node, from, term1, 1, 5, term1, payload5))
	if err != nil || !response.Success || response.MatchIndex != 5 {
		t.Fatalf("initial install: resp=%+v err=%v", response, err)
	}
	weightedWait(t, func() bool { return node.Status().Applied == 5 })

	appendSnapshotInstallAuditEntries(t, node, from, term1, 5, term1, 8,
		Entry{Index: 6, Term: term1, Kind: "command", Data: []byte("six")},
		Entry{Index: 7, Term: term1, Kind: "command", Data: []byte("seven")},
		Entry{Index: 8, Term: term1, Kind: "command", Data: []byte("eight")},
	)

	// The active snapshot is now behind a higher durable commit. Repeating the
	// exact installed snapshot is a transport shortcut: it may refresh
	// leadership and acknowledge the transmitted cut, but cannot lower commit,
	// applied, term or generation, or act as an Append acknowledgement.
	before := node.Status()
	restoresBefore := fsm.installAuditRestoreCount()
	response, err = handleSnapshotInstallAuditRequest(t, node, from,
		snapshotInstallAuditRequest(node, from, term1, 1, 5, term1, payload5))
	after := node.Status()
	if err != nil || !response.Success || response.VoteGranted || response.MatchIndex != 5 || response.Commit != 8 {
		t.Fatalf("installed-snapshot shortcut: resp=%+v err=%v", response, err)
	}
	if after.Commit != before.Commit || after.Applied != before.Applied || after.Term != before.Term ||
		after.Last != before.Last || after.SnapshotGeneration != before.SnapshotGeneration ||
		after.SnapshotIndex != before.SnapshotIndex || fsm.installAuditRestoreCount() != restoresBefore {
		t.Fatalf("installed-snapshot shortcut changed durable state: before=%+v after=%+v restores=%d/%d",
			before, after, restoresBefore, fsm.installAuditRestoreCount())
	}

	// A snapshot below the local durable commit is rejected without lowering
	// any watermark.
	payload7 := snapshotInstallAuditPayload(t, 2, 7)
	response, err = handleSnapshotInstallAuditRequest(t, node, from,
		snapshotInstallAuditRequest(node, from, term1, 2, 7, term1, payload7))
	if !errors.Is(err, ErrDiverged) {
		t.Fatalf("snapshot below durable commit was not rejected: resp=%+v err=%v", response, err)
	}
	if got := node.Status(); got.Commit != 8 || got.Applied != 8 || got.SnapshotGeneration != 1 || got.SnapshotIndex != 5 {
		t.Fatalf("snapshot below durable commit changed state: %+v", got)
	}

	// The same index with a conflicting term must compare against the durable
	// commit's retained term. A higher request term may legitimately step down,
	// but commit/apply/base remain unchanged.
	payload8 := snapshotInstallAuditPayload(t, 2, 8)
	response, err = handleSnapshotInstallAuditRequest(t, node, from,
		snapshotInstallAuditRequest(node, from, term1+1, 2, 8, term1+1, payload8))
	if !errors.Is(err, ErrDiverged) {
		t.Fatalf("same-index conflicting-term snapshot was not rejected: resp=%+v err=%v", response, err)
	}
	if got := node.Status(); got.Commit != 8 || got.Applied != 8 || got.SnapshotGeneration != 1 || got.SnapshotIndex != 5 {
		t.Fatalf("same-index conflicting-term snapshot changed commit/base: %+v", got)
	}

	// Advance the active generation, then verify that an older generation with
	// an otherwise acceptable index is still rejected.
	payload9 := snapshotInstallAuditPayload(t, 2, 9)
	response, err = handleSnapshotInstallAuditRequest(t, node, from,
		snapshotInstallAuditRequest(node, from, term1+1, 2, 9, term1, payload9))
	if err != nil || !response.Success {
		t.Fatalf("new-generation install: resp=%+v err=%v", response, err)
	}
	appendSnapshotInstallAuditEntries(t, node, from, term1+1, 9, term1, 12,
		Entry{Index: 10, Term: term1 + 1, Kind: "command", Data: []byte("ten")},
		Entry{Index: 11, Term: term1 + 1, Kind: "command", Data: []byte("eleven")},
		Entry{Index: 12, Term: term1 + 1, Kind: "command", Data: []byte("twelve")},
	)
	before = node.Status()
	payload12 := snapshotInstallAuditPayload(t, 1, 12)
	response, err = handleSnapshotInstallAuditRequest(t, node, from,
		snapshotInstallAuditRequest(node, from, term1+1, 1, 12, term1, payload12))
	if !errors.Is(err, ErrDiverged) {
		t.Fatalf("old-generation snapshot was not rejected: resp=%+v err=%v", response, err)
	}
	if got := node.Status(); got.Commit != before.Commit || got.Applied != before.Applied ||
		got.SnapshotGeneration != before.SnapshotGeneration || got.SnapshotIndex != before.SnapshotIndex {
		t.Fatalf("old-generation snapshot changed durable state: before=%+v after=%+v", before, got)
	}
}

func TestWeightedRaftInstallSnapshotCrashPublicationRecovery(t *testing.T) {
	t.Run("file-before-anchor", func(t *testing.T) {
		directory := t.TempDir()
		baseFSM := newSnapshotTestFSM()
		base := openSnapshotInstallAuditNode(t, snapshotInstallAuditConfig(directory, true, baseFSM), false)
		closeSnapshotInstallAuditNode(t, base)
		cfg := snapshotInstallAuditConfig(directory, false, newSnapshotTestFSM())
		payload := snapshotInstallAuditPayload(t, 1, 5)
		header := snapshotHeader{
			Format: "compactfs-weighted-raft-snapshot", Version: snapshotFormatVersion,
			ClusterID: cfg.ClusterID, NodeID: cfg.NodeID, ConfigHash: weightedConfigHash(cfg.ClusterID, cfg.Members),
			Generation: 1, LastIncludedIndex: 5, LastIncludedTerm: 1,
			Commit: 5, Applied: 5, PayloadLength: int64(len(payload)),
			PayloadChecksum: weightedBytesChecksum(payload),
		}
		header.Checksum = weightedSnapshotChecksum(header)
		// This is the post-rename, pre-bbolt crash shape: the complete active
		// envelope and directory sync exist, but anchor/hard still say commit 0.
		if err := publishSnapshot(directory, header, payload); err != nil {
			t.Fatal(err)
		}
		fsm := newSnapshotTestFSM()
		reopened := openSnapshotInstallAuditNode(t, snapshotInstallAuditConfig(directory, false, fsm), false)
		status := reopened.Status()
		if status.Commit != 5 || status.Applied != 5 || status.SnapshotIndex != 5 || status.Ready {
			t.Fatalf("pre-anchor crash recovery regressed commit: %+v", status)
		}
		if err := reopened.Start(context.Background()); err != nil {
			_ = reopened.Close()
			t.Fatal(err)
		}
		if got := reopened.Status(); got.Commit != 5 || got.Applied != 5 || !got.Ready || fsm.installAuditRestoreCount() != 1 {
			t.Fatalf("pre-anchor snapshot was not restored: %+v restores=%d", got, fsm.installAuditRestoreCount())
		}
		closeSnapshotInstallAuditNode(t, reopened)
	})

	t.Run("bbolt-before-native-restore", func(t *testing.T) {
		directory := t.TempDir()
		failingFSM := newSnapshotTestFSM()
		failingFSM.restoreErr = errors.New("injected installed-snapshot restore failure")
		failed := openSnapshotInstallAuditNode(t, snapshotInstallAuditConfig(directory, true, failingFSM), true)
		payload := snapshotInstallAuditPayload(t, 1, 5)
		response, err := handleSnapshotInstallAuditRequest(t, failed, "a",
			snapshotInstallAuditRequest(failed, "a", 1, 1, 5, 1, payload))
		if err == nil {
			_ = failed.Close()
			t.Fatalf("RestoreSnapshot failure was not returned: %+v", response)
		}
		failedStatus := failed.Status()
		if failedStatus.Commit != 5 || failedStatus.SnapshotIndex != 5 || failedStatus.Ready || failedStatus.Error == "" {
			_ = failed.Close()
			t.Fatalf("published install was not fail-closed after native restore failure: %+v", failedStatus)
		}
		closeSnapshotInstallAuditNode(t, failed)

		fsm := newSnapshotTestFSM()
		reopened := openSnapshotInstallAuditNode(t, snapshotInstallAuditConfig(directory, false, fsm), false)
		status := reopened.Status()
		if status.Commit != 5 || status.Applied != 5 || status.SnapshotIndex != 5 || status.Ready {
			_ = reopened.Close()
			t.Fatalf("reopen after restore failure lost durable commit: %+v", status)
		}
		if err := reopened.Start(context.Background()); err != nil {
			_ = reopened.Close()
			t.Fatal(err)
		}
		if got := reopened.Status(); got.Commit != 5 || got.Applied != 5 || !got.Ready || fsm.installAuditRestoreCount() != 1 {
			_ = reopened.Close()
			t.Fatalf("reopen did not restore the published snapshot: %+v restores=%d", got, fsm.installAuditRestoreCount())
		}
		closeSnapshotInstallAuditNode(t, reopened)
	})

	t.Run("orphan-staging-is-retryable", func(t *testing.T) {
		directory := t.TempDir()
		baseFSM := newSnapshotTestFSM()
		base := openSnapshotInstallAuditNode(t, snapshotInstallAuditConfig(directory, true, baseFSM), false)
		closeSnapshotInstallAuditNode(t, base)
		staging := filepath.Join(directory, snapshotInstallFilename)
		envelope := filepath.Join(directory, snapshotInstallEnvelopePrefix+"orphan")
		if err := os.WriteFile(staging, []byte("partial-payload"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(envelope, []byte("unpublished-envelope"), 0600); err != nil {
			t.Fatal(err)
		}
		fsm := newSnapshotTestFSM()
		node := openSnapshotInstallAuditNode(t, snapshotInstallAuditConfig(directory, false, fsm), true)
		for _, path := range []string{staging, envelope} {
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				_ = node.Close()
				t.Fatalf("Open left unpublished install artifact %s: %v", path, err)
			}
		}
		payload := snapshotInstallAuditPayload(t, 1, 5)
		response, err := handleSnapshotInstallAuditRequest(t, node, "a",
			snapshotInstallAuditRequest(node, "a", 1, 1, 5, 1, payload))
		if err != nil || !response.Success || response.MatchIndex != 5 {
			_ = node.Close()
			t.Fatalf("retry after orphaned staging: resp=%+v err=%v", response, err)
		}
		if got := node.Status(); got.Commit != 5 || got.Applied != 5 || got.SnapshotIndex != 5 {
			_ = node.Close()
			t.Fatalf("retry did not install the snapshot: %+v", got)
		}
		closeSnapshotInstallAuditNode(t, node)
	})
}

func TestWeightedRaftInstallSnapshotStagingLossRestartsAtZero(t *testing.T) {
	c := newWeightedHTTPClusterSnapshot(t, []Member{{"a", 1, 10}, {"b", 1, 1}, {"c", 1, 1}}, 257)
	leader := c.leader("a", "b", "c")
	leaderID := leader.cfg.NodeID
	for i := 0; i < 12; i++ {
		weightedPropose(t, leader, "staging-loss-"+strings.Repeat(string(rune('a'+i)), 220))
	}
	snapshot := raftSnapshotNow(t, leader, c.machines[leaderID])
	lagging := ""
	for _, member := range c.members {
		if member.ID != leaderID && lagging == "" {
			lagging = member.ID
		}
	}
	c.stop(lagging)

	var offsetsMu sync.Mutex
	var offsets []int64
	var dropped atomic.Bool
	c.mu.Lock()
	c.requestHook = func(_ context.Context, _ string, target string, req Request) (Request, error) {
		if target == lagging && req.Operation == "install_snapshot" && req.Snapshot != nil {
			offsetsMu.Lock()
			offsets = append(offsets, req.Snapshot.Offset)
			offsetsMu.Unlock()
		}
		return req, nil
	}
	c.responseHook = func(_ context.Context, _ string, target string, req Request, response Response) (Response, error) {
		if target != lagging || req.Operation != "install_snapshot" || req.Snapshot == nil || !response.Success ||
			req.Snapshot.Offset == 0 || req.Snapshot.Offset+int64(len(req.Snapshot.Data)) >= req.Snapshot.TotalBytes ||
			!dropped.CompareAndSwap(false, true) {
			return response, nil
		}
		c.mu.Lock()
		follower := c.nodes[lagging]
		c.mu.Unlock()
		if follower != nil {
			follower.snapshotMu.Lock()
			follower.dropSnapshotInstall()
			follower.snapshotMu.Unlock()
		}
		return response, nil
	}
	c.mu.Unlock()

	c.start(lagging, true)
	weightedWait(t, func() bool {
		status := c.nodes[lagging].Status()
		return status.SnapshotGeneration == snapshot.Generation && status.Applied >= leader.Status().Commit
	})
	if !dropped.Load() {
		t.Fatal("staging loss injection did not run")
	}
	offsetsMu.Lock()
	gotOffsets := append([]int64(nil), offsets...)
	offsetsMu.Unlock()
	zeroes := 0
	retried := false
	for i, offset := range gotOffsets {
		if offset == 0 {
			zeroes++
		}
		if i > 0 && gotOffsets[i-1] == offset {
			retried = true
		}
	}
	if zeroes < 2 || !retried {
		t.Fatalf("whole-staging failure did not restart from offset zero: offsets=%v", gotOffsets)
	}
	if got := c.machines[lagging].snapshot(); !snapshotMapsEqual(got, c.machines[leaderID].snapshot()) {
		t.Fatal("staging-loss retry left a different native state")
	}
}

func snapshotMapsEqual(left, right map[uint64]string) bool {
	if len(left) != len(right) {
		return false
	}
	for index, value := range left {
		if right[index] != value {
			return false
		}
	}
	return true
}

type snapshotShortWriteAt struct {
	data []byte
	max  int
}

func (w *snapshotShortWriteAt) WriteAt(data []byte, offset int64) (int, error) {
	if offset < 0 || offset > int64(len(w.data)) {
		return 0, errors.New("invalid write offset")
	}
	n := len(data)
	if w.max > 0 && n > w.max {
		n = w.max
	}
	copy(w.data[int(offset):], data[:n])
	return n, nil
}

type snapshotFailingWriteAt struct {
	calls int
}

func (w *snapshotFailingWriteAt) WriteAt(data []byte, offset int64) (int, error) {
	w.calls++
	if len(data) == 0 || offset < 0 {
		return 0, errors.New("invalid test write")
	}
	return 1, errors.New("injected short write")
}

type snapshotZeroWriteAt struct{}

func (snapshotZeroWriteAt) WriteAt([]byte, int64) (int, error) { return 0, nil }

func TestWriteSnapshotChunkUsesExplicitOffsets(t *testing.T) {
	data := []byte("chunk-payload")
	target := &snapshotShortWriteAt{data: bytes.Repeat([]byte{0xff}, 3+len(data)), max: 2}
	if err := writeSnapshotChunk(context.Background(), target, 3, data); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(target.data, append([]byte{0xff, 0xff, 0xff}, data...)) {
		t.Fatalf("short writes were not placed at the explicit staging offset: %q", target.data)
	}

	if err := writeSnapshotChunk(context.Background(), snapshotZeroWriteAt{}, 0, []byte("x")); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("zero write did not fail as short write: %v", err)
	}

	failing := &snapshotFailingWriteAt{}
	if err := writeSnapshotChunk(context.Background(), failing, 0, []byte("x")); err == nil || failing.calls != 1 {
		t.Fatalf("write error was not propagated after one attempt: calls=%d err=%v", failing.calls, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := writeSnapshotChunk(ctx, target, 0, []byte("x")); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled context did not stop before the write: %v", err)
	}
}

func TestReadSnapshotInstallPayloadIsExactAndBounded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "payload")
	payload := []byte("exact-payload")
	if err := os.WriteFile(path, append(append([]byte(nil), payload...), 'x'), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readSnapshotInstallPayload(path, int64(len(payload)), weightedBytesChecksum(payload)); err == nil {
		t.Fatal("payload with trailing bytes was accepted")
	}
	if err := os.WriteFile(path, payload, 0600); err != nil {
		t.Fatal(err)
	}
	got, err := readSnapshotInstallPayload(path, int64(len(payload)), weightedBytesChecksum(payload))
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("exact payload read: got=%q err=%v", got, err)
	}
	if _, err := readSnapshotInstallPayload(path, 1<<30+1, weightedBytesChecksum(payload)); err == nil ||
		!strings.Contains(err.Error(), "hard limit") {
		t.Fatalf("payload above one GiB did not hit the allocation hard limit: %v", err)
	}
}
