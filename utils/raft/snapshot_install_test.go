package raft

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func raftSnapshotNow(t *testing.T, node *Node, machine *weightedTestMachine) Snapshot {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	snapshot, err := node.CreateSnapshot(ctx, machine.capture)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func TestWeightedRaftInstallSnapshotEmptyFollowerCatchesUp(t *testing.T) {
	c := newWeightedHTTPClusterSnapshot(t, []Member{{"a", 1, 10}, {"b", 1, 1}, {"c", 1, 1}}, 257)
	leader := c.leader("a", "b", "c")
	leaderID := leader.cfg.NodeID
	for i := 0; i < 12; i++ {
		weightedPropose(t, leader, "before-snapshot-"+strings.Repeat(string(rune('a'+i)), 180))
	}
	snapshot := raftSnapshotNow(t, leader, c.machines[leaderID])
	var lagging string
	for _, member := range c.members {
		if member.ID != leaderID && lagging == "" {
			lagging = member.ID
		}
	}
	c.stop(lagging)
	for i := 0; i < 4; i++ {
		weightedPropose(t, leader, "tail-after-snapshot-"+string(rune('a'+i)))
	}
	want := c.machines[leaderID].snapshot()
	beforeRestores := c.machines[lagging].restoreCount()
	var snapshotVote atomic.Bool
	c.mu.Lock()
	c.responseHook = func(_ context.Context, _ string, target string, req Request, resp Response) (Response, error) {
		if target == lagging && req.Operation == "install_snapshot" && resp.Success && resp.VoteGranted {
			snapshotVote.Store(true)
		}
		return resp, nil
	}
	c.mu.Unlock()
	c.start(lagging, true)
	weightedWait(t, func() bool {
		status := c.nodes[lagging].Status()
		return status.VotingReady && status.Commit >= leader.Status().Commit && status.Applied >= leader.Status().Commit
	})
	if got := c.machines[lagging].snapshot(); !reflect.DeepEqual(got, want) {
		t.Fatalf("installed follower state differs\n got=%v\nwant=%v", got, want)
	}
	status := c.nodes[lagging].Status()
	if status.SnapshotGeneration != snapshot.Generation || status.SnapshotIndex != snapshot.LastIncludedIndex || status.SnapshotTerm != snapshot.LastIncludedTerm {
		t.Fatalf("installed snapshot metadata=%+v snapshot=%+v", status, snapshot)
	}
	if c.machines[lagging].restoreCount() <= beforeRestores {
		t.Fatal("installed snapshot did not invoke RestoreSnapshot")
	}
	if snapshotVote.Load() {
		t.Fatal("InstallSnapshot response was exposed as a vote")
	}
	c.mu.Lock()
	chunks := append([]int(nil), c.installChunks[lagging]...)
	c.mu.Unlock()
	multiple := len(chunks) > 1
	for _, size := range chunks {
		if size > 257 || size < 0 {
			t.Fatalf("snapshot chunk exceeded configured bound: %v", chunks)
		}
	}
	if !multiple {
		t.Fatalf("snapshot was not transferred in bounded chunks: %v", chunks)
	}
	index := weightedPropose(t, leader, "after-install-commit")
	weightedWait(t, func() bool {
		return c.nodes[lagging].Status().Applied >= index && c.machines[lagging].snapshot()[index] == "after-install-commit"
	})
	expected := c.machines[lagging].snapshot()
	c.stop(lagging)
	c.start(lagging, false)
	weightedWait(t, func() bool {
		status := c.nodes[lagging].Status()
		return status.VotingReady && status.Applied >= index && reflect.DeepEqual(c.machines[lagging].snapshot(), expected)
	})
	if c.machines[lagging].restoreCount() == 0 {
		t.Fatal("restarted installed follower did not restore its durable snapshot")
	}
}

func TestWeightedRaftInstallSnapshotRetriesCorruptionOversizeAndCancellation(t *testing.T) {
	for _, mode := range []string{"corrupt", "oversize", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			c := newWeightedHTTPClusterSnapshot(t, []Member{{"a", 1, 10}, {"b", 1, 1}, {"c", 1, 1}}, 700)
			leader := c.leader("a", "b", "c")
			leaderID := leader.cfg.NodeID
			for i := 0; i < 8; i++ {
				weightedPropose(t, leader, "payload-"+strings.Repeat(string(rune('a'+i)), 240))
			}
			snapshot := raftSnapshotNow(t, leader, c.machines[leaderID])
			lagging := ""
			for _, member := range c.members {
				if member.ID != leaderID && lagging == "" {
					lagging = member.ID
				}
			}
			c.stop(lagging)
			var injected atomic.Bool
			var delayed atomic.Bool
			c.mu.Lock()
			c.requestHook = func(ctx context.Context, _ string, target string, req Request) (Request, error) {
				if target != lagging || req.Operation != "install_snapshot" || req.Snapshot == nil || req.Snapshot.Offset == 0 {
					return req, nil
				}
				if !injected.CompareAndSwap(false, true) {
					return req, nil
				}
				switch mode {
				case "corrupt":
					req.Snapshot.Data = append([]byte(nil), req.Snapshot.Data...)
					req.Snapshot.Data[0] ^= 0xff
					return req, nil
				case "oversize":
					req.Snapshot.Data = append(req.Snapshot.Data, make([]byte, 701)...)
					req.Snapshot.ChunkChecksum = weightedBytesChecksum(req.Snapshot.Data)
					return req, nil
				case "cancel":
					delayed.Store(true)
					<-ctx.Done()
					return Request{}, ctx.Err()
				default:
					return req, nil
				}
			}
			c.mu.Unlock()
			c.start(lagging, true)
			weightedWait(t, func() bool {
				status := c.nodes[lagging].Status()
				return status.SnapshotGeneration >= snapshot.Generation && status.Applied >= leader.Status().Commit
			})
			if mode == "cancel" && !delayed.Load() {
				t.Fatal("cancellation injection did not run")
			}
			if got := c.machines[lagging].snapshot(); !reflect.DeepEqual(got, c.machines[leaderID].snapshot()) {
				t.Fatalf("%s install retry left wrong native state", mode)
			}
		})
	}
}

func TestWeightedRaftInstallSnapshotRetriesLostChunkAcknowledgement(t *testing.T) {
	c := newWeightedHTTPClusterSnapshot(t, []Member{{"a", 1, 10}, {"b", 1, 1}, {"c", 1, 1}}, 512)
	leader := c.leader("a", "b", "c")
	leaderID := leader.cfg.NodeID
	for i := 0; i < 10; i++ {
		weightedPropose(t, leader, "lost-ack-"+strings.Repeat(string(rune('a'+i)), 240))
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
	var lost atomic.Bool
	c.mu.Lock()
	c.responseHook = func(_ context.Context, _ string, target string, req Request, resp Response) (Response, error) {
		if target != lagging || req.Operation != "install_snapshot" || req.Snapshot == nil || !resp.Success {
			return resp, nil
		}
		offsetsMu.Lock()
		offsets = append(offsets, req.Snapshot.Offset)
		offsetsMu.Unlock()
		if req.Snapshot.Offset > 0 && lost.CompareAndSwap(false, true) {
			return Response{}, errors.New("drop snapshot chunk response")
		}
		return resp, nil
	}
	c.mu.Unlock()
	c.start(lagging, true)
	weightedWait(t, func() bool {
		status := c.nodes[lagging].Status()
		return status.SnapshotGeneration == snapshot.Generation && status.Applied >= leader.Status().Commit
	})
	if !lost.Load() {
		t.Fatal("lost-response injection did not run")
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
	if zeroes != 1 {
		t.Fatalf("lost response restarted the snapshot instead of retrying one chunk: offsets=%v", gotOffsets)
	}
	if !retried {
		t.Fatalf("no chunk retry was exercised: offsets=%v", gotOffsets)
	}
	if got := c.machines[lagging].snapshot(); !reflect.DeepEqual(got, c.machines[leaderID].snapshot()) {
		t.Fatal("lost acknowledgement retry left wrong native state")
	}
}

func TestWeightedRaftInstallSnapshotRepeatedInstallIsIdempotent(t *testing.T) {
	c := newWeightedHTTPClusterSnapshot(t, []Member{{"a", 1, 10}, {"b", 1, 1}, {"c", 1, 1}}, 512)
	leader := c.leader("a", "b", "c")
	leaderID := leader.cfg.NodeID
	for i := 0; i < 10; i++ {
		weightedPropose(t, leader, "idempotent-"+strings.Repeat(string(rune('a'+i)), 140))
	}
	snapshot := raftSnapshotNow(t, leader, c.machines[leaderID])
	lagging := ""
	for _, member := range c.members {
		if member.ID != leaderID && lagging == "" {
			lagging = member.ID
		}
	}
	c.stop(lagging)
	c.start(lagging, true)
	weightedWait(t, func() bool {
		return c.nodes[lagging].Status().Applied >= leader.Status().Commit
	})
	c.stop(lagging)
	c.start(lagging, false)
	weightedWait(t, func() bool {
		status := c.nodes[lagging].Status()
		return status.Ready && status.VotingReady && status.SnapshotGeneration == snapshot.Generation && status.Applied >= snapshot.LastIncludedIndex
	})
	restores := c.machines[lagging].restoreCount()
	if restores == 0 {
		t.Fatal("restarted empty follower did not restore its installed snapshot")
	}
	c.mu.Lock()
	requestsBefore := len(c.installChunks[lagging])
	c.mu.Unlock()
	header, file, err := leader.persistedSnapshotForInstall(leader.Status().Term)
	if err != nil {
		t.Fatal(err)
	}
	if err = leader.sendSnapshotToPeer(lagging, leader.Status().Term, header, file); err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	requestsAfter := len(c.installChunks[lagging])
	c.mu.Unlock()
	if requestsAfter <= requestsBefore {
		t.Fatal("duplicate install did not exercise the transport")
	}
	if got := c.machines[lagging].restoreCount(); got != restores {
		t.Fatalf("duplicate install restored the native FSM again: got=%d want=%d", got, restores)
	}
	if c.nodes[lagging].Status().SnapshotGeneration != snapshot.Generation {
		t.Fatalf("duplicate install changed generation: %+v", c.nodes[lagging].Status())
	}

	follower := c.nodes[lagging]
	status := follower.Status()
	zeroChecksum := weightedBytesChecksum(nil)
	base := SnapshotInstall{
		Generation: status.SnapshotGeneration + 1, LastIncludedIndex: status.SnapshotIndex,
		LastIncludedTerm: status.SnapshotTerm, Commit: status.SnapshotIndex, Applied: status.SnapshotIndex,
		PayloadChecksum: zeroChecksum, ChunkChecksum: zeroChecksum,
	}
	request := func(chunk SnapshotInstall) Request {
		return Request{
			Operation: "install_snapshot", ClusterID: follower.cfg.ClusterID, ConfigHash: status.ConfigHash,
			NodeID: leaderID, Term: status.Term, Snapshot: &chunk,
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := follower.Handle(ctx, "unknown", request(base)); !errors.Is(err, ErrDiverged) {
		t.Fatalf("unknown snapshot identity was not rejected: %v", err)
	}
	q := request(base)
	q.ConfigHash = "wrong-config"
	if _, err := follower.Handle(ctx, leaderID, q); !errors.Is(err, ErrDiverged) {
		t.Fatalf("wrong snapshot config was not rejected: %v", err)
	}
	q = request(base)
	q.NodeID = "forged"
	if _, err := follower.Handle(ctx, leaderID, q); !errors.Is(err, ErrDiverged) {
		t.Fatalf("forged snapshot sender was not rejected: %v", err)
	}
	stale := base
	stale.Generation = status.SnapshotGeneration + 1
	stale.LastIncludedIndex = status.SnapshotIndex - 1
	stale.Applied = stale.LastIncludedIndex
	stale.Commit = stale.LastIncludedIndex
	if _, err := follower.Handle(ctx, leaderID, request(stale)); !errors.Is(err, ErrDiverged) {
		t.Fatalf("snapshot behind durable commit was not rejected: %v", err)
	}
	sameGeneration := base
	sameGeneration.Generation = status.SnapshotGeneration
	sameGeneration.Data = []byte("different")
	sameGeneration.TotalBytes = int64(len(sameGeneration.Data))
	sameGeneration.PayloadChecksum = weightedBytesChecksum(sameGeneration.Data)
	sameGeneration.ChunkChecksum = weightedBytesChecksum(sameGeneration.Data)
	if _, err := follower.Handle(ctx, leaderID, request(sameGeneration)); !errors.Is(err, ErrDiverged) {
		t.Fatalf("conflicting snapshot generation was not rejected: %v", err)
	}
	oversize := base
	oversize.TotalBytes = int64(follower.cfg.MaxSnapshotBytes) + 1
	if _, err := follower.Handle(ctx, leaderID, request(oversize)); err == nil {
		t.Fatal("oversized snapshot envelope was accepted")
	}
	badCommit := base
	badCommit.Commit++
	if _, err := follower.Handle(ctx, leaderID, request(badCommit)); err == nil {
		t.Fatal("snapshot commit beyond its applied cut was accepted")
	}
	badApplied := base
	badApplied.Applied--
	if _, err := follower.Handle(ctx, leaderID, request(badApplied)); err == nil {
		t.Fatal("snapshot applied index outside its included cut was accepted")
	}
	bigChunk := base
	bigChunk.Data = make([]byte, follower.cfg.MaxSnapshotChunkBytes+1)
	bigChunk.TotalBytes = int64(len(bigChunk.Data))
	bigChunk.ChunkChecksum = weightedBytesChecksum(bigChunk.Data)
	if _, err := follower.Handle(ctx, leaderID, request(bigChunk)); err == nil {
		t.Fatal("oversized snapshot chunk was accepted")
	}
	other := ""
	for _, member := range c.members {
		if member.ID != leaderID && member.ID != lagging {
			other = member.ID
		}
	}
	oldTerm := follower.Status().Term
	vote := Request{Operation: "vote", ClusterID: follower.cfg.ClusterID, ConfigHash: status.ConfigHash, NodeID: other, Term: oldTerm + 1}
	if _, err := follower.Handle(ctx, other, vote); err != nil {
		t.Fatal(err)
	}
	q = request(base)
	q.Term = oldTerm
	resp, err := follower.Handle(ctx, leaderID, q)
	if err != nil || resp.Success {
		t.Fatalf("stale-term snapshot was not rejected: resp=%+v err=%v", resp, err)
	}
}

func TestWeightedRaftInstallSnapshotRetryAndCrossingBoundary(t *testing.T) {
	c := newWeightedHTTPClusterSnapshot(t, []Member{{"a", 1, 10}, {"b", 1, 1}, {"c", 1, 1}}, 512)
	leader := c.leader("a", "b", "c")
	leaderID := leader.cfg.NodeID
	for i := 0; i < 12; i++ {
		weightedPropose(t, leader, "retry-boundary-"+strings.Repeat(string(rune('a'+i)), 220))
	}
	snapshot := raftSnapshotNow(t, leader, c.machines[leaderID])
	lagging := ""
	other := ""
	for _, member := range c.members {
		if member.ID == leaderID {
			continue
		}
		if lagging == "" {
			lagging = member.ID
		} else {
			other = member.ID
		}
	}
	c.stop(lagging)
	c.start(lagging, true)
	weightedWait(t, func() bool { return c.nodes[lagging].Status().Applied >= leader.Status().Commit })
	weightedWait(t, func() bool {
		leader.mu.Lock()
		defer leader.mu.Unlock()
		return leader.next[lagging] > snapshot.LastIncludedIndex
	})
	// Quiesce leader-to-follower traffic so this test exercises the exact staged
	// retry boundary instead of racing a healthy replication task.
	c.partition([]string{leaderID, other}, []string{lagging})
	follower := c.nodes[lagging]
	status := follower.Status()
	const piece = 64
	if len(snapshot.Payload) < 4*piece {
		t.Fatalf("snapshot payload too small for boundary test: %d", len(snapshot.Payload))
	}
	makeRequest := func(offset int, data []byte) Request {
		chunk := SnapshotInstall{
			Generation: status.SnapshotGeneration + 1, LastIncludedIndex: status.SnapshotIndex,
			LastIncludedTerm: status.SnapshotTerm, Commit: status.SnapshotIndex, Applied: status.SnapshotIndex,
			TotalBytes: int64(len(snapshot.Payload)), Offset: int64(offset),
			PayloadChecksum: weightedBytesChecksum(snapshot.Payload), ChunkChecksum: weightedBytesChecksum(data),
			Data: data,
		}
		return Request{
			Operation: "install_snapshot", ClusterID: follower.cfg.ClusterID, ConfigHash: status.ConfigHash,
			NodeID: leaderID, Term: status.Term, Snapshot: &chunk,
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	requests := []Request{
		makeRequest(0, snapshot.Payload[:piece]),
		makeRequest(piece, snapshot.Payload[piece:2*piece]),
		makeRequest(0, snapshot.Payload[:piece]),
	}
	for i, request := range requests {
		resp, err := follower.Handle(ctx, leaderID, request)
		if err != nil || !resp.Success || resp.SnapshotGeneration != status.SnapshotGeneration+1 {
			t.Fatalf("identical earlier chunk retry %d failed: resp=%+v err=%v", i, resp, err)
		}
	}
	follower.snapshotMu.Lock()
	install := follower.snapshotInstall
	staged := install != nil && install.size == 2*piece
	stagedSize, stagedTotal := int64(0), int64(0)
	if install != nil {
		stagedSize, stagedTotal = install.size, install.totalBytes
	}
	follower.snapshotMu.Unlock()
	if !staged {
		t.Fatalf("identical earlier chunk retry discarded or shortened the staged payload: staged=%d/%d status=%+v", stagedSize, stagedTotal, follower.Status())
	}
	if got := follower.Status(); got.SnapshotGeneration != status.SnapshotGeneration || got.Applied != status.Applied {
		t.Fatalf("staging an uncommitted retry changed the active snapshot: got=%+v before=%+v", got, status)
	}
	restores := c.machines[lagging].restoreCount()
	crossingOffset := piece / 2
	crossing := makeRequest(crossingOffset, snapshot.Payload[crossingOffset:crossingOffset+2*piece])
	if _, err := follower.Handle(ctx, leaderID, crossing); !errors.Is(err, ErrSequence) {
		t.Fatalf("duplicate crossing staged bytes was not rejected: %v", err)
	}
	follower.snapshotMu.Lock()
	stagingCleared := follower.snapshotInstall == nil
	follower.snapshotMu.Unlock()
	if !stagingCleared {
		t.Fatal("rejected crossing duplicate left staging state behind")
	}
	if got := c.machines[lagging].restoreCount(); got != restores {
		t.Fatalf("staged duplicate invoked RestoreSnapshot: got=%d want=%d", got, restores)
	}
	if got := follower.Status(); got.SnapshotGeneration != status.SnapshotGeneration || got.Applied != status.Applied {
		t.Fatalf("rejected crossing duplicate changed the active snapshot: got=%+v before=%+v", got, status)
	}
}

func TestWeightedRaftInstallSnapshotFailurePublishesNoPartialSnapshot(t *testing.T) {
	c := newWeightedHTTPClusterSnapshot(t, []Member{{"a", 1, 10}, {"b", 1, 1}, {"c", 1, 1}}, 384)
	leader := c.leader("a", "b", "c")
	leaderID := leader.cfg.NodeID
	for i := 0; i < 9; i++ {
		weightedPropose(t, leader, "no-partial-"+strings.Repeat(string(rune('a'+i)), 170))
	}
	snapshot := raftSnapshotNow(t, leader, c.machines[leaderID])
	lagging := ""
	for _, member := range c.members {
		if member.ID != leaderID && lagging == "" {
			lagging = member.ID
		}
	}
	c.stop(lagging)
	var reject atomic.Bool
	reject.Store(true)
	var failures atomic.Int64
	c.mu.Lock()
	c.requestHook = func(_ context.Context, _ string, target string, req Request) (Request, error) {
		if reject.Load() && target == lagging && req.Operation == "install_snapshot" && req.Snapshot != nil && req.Snapshot.Offset > 0 {
			failures.Add(1)
			req.Snapshot.Data = append([]byte(nil), req.Snapshot.Data...)
			req.Snapshot.Data[0] ^= 0xff
		}
		return req, nil
	}
	c.mu.Unlock()
	c.start(lagging, true)
	weightedWait(t, func() bool { return failures.Load() >= 6 })
	if status := c.nodes[lagging].Status(); status.SnapshotGeneration != 0 || status.Applied != 0 {
		t.Fatalf("failed chunk transfer advanced installed state: %+v", status)
	}
	if _, err := os.Stat(filepath.Join(c.dirs[lagging], snapshotFilename)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed chunk transfer published a snapshot: %v", err)
	}
	reject.Store(false)
	weightedWait(t, func() bool {
		status := c.nodes[lagging].Status()
		return status.SnapshotGeneration == snapshot.Generation && status.Applied >= leader.Status().Commit
	})
	if got := c.machines[lagging].snapshot(); !reflect.DeepEqual(got, c.machines[leaderID].snapshot()) {
		t.Fatal("retry after failed install did not converge")
	}
}

func TestWeightedRaftInstallSnapshotLaggingFollowerWithRetainedPrefix(t *testing.T) {
	c := newWeightedHTTPClusterSnapshot(t, []Member{{"a", 1, 10}, {"b", 1, 1}, {"c", 1, 1}}, 310)
	leader := c.leader("a", "b", "c")
	leaderID := leader.cfg.NodeID
	for i := 0; i < 5; i++ {
		weightedPropose(t, leader, "prefix-"+string(rune('a'+i)))
	}
	lagging := ""
	other := ""
	for _, member := range c.members {
		if member.ID == leaderID {
			continue
		}
		if lagging == "" {
			lagging = member.ID
		} else {
			other = member.ID
		}
	}
	c.partition([]string{leaderID, other}, []string{lagging})
	for i := 0; i < 11; i++ {
		weightedPropose(t, leader, "ahead-"+strings.Repeat(string(rune('a'+i)), 120))
	}
	snapshot := raftSnapshotNow(t, leader, c.machines[leaderID])
	for i := 0; i < 3; i++ {
		weightedPropose(t, leader, "after-lagging-snapshot-"+string(rune('a'+i)))
	}
	want := c.machines[leaderID].snapshot()
	c.heal()
	weightedWait(t, func() bool {
		status := c.nodes[lagging].Status()
		return status.SnapshotGeneration == snapshot.Generation && status.Applied >= leader.Status().Commit
	})
	if got := c.machines[lagging].snapshot(); !reflect.DeepEqual(got, want) {
		t.Fatal("lagging follower did not converge after snapshot install")
	}
	// Replace the follower's installed snapshot with a newer generation while
	// retaining a WAL prefix from the previous install. Opening must accept this
	// covered prefix and never regress to the older base.
	c.stop(lagging)
	for i := 0; i < 3; i++ {
		weightedPropose(t, leader, "after-replacement-"+string(rune('a'+i)))
	}
	newer := raftSnapshotNow(t, leader, c.machines[leaderID])
	if newer.Generation <= snapshot.Generation {
		t.Fatalf("replacement generation did not advance: old=%d new=%d", snapshot.Generation, newer.Generation)
	}
	want = c.machines[leaderID].snapshot()
	c.start(lagging, false)
	weightedWait(t, func() bool {
		status := c.nodes[lagging].Status()
		return status.SnapshotGeneration == newer.Generation && status.Applied >= leader.Status().Commit
	})
	if got := c.machines[lagging].snapshot(); !reflect.DeepEqual(got, want) {
		t.Fatal("lagging follower did not converge after replacing its snapshot")
	}
	c.stop(lagging)
	c.start(lagging, false)
	weightedWait(t, func() bool {
		status := c.nodes[lagging].Status()
		return status.Ready && status.VotingReady && status.SnapshotGeneration == newer.Generation && reflect.DeepEqual(c.machines[lagging].snapshot(), want)
	})
}

func TestWeightedRaftInstallSnapshotIsNotAppendAcknowledgement(t *testing.T) {
	c := newWeightedHTTPCluster(t, []Member{{"a", 1, 1}, {"b", 1, 1}, {"c", 1, 1}})
	leader := c.leader("a", "b", "c")
	leaderID := leader.cfg.NodeID
	lagging := ""
	for _, member := range c.members {
		if member.ID != leaderID && lagging == "" {
			lagging = member.ID
		}
	}
	c.stop(lagging)
	for i := 0; i < 5; i++ {
		weightedPropose(t, leader, "snapshot-before-loss-"+string(rune('a'+i)))
	}
	snapshot := raftSnapshotNow(t, leader, c.machines[leaderID])
	leader.mu.Lock()
	matchBefore := leader.match[lagging]
	leader.mu.Unlock()
	var block atomic.Bool
	block.Store(true)
	c.mu.Lock()
	c.responseHook = func(_ context.Context, _ string, target string, req Request, resp Response) (Response, error) {
		if block.Load() && target != leaderID && req.Operation == "append" {
			return Response{}, errors.New("drop append acknowledgement")
		}
		return resp, nil
	}
	c.mu.Unlock()
	c.start(lagging, true)
	weightedWait(t, func() bool {
		status := c.nodes[lagging].Status()
		return status.SnapshotGeneration == snapshot.Generation && status.Applied >= snapshot.LastIncludedIndex
	})
	leader.mu.Lock()
	matchAfter := leader.match[lagging]
	leader.mu.Unlock()
	if matchAfter != matchBefore || matchAfter >= snapshot.LastIncludedIndex {
		t.Fatalf("snapshot install advanced leader match: before=%d after=%d snapshot=%d", matchBefore, matchAfter, snapshot.LastIncludedIndex)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	index, err := leader.Propose(ctx, []byte("must-wait-for-real-append-ack"))
	cancel()
	if index == 0 || !errors.Is(err, ErrIndeterminate) {
		t.Fatalf("snapshot install served as an append acknowledgement: index=%d err=%v", index, err)
	}
	if leader.Status().Commit >= index {
		t.Fatalf("commit advanced from snapshot-only response: %+v index=%d", leader.Status(), index)
	}
	block.Store(false)
	weightedWait(t, func() bool {
		return leader.Status().Commit >= index && c.nodes[lagging].Status().Applied >= index
	})
}
