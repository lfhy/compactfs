package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

// These are real HTTP/Node/bbolt tests on one host. The response hook runs
// after the follower has completed Handle and its durable append transaction.
// It controls ACK delivery, not the follower's durability or quorum result.
func pendingTestCluster(t *testing.T) (*weightedHTTPCluster, *Node) {
	t.Helper()
	c := newWeightedHTTPCluster(t, []Member{{"a", 1, 10}, {"b", 1, 1}, {"c", 1, 1}})
	leader := c.leader("a", "b", "c")
	for _, node := range c.nodes {
		node.mu.Lock()
		node.cfg.ElectionTimeout = 2 * time.Second
		node.resetElectionLocked()
		node.mu.Unlock()
	}
	return c, leader
}

func pendingTestContains(q Request, payload string) bool {
	for _, e := range q.Entries {
		if e.Kind == "command" && string(e.Data) == payload {
			return true
		}
	}
	return false
}

type pendingTestDisk struct {
	txid  int
	hard  weightedHardState
	entry *Entry
}

func pendingTestReadDisk(t *testing.T, node *Node, index uint64) pendingTestDisk {
	t.Helper()
	var out pendingTestDisk
	err := node.db.View(func(tx *bolt.Tx) error {
		out.txid = tx.ID()
		if err := json.Unmarshal(tx.Bucket(weightedStateBucket).Get([]byte("hard")), &out.hard); err != nil {
			return err
		}
		if raw := tx.Bucket(weightedLogBucket).Get(weightedKey(index)); raw != nil {
			var entry Entry
			if err := json.Unmarshal(raw, &entry); err != nil {
				return err
			}
			out.entry = &entry
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

type pendingTestOutcome struct {
	proof ProposalProof
	err   error
}

func pendingTestOutcomeWithin(t *testing.T, result <-chan pendingTestOutcome) pendingTestOutcome {
	t.Helper()
	select {
	case out := <-result:
		return out
	case <-time.After(3 * time.Second):
		t.Fatal("proposal did not release its owner")
		return pendingTestOutcome{}
	}
}

func TestWeightedRaftPendingProofOneLocalTransactionAndDurableRemoteACK(t *testing.T) {
	c, leader := pendingTestCluster(t)
	before := leader.Status()
	index := before.Last + 1
	diskBefore := pendingTestReadDisk(t, leader, index)
	const payload = "pending-copy-owned-until-durable"
	entered := make(chan string, 16)
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	c.mu.Lock()
	c.responseHook = func(ctx context.Context, from, to string, q Request, p Response) (Response, error) {
		if from == leader.cfg.NodeID && pendingTestContains(q, payload) {
			if !p.Success || p.MatchIndex != index {
				return p, fmt.Errorf("real follower did not durably append pending entry: %+v", p)
			}
			select {
			case entered <- to:
			default:
			}
			select {
			case <-release:
			case <-ctx.Done():
				return p, ctx.Err()
			}
		}
		return p, nil
	}
	c.mu.Unlock()
	callerData := []byte(payload)
	result := make(chan pendingTestOutcome, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	go func() {
		proof, err := leader.ProposeInTermProof(ctx, before.Term, callerData)
		result <- pendingTestOutcome{proof, err}
	}()
	seen := map[string]bool{}
	for len(seen) < 2 {
		select {
		case id := <-entered:
			seen[id] = true
		case <-ctx.Done():
			t.Fatal("both actual remote durable appends were not observed")
		}
	}
	for id := range seen {
		disk := pendingTestReadDisk(t, c.nodes[id], index)
		if disk.entry == nil || string(disk.entry.Data) != payload || disk.hard.Commit >= index {
			t.Fatalf("withheld ACK must follow a real uncommitted follower WAL append: %+v", disk)
		}
	}
	for i := range callerData {
		callerData[i] = 'x'
	}
	while := leader.Status()
	diskWhile := pendingTestReadDisk(t, leader, index)
	if while.Last != before.Last || while.Commit != before.Commit || while.Applied != before.Applied || diskWhile.entry != nil || diskWhile.hard.Commit != diskBefore.hard.Commit || diskWhile.txid != diskBefore.txid {
		t.Fatalf("pending bytes were exposed before remote ACK/local durability: before=%+v while=%+v disk=%+v", before, while, diskWhile)
	}
	leader.mu.Lock()
	selfMatch := leader.match[leader.cfg.NodeID]
	leader.mu.Unlock()
	if selfMatch >= index {
		t.Fatal("undurable self was counted as matching the pending index")
	}
	readCtx, stopRead := context.WithTimeout(ctx, 30*time.Millisecond)
	err := leader.ReadBarrier(readCtx)
	stopRead()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("read bypassed the pending proposal owner: %v", err)
	}
	releaseOnce.Do(func() { close(release) })
	out := pendingTestOutcomeWithin(t, result)
	if out.err != nil || out.proof.Index != index || out.proof.Term != before.Term || out.proof.Applied < index || !out.proof.Ready || out.proof.Role != "leader" {
		t.Fatalf("durable completion proof: %+v", out)
	}
	diskAfter := pendingTestReadDisk(t, leader, index)
	if diskAfter.txid-diskBefore.txid != 1 || diskAfter.entry == nil || diskAfter.hard.Commit != index || string(diskAfter.entry.Data) != payload || c.machines[leader.cfg.NodeID].snapshot()[index] != payload {
		t.Fatalf("proof must use one actual bbolt write transaction and own the original data: before=%+v after=%+v", diskBefore, diskAfter)
	}
	// The old API is intentionally left on the original append then commit
	// path. Tx.ID is bbolt's persisted transaction ID, not a test hook counter.
	oldBefore := pendingTestReadDisk(t, leader, index+1)
	oldIndex, err := leader.ProposeInTerm(ctx, before.Term, []byte("ordinary-api-keeps-two-transactions"))
	if err != nil || oldIndex != index+1 {
		t.Fatalf("legacy API proposal: index=%d err=%v", oldIndex, err)
	}
	oldAfter := pendingTestReadDisk(t, leader, oldIndex)
	if oldAfter.txid-oldBefore.txid != 2 {
		t.Fatalf("ordinary append/commit API changed: write tx delta=%d", oldAfter.txid-oldBefore.txid)
	}
	c.stop(leader.cfg.NodeID)
	c.start(leader.cfg.NodeID, false)
	if got := c.machines[leader.cfg.NodeID].snapshot(); got[index] != payload || got[oldIndex] != "ordinary-api-keeps-two-transactions" {
		t.Fatalf("successful ACK lost its commands after real Close/Open/Start: %+v", got)
	}
}

func TestWeightedRaftPendingProofRejectsInvalidACKAndRetainsCancelledIndex(t *testing.T) {
	for _, scenario := range []string{"node", "config", "old-term", "match", "not-voting", "unsuccessful", "transport-error"} {
		t.Run(scenario, func(t *testing.T) {
			c, leader := pendingTestCluster(t)
			before := leader.Status()
			const payload = "pending-invalid-ack"
			observed := make(chan struct{}, 1)
			c.mu.Lock()
			c.responseHook = func(_ context.Context, from, _ string, q Request, p Response) (Response, error) {
				if from != leader.cfg.NodeID || !pendingTestContains(q, payload) {
					return p, nil
				}
				select {
				case observed <- struct{}{}:
				default:
				}
				switch scenario {
				case "node":
					p.NodeID = "forged"
				case "config":
					p.ConfigHash = "another-config"
				case "old-term":
					p.Term--
				case "match":
					p.MatchIndex++
				case "not-voting":
					p.VotingReady = false
				case "unsuccessful":
					p.Success = false
				case "transport-error":
					return p, errors.New("ACK delivery failed after durable follower append")
				}
				return p, nil
			}
			c.mu.Unlock()
			ctx, cancel := context.WithTimeout(t.Context(), 90*time.Millisecond)
			proof, err := leader.ProposeInTermProof(ctx, before.Term, []byte(payload))
			cancel()
			select {
			case <-observed:
			default:
				t.Fatal("invalid ACK injection was not reached")
			}
			if !errors.Is(err, ErrIndeterminate) || !errors.Is(err, context.DeadlineExceeded) || proof.Index != before.Last+1 {
				t.Fatalf("invalid ACK became successful or lost ambiguous index: %+v %v", proof, err)
			}
			disk := pendingTestReadDisk(t, leader, proof.Index)
			if disk.entry == nil || string(disk.entry.Data) != payload || disk.hard.Commit != before.Commit || leader.Status().Last != proof.Index {
				t.Fatalf("cancellation must preserve an uncommitted durable tail: %+v status=%+v", disk, leader.Status())
			}
			if _, applied := c.machines[leader.cfg.NodeID].snapshot()[proof.Index]; applied {
				t.Fatal("invalid remote ACK applied an uncommitted proposal")
			}
			c.mu.Lock()
			c.responseHook = nil
			c.mu.Unlock()
			ctx, cancel = context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			if err := leader.ReadBarrier(ctx); err != nil {
				t.Fatalf("fresh read quorum could not resolve cancelled tail: %v", err)
			}
			if s := leader.Status(); s.Last != proof.Index || s.Commit != proof.Index || s.Applied != proof.Index {
				t.Fatalf("read skipped cancelled command or grew a fresh noop: %+v", s)
			}
			next, err := leader.ProposeInTermProof(ctx, before.Term, []byte("next-command"))
			if err != nil || next.Index != proof.Index+1 || c.machines[leader.cfg.NodeID].snapshot()[proof.Index] != payload {
				t.Fatalf("cancelled index was reused or payload lost: %+v %v", next, err)
			}
		})
	}
}

func TestWeightedRaftPendingProofDelayedACKCannotCrossTerm(t *testing.T) {
	c, leader := pendingTestCluster(t)
	before := leader.Status()
	const payload = "original-term-delayed-ack"
	entered := make(chan struct{}, 8)
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	c.mu.Lock()
	c.responseHook = func(ctx context.Context, from, _ string, q Request, p Response) (Response, error) {
		if from == leader.cfg.NodeID && pendingTestContains(q, payload) {
			select {
			case entered <- struct{}{}:
			default:
			}
			select {
			case <-release:
			case <-ctx.Done():
				return p, ctx.Err()
			}
		}
		return p, nil
	}
	c.mu.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	result := make(chan pendingTestOutcome, 1)
	go func() {
		proof, err := leader.ProposeInTermProof(ctx, before.Term, []byte(payload))
		result <- pendingTestOutcome{proof, err}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("original term ACK delay was not reached")
	}
	other := "a"
	if other == leader.cfg.NodeID {
		other = "b"
	}
	vote := Request{Operation: "vote", ClusterID: leader.cfg.ClusterID, ConfigHash: before.ConfigHash, NodeID: other, Term: before.Term + 1, LastLogIndex: before.Last + 1, LastLogTerm: before.Term}
	if resp, err := leader.Handle(ctx, other, vote); err != nil || !resp.VoteGranted {
		t.Fatalf("actual higher-term stepdown failed: %+v %v", resp, err)
	}
	once.Do(func() { close(release) })
	out := pendingTestOutcomeWithin(t, result)
	if !errors.Is(out.err, ErrIndeterminate) || !errors.Is(out.err, ErrNotLeader) || out.proof.Index != before.Last+1 {
		t.Fatalf("old durable ACK crossed its original term: %+v", out)
	}
	disk := pendingTestReadDisk(t, leader, out.proof.Index)
	if disk.entry != nil || disk.hard.Commit != before.Commit || disk.hard.Term != before.Term+1 || leader.Status().Last != before.Last {
		t.Fatalf("retired pending proposal polluted the new-term leader WAL: %+v status=%+v", disk, leader.Status())
	}
	if _, ok := c.machines[leader.cfg.NodeID].snapshot()[out.proof.Index]; ok {
		t.Fatal("old-term pending proposal reached native Apply")
	}
}

func TestWeightedRaftPendingProofTransportCannotMutateOwnedEntry(t *testing.T) {
	c, leader := pendingTestCluster(t)
	const payload = "transport-owned-request-bytes"
	var touched sync.Map
	c.mu.Lock()
	c.responseHook = func(_ context.Context, from, to string, q Request, p Response) (Response, error) {
		if from == leader.cfg.NodeID && pendingTestContains(q, payload) {
			for _, entry := range q.Entries {
				if string(entry.Data) == payload {
					copy(entry.Data, bytes.Repeat([]byte{'z'}, len(entry.Data)))
					touched.Store(to, true)
				}
			}
		}
		return p, nil
	}
	c.mu.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	proof, err := leader.ProposeInTermProof(ctx, leader.Status().Term, []byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := touched.Load("a"); !ok {
		found := false
		touched.Range(func(_, _ any) bool { found = true; return false })
		if !found {
			t.Fatal("transport ownership injection was not reached")
		}
	}
	disk := pendingTestReadDisk(t, leader, proof.Index)
	if disk.entry == nil || string(disk.entry.Data) != payload || disk.entry.Checksum != weightedEntryChecksum(*disk.entry) || c.machines[leader.cfg.NodeID].snapshot()[proof.Index] != payload {
		t.Fatalf("transport borrowed proposal-owned bytes: %+v", disk)
	}
}

func TestWeightedRaftPendingProofLocalTransactionFailureRollsBack(t *testing.T) {
	_, leader := pendingTestCluster(t)
	before := leader.Status()
	diskBefore := pendingTestReadDisk(t, leader, before.Last+1)
	injected := errors.New("injected error after entry and hard Put before commit")
	leader.mu.Lock()
	leader.pendingCommitBefore = func() error { return injected }
	leader.mu.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	proof, err := leader.ProposeInTermProof(ctx, before.Term, []byte("rolled-back-atomic-write"))
	// The asynchronous replicator fails the Node and cancels r.ctx. The
	// proposal may observe ErrClosed before changed; the public contract is an
	// indeterminate index, while Status retains the precise persistent cause.
	if !errors.Is(err, ErrIndeterminate) || proof.Index != before.Last+1 {
		t.Fatalf("local transaction failure lost its indeterminate outcome: %+v %v", proof, err)
	}
	diskAfter := pendingTestReadDisk(t, leader, proof.Index)
	if diskAfter.entry != nil || diskAfter.hard.Commit != diskBefore.hard.Commit || diskAfter.txid != diskBefore.txid {
		t.Fatalf("entry or hard commit escaped the rolled-back transaction: before=%+v after=%+v", diskBefore, diskAfter)
	}
	if s := leader.Status(); s.Ready || !strings.Contains(s.Error, injected.Error()) || s.Last != before.Last || s.Commit != before.Commit || s.Applied != before.Applied {
		t.Fatalf("I/O failure did not preserve prefix and fail closed: %+v", s)
	}
}

func TestWeightedRaftPendingProofSameTermSnapshotRetiresPending(t *testing.T) {
	for _, shortcut := range []bool{false, true} {
		t.Run(fmt.Sprintf("installed-shortcut=%t", shortcut), func(t *testing.T) {
			c, leader := pendingTestCluster(t)
			var snapshot Snapshot
			if shortcut {
				snapshot = raftSnapshotNow(t, leader, c.machines[leader.cfg.NodeID])
			}
			before := leader.Status()
			const payload = "snapshot-retires-pending-owner"
			entered := make(chan struct{}, 4)
			c.mu.Lock()
			c.responseHook = func(_ context.Context, from, _ string, q Request, p Response) (Response, error) {
				if from == leader.cfg.NodeID && pendingTestContains(q, payload) {
					select {
					case entered <- struct{}{}:
					default:
					}
					return p, errors.New("withhold pending append ACK")
				}
				return p, nil
			}
			c.mu.Unlock()
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			result := make(chan pendingTestOutcome, 1)
			go func() {
				proof, err := leader.ProposeInTermProof(ctx, before.Term, []byte(payload))
				result <- pendingTestOutcome{proof, err}
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("pending append not replicated")
			}
			other := "a"
			if other == leader.cfg.NodeID {
				other = "b"
			}
			// An authenticated, eligible peer sends a valid current-term
			// snapshot. The nonshortcut case only stages its first byte; no
			// replacement native state or durable commit is manufactured.
			body := []byte("{}")
			chunk := SnapshotInstall{Generation: 1, LastIncludedIndex: before.Commit, LastIncludedTerm: before.Term, Commit: before.Commit, Applied: before.Commit, TotalBytes: int64(len(body)), Data: body[:1], PayloadChecksum: weightedBytesChecksum(body), ChunkChecksum: weightedBytesChecksum(body[:1])}
			if shortcut {
				chunk.Generation, chunk.LastIncludedIndex, chunk.LastIncludedTerm = snapshot.Generation, snapshot.LastIncludedIndex, snapshot.LastIncludedTerm
				chunk.Commit, chunk.Applied, chunk.TotalBytes = snapshot.LastIncludedIndex, snapshot.LastIncludedIndex, int64(len(snapshot.Payload))
				chunk.Data = append([]byte(nil), snapshot.Payload...)
				chunk.PayloadChecksum, chunk.ChunkChecksum = weightedBytesChecksum(snapshot.Payload), weightedBytesChecksum(snapshot.Payload)
			}
			q := Request{Operation: "install_snapshot", ClusterID: leader.cfg.ClusterID, ConfigHash: before.ConfigHash, NodeID: other, Term: before.Term, Snapshot: &chunk}
			if response, err := leader.Handle(ctx, other, q); err != nil || !response.Success {
				t.Fatalf("valid same-term snapshot did not retire the leader: %+v %v", response, err)
			}
			out := pendingTestOutcomeWithin(t, result)
			if !errors.Is(out.err, ErrNotLeader) || !errors.Is(out.err, ErrIndeterminate) {
				t.Fatalf("snapshot-retired request returned success: %+v", out)
			}
			leader.mu.Lock()
			retained := leader.pending != nil
			leader.mu.Unlock()
			disk := pendingTestReadDisk(t, leader, before.Last+1)
			if retained || disk.entry != nil || disk.hard.Commit != before.Commit || leader.Status().Role != "follower" {
				t.Fatalf("same-term snapshot retained an obsolete pending owner/WAL: retained=%t disk=%+v status=%+v", retained, disk, leader.Status())
			}
		})
	}
}

func TestWeightedRaftPendingProofLearnerACKDoesNotSupplyQuorum(t *testing.T) {
	c := newWeightedHTTPCluster(t, []Member{{"a", 1, 10}, {"b", 1, 1}, {"observer", 0, 0}})
	leader := c.leader("a", "b")
	for _, n := range c.nodes {
		n.mu.Lock()
		n.cfg.ElectionTimeout = 2 * time.Second
		n.resetElectionLocked()
		n.mu.Unlock()
	}
	before := leader.Status()
	const payload = "learner-cannot-commit-pending"
	seen := make(chan struct{}, 1)
	c.mu.Lock()
	c.responseHook = func(_ context.Context, from, to string, q Request, p Response) (Response, error) {
		if from == leader.cfg.NodeID && pendingTestContains(q, payload) {
			if to == "observer" {
				select {
				case seen <- struct{}{}:
				default:
				}
				// Even a claimed voting-ready bit cannot assign a learner weight.
				p.VotingReady = true
				return p, nil
			}
			return p, errors.New("positive-weight remote ACK withheld")
		}
		return p, nil
	}
	c.mu.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	proof, err := leader.ProposeInTermProof(ctx, before.Term, []byte(payload))
	cancel()
	select {
	case <-seen:
	default:
		t.Fatal("real learner durable append ACK was not observed")
	}
	if !errors.Is(err, ErrIndeterminate) || proof.Index != before.Last+1 || leader.Status().Commit != before.Commit {
		t.Fatalf("learner supplied voting weight for pending commit: %+v %v status=%+v", proof, err, leader.Status())
	}
}

func TestWeightedRaftPendingProofStillWaitsForNativeApply(t *testing.T) {
	c, leader := pendingTestCluster(t)
	machine := c.machines[leader.cfg.NodeID]
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	machine.mu.Lock()
	machine.block, machine.entered = release, entered
	machine.mu.Unlock()
	before := leader.Status()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Millisecond)
	proof, err := leader.ProposeInTermProof(ctx, before.Term, []byte("durable-commit-is-not-native-completion"))
	cancel()
	select {
	case <-entered:
	default:
		t.Fatal("real native Apply did not enter its blocked callback")
	}
	if !errors.Is(err, ErrIndeterminate) || !errors.Is(err, context.DeadlineExceeded) || proof.Index != before.Last+1 {
		t.Fatalf("pending optimization acknowledged before native Apply: %+v %v", proof, err)
	}
	disk := pendingTestReadDisk(t, leader, proof.Index)
	if disk.entry == nil || disk.hard.Commit != proof.Index || leader.Status().Applied != before.Applied {
		t.Fatalf("blocked native Apply must retain a durable unapplied commit: %+v status=%+v", disk, leader.Status())
	}
	// A committed but unapplied prefix cannot use the optimization. A second
	// Proof must retain the original append/commit path and wait for both
	// native operations; it must neither create another pending owner nor
	// acknowledge a command simply because its WAL transaction completed.
	ctx, cancel = context.WithTimeout(t.Context(), 70*time.Millisecond)
	second, err := leader.ProposeInTermProof(ctx, before.Term, []byte("fallback-behind-unapplied-prefix"))
	cancel()
	if !errors.Is(err, ErrIndeterminate) || !errors.Is(err, context.DeadlineExceeded) || second.Index != proof.Index+1 {
		t.Fatalf("unapplied-prefix fallback outcome: %+v %v", second, err)
	}
	secondDisk := pendingTestReadDisk(t, leader, second.Index)
	leader.mu.Lock()
	secondPending := leader.pending != nil
	leader.mu.Unlock()
	if secondPending || secondDisk.txid-disk.txid != 2 || secondDisk.entry == nil || secondDisk.hard.Commit != second.Index || leader.Status().Applied != before.Applied {
		t.Fatalf("unapplied prefix must keep the durable two-transaction fallback: pending=%t before=%+v after=%+v", secondPending, disk, secondDisk)
	}
	ctx, cancel = context.WithTimeout(t.Context(), 30*time.Millisecond)
	if err := leader.ReadBarrier(ctx); !errors.Is(err, context.DeadlineExceeded) {
		cancel()
		t.Fatalf("fresh read quorum bypassed blocked native Apply: %v", err)
	}
	cancel()
	once.Do(func() { close(release) })
	ctx, cancel = context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := leader.ReadBarrier(ctx); err != nil {
		t.Fatalf("native completion could not resolve the original durable commit: %v", err)
	}
	if s := leader.Status(); s.Applied != second.Index || s.Last != second.Index || machine.snapshot()[proof.Index] != "durable-commit-is-not-native-completion" || machine.snapshot()[second.Index] != "fallback-behind-unapplied-prefix" {
		t.Fatalf("native completion lost/replaced the original commit: %+v data=%+v", s, machine.snapshot())
	}
}
