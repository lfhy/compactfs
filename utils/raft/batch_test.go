package raft

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"
)

type batchOutcome struct {
	indices []uint64
	err     error
}

func batchAwait(t *testing.T, ch <-chan batchOutcome) batchOutcome {
	t.Helper()
	select {
	case out := <-ch:
		return out
	case <-time.After(3 * time.Second):
		t.Fatal("batch did not release proposal owner")
		return batchOutcome{}
	}
}
func batchCommands(prefix string) [][]byte {
	return [][]byte{[]byte(prefix + "-one"), []byte(prefix + "-two"), []byte(prefix + "-three")}
}
func batchIndices(first uint64) []uint64 { return []uint64{first, first + 1, first + 2} }
func batchWait(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("real batch boundary was not reached")
	}
}

// Mark an injected response just before Call returns it. A subsequent request
// by the same serial replication worker, or its release callback, establishes
// that replicatePeer has actually consumed that response before assertions.
func batchObserveProcessedACK(c *weightedHTTPCluster, leader *Node) (func(string), <-chan struct{}) {
	processed := make(chan struct{}, 1)
	var mu sync.Mutex
	produced := make(map[string]bool)
	mark := func(id string) { mu.Lock(); produced[id] = true; mu.Unlock() }
	observe := func(id string) {
		mu.Lock()
		ready := produced[id]
		mu.Unlock()
		if ready {
			select {
			case processed <- struct{}{}:
			default:
			}
		}
	}
	leader.mu.Lock()
	leader.beforeReplicationRelease = observe
	leader.mu.Unlock()
	c.mu.Lock()
	c.requestHook = func(_ context.Context, from, to string, q Request) (Request, error) {
		if from == leader.cfg.NodeID && q.Operation == "append" && q.ReadID == "" {
			observe(to)
		}
		return q, nil
	}
	c.mu.Unlock()
	return mark, processed
}

func batchAwaitProcessedACK(t *testing.T, processed <-chan struct{}, result <-chan batchOutcome) {
	t.Helper()
	select {
	case <-processed:
	case out := <-result:
		t.Fatalf("batch completed before the injected ACK rejection was observed: %+v", out)
	case <-time.After(3 * time.Second):
		t.Fatal("leader did not consume the injected response")
	}
}

// The hooks below hold real HTTP ACK delivery and the real bbolt commit. They
// do not replace the follower's Handle or count synthetic persistence calls.
func TestWeightedRaftBatchOneTransactionOwnedBytesAndOrderedApply(t *testing.T) {
	c, leader := pendingTestCluster(t)
	before := leader.Status()
	first := before.Last + 1
	tail := first + 2
	diskBefore := pendingTestReadDisk(t, leader, first)
	commands := batchCommands("batch-owned")
	original := []string{string(commands[0]), string(commands[1]), string(commands[2])}
	acked := make(chan string, 16)
	releaseACK := make(chan struct{})
	releaseBefore := make(chan struct{})
	releaseAfter := make(chan struct{})
	releaseApply := make(chan struct{})
	var ackOnce, beforeOnce, afterOnce, applyOnce sync.Once
	t.Cleanup(func() {
		ackOnce.Do(func() { close(releaseACK) })
		beforeOnce.Do(func() { close(releaseBefore) })
		afterOnce.Do(func() { close(releaseAfter) })
		applyOnce.Do(func() { close(releaseApply) })
	})
	c.mu.Lock()
	c.responseHook = func(ctx context.Context, from, to string, q Request, p Response) (Response, error) {
		if from == leader.cfg.NodeID && pendingTestContains(q, original[0]) {
			if len(q.Entries) != 3 || p.MatchIndex != tail || !p.Success {
				return p, fmt.Errorf("incomplete real batch append: %+v %+v", q, p)
			}
			select {
			case acked <- to:
			default:
			}
			select {
			case <-releaseACK:
			case <-ctx.Done():
				return p, ctx.Err()
			}
			// A Call owns its borrowed request, never the pending commands.
			for _, e := range q.Entries {
				for i := range e.Data {
					e.Data[i] = 'z'
				}
			}
		}
		return p, nil
	}
	c.mu.Unlock()
	beforeEntered := make(chan struct{}, 1)
	afterEntered := make(chan struct{}, 1)
	applyEntered := make(chan struct{}, 1)
	var applyMu sync.Mutex
	var order []uint64
	originalApply := leader.cfg.Apply
	leader.mu.Lock()
	leader.pendingCommitBefore = func() error {
		if leader.last != before.Last || leader.state.Commit != before.Commit || leader.match[leader.cfg.NodeID] >= first {
			t.Error("self/watermarks published before synchronous commit")
		}
		beforeEntered <- struct{}{}
		select {
		case <-releaseBefore:
			return nil
		case <-leader.ctx.Done():
			return leader.ctx.Err()
		}
	}
	leader.pendingCommitAfter = func() {
		if leader.last != before.Last || leader.state.Commit != before.Commit || leader.match[leader.cfg.NodeID] >= first {
			t.Error("self/watermarks published before transaction return")
		}
		afterEntered <- struct{}{}
		select {
		case <-releaseAfter:
		case <-leader.ctx.Done():
		}
	}
	leader.cfg.Apply = func(ctx context.Context, index, term uint64, data []byte) error {
		applyMu.Lock()
		order = append(order, index)
		applyMu.Unlock()
		if index == first+1 {
			applyEntered <- struct{}{}
			select {
			case <-releaseApply:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return originalApply(ctx, index, term, data)
	}
	leader.mu.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	result := make(chan batchOutcome, 1)
	go func() {
		indices, err := leader.ProposeBatchInTerm(ctx, before.Term, commands)
		result <- batchOutcome{indices, err}
	}()
	seen := map[string]bool{}
	for len(seen) < 2 {
		select {
		case id := <-acked:
			seen[id] = true
		case <-ctx.Done():
			t.Fatal("did not observe both durable HTTP follower appends")
		}
	}
	for id := range seen {
		for i, want := range original {
			disk := pendingTestReadDisk(t, c.nodes[id], first+uint64(i))
			if disk.entry == nil || string(disk.entry.Data) != want || disk.hard.Commit >= first {
				t.Fatalf("ACK did not follow full real durable append: %+v", disk)
			}
		}
	}
	for _, data := range commands {
		for i := range data {
			data[i] = 'x'
		}
	}
	commands[0] = []byte("replaced outer input")
	s := leader.Status()
	disk := pendingTestReadDisk(t, leader, first)
	if s.Last != before.Last || s.Commit != before.Commit || s.Applied != before.Applied || disk.entry != nil || disk.txid != diskBefore.txid {
		t.Fatalf("withheld ACK exposed group: %+v %+v", s, disk)
	}
	ackOnce.Do(func() { close(releaseACK) })
	batchWait(t, beforeEntered)
	disk = pendingTestReadDisk(t, leader, tail)
	if disk.entry != nil || disk.hard.Commit != before.Commit || disk.txid != diskBefore.txid {
		t.Fatalf("before-commit transaction escaped: %+v", disk)
	}
	select {
	case out := <-result:
		t.Fatalf("batch returned before local commit: %+v", out)
	default:
	}
	beforeOnce.Do(func() { close(releaseBefore) })
	batchWait(t, afterEntered)
	disk = pendingTestReadDisk(t, leader, tail)
	if disk.entry == nil || disk.hard.Commit != tail || disk.txid-diskBefore.txid != 1 {
		t.Fatalf("batch must use one actual synchronous bbolt write transaction: before=%+v after=%+v", diskBefore, disk)
	}
	select {
	case out := <-result:
		t.Fatalf("batch returned before publication/Apply: %+v", out)
	default:
	}
	afterOnce.Do(func() { close(releaseAfter) })
	batchWait(t, applyEntered)
	if s := leader.Status(); s.Commit != tail || s.Last != tail || s.Applied != first {
		t.Fatalf("Apply did not stop at ordered prefix: %+v", s)
	}
	select {
	case out := <-result:
		t.Fatalf("batch returned before all local Apply: %+v", out)
	default:
	}
	applyOnce.Do(func() { close(releaseApply) })
	out := batchAwait(t, result)
	if out.err != nil || !reflect.DeepEqual(out.indices, batchIndices(first)) {
		t.Fatalf("batch completion: %+v", out)
	}
	applyMu.Lock()
	gotOrder := append([]uint64(nil), order...)
	applyMu.Unlock()
	if !reflect.DeepEqual(gotOrder, batchIndices(first)) {
		t.Fatalf("Apply order=%v", gotOrder)
	}
	for i, want := range original {
		disk := pendingTestReadDisk(t, leader, first+uint64(i))
		if disk.entry == nil || string(disk.entry.Data) != want || c.machines[leader.cfg.NodeID].snapshot()[first+uint64(i)] != want {
			t.Fatalf("owned input changed at %d: %+v", i, disk)
		}
	}
}

func TestWeightedRaftBatchRejectsInvalidACKAndPreservesWholeCancelledRange(t *testing.T) {
	for _, scenario := range []string{"node", "config", "old-term", "match-ahead", "partial-tail", "not-voting", "unsuccessful", "transport"} {
		t.Run(scenario, func(t *testing.T) {
			c, leader := pendingTestCluster(t)
			before := leader.Status()
			first := before.Last + 1
			tail := first + 2
			commands := batchCommands("bad-" + scenario)
			mark, processed := batchObserveProcessedACK(c, leader)
			c.mu.Lock()
			c.responseHook = func(_ context.Context, from, to string, q Request, p Response) (Response, error) {
				if from != leader.cfg.NodeID || !pendingTestContains(q, string(commands[0])) {
					return p, nil
				}
				defer mark(to)
				switch scenario {
				case "node":
					p.NodeID = "forged"
				case "config":
					p.ConfigHash = "wrong"
				case "old-term":
					p.Term--
				case "match-ahead":
					p.MatchIndex++
				case "partial-tail":
					p.MatchIndex--
				case "not-voting":
					p.VotingReady = false
				case "unsuccessful":
					p.Success = false
				case "transport":
					return p, errors.New("real ACK withheld")
				}
				return p, nil
			}
			c.mu.Unlock()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			result := make(chan batchOutcome, 1)
			go func() {
				indices, err := leader.ProposeBatchInTerm(ctx, before.Term, commands)
				result <- batchOutcome{indices, err}
			}()
			batchAwaitProcessedACK(t, processed, result)
			if s := leader.Status(); s.Last != before.Last || s.Commit != before.Commit {
				t.Fatalf("invalid ACK published pending: %+v", s)
			}
			cancel()
			out := batchAwait(t, result)
			if !errors.Is(out.err, ErrIndeterminate) || !errors.Is(out.err, context.Canceled) || !reflect.DeepEqual(out.indices, batchIndices(first)) {
				t.Fatalf("cancelled range lost: %+v", out)
			}
			for i, data := range commands {
				disk := pendingTestReadDisk(t, leader, first+uint64(i))
				if disk.entry == nil || string(disk.entry.Data) != string(data) || disk.hard.Commit != before.Commit {
					t.Fatalf("whole range not preserved: %+v", disk)
				}
			}
			if s := leader.Status(); s.Last != tail || s.Applied != before.Applied {
				t.Fatalf("cancelled tail/prefix: %+v", s)
			}
			if indices, err := leader.ProposeBatchInTerm(t.Context(), before.Term, batchCommands("unstable-tail")); len(indices) != 0 || !errors.Is(err, ErrNotReady) {
				t.Fatalf("unstable tail admitted a batch: %v %v", indices, err)
			}
			c.mu.Lock()
			c.responseHook = nil
			c.mu.Unlock()
			resolve, stop := context.WithTimeout(t.Context(), 2*time.Second)
			defer stop()
			if err := leader.ReadBarrier(resolve); err != nil {
				t.Fatal(err)
			}
			next, err := leader.ProposeBatchInTerm(resolve, before.Term, batchCommands("next"))
			if err != nil || !reflect.DeepEqual(next, batchIndices(tail+1)) {
				t.Fatalf("cancelled range reused: %v %v", next, err)
			}
		})
	}
}

func TestWeightedRaftBatchAdmissionBoundsAndApplyFailure(t *testing.T) {
	c, leader := pendingTestCluster(t)
	before := leader.Status()
	cancelled, stop := context.WithCancel(t.Context())
	stop()
	if indices, err := leader.ProposeBatchInTerm(cancelled, before.Term, batchCommands("not-admitted")); len(indices) != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-cancel allocated: %v %v", indices, err)
	}
	leader.mu.Lock()
	leader.cfg.MaxBatchBytes = 9
	leader.cfg.MaxEntryBytes = 6
	leader.mu.Unlock()
	for _, commands := range [][][]byte{nil, {[]byte("1"), []byte("2"), []byte("3"), []byte("4")}, {[]byte("1234567")}, {[]byte("12345"), []byte("67890")}} {
		if indices, err := leader.ProposeBatchInTerm(t.Context(), before.Term, commands); len(indices) != 0 || err == nil {
			t.Fatalf("out-of-bound batch admitted: %v %v", indices, err)
		}
	}
	if indices, err := leader.ProposeBatchInTerm(t.Context(), before.Term+1, batchCommands("stale-term")); len(indices) != 0 || !errors.Is(err, ErrNotLeader) {
		t.Fatalf("stale term allocated indices: %v %v", indices, err)
	}
	if s := leader.Status(); s.Last != before.Last {
		t.Fatalf("rejection occupied index: %+v", s)
	}
	// Exact count and byte limits fit, including an empty opaque command.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if indices, err := leader.ProposeBatchInTerm(ctx, before.Term, [][]byte{[]byte("123456"), nil, []byte("789")}); err != nil || len(indices) != 3 {
		t.Fatalf("exact bound rejected: %v %v", indices, err)
	}
	first := leader.Status().Last + 1
	originalApply := leader.cfg.Apply
	var mu sync.Mutex
	var calls []uint64
	leader.mu.Lock()
	leader.cfg.Apply = func(ctx context.Context, index, term uint64, data []byte) error {
		mu.Lock()
		calls = append(calls, index)
		mu.Unlock()
		if index == first+1 {
			return errors.New("middle Apply failed")
		}
		return originalApply(ctx, index, term, data)
	}
	leader.mu.Unlock()
	indices, err := leader.ProposeBatchInTerm(ctx, before.Term, [][]byte{[]byte("a"), []byte("b"), []byte("c")})
	if !errors.Is(err, ErrIndeterminate) || !reflect.DeepEqual(indices, batchIndices(first)) {
		t.Fatalf("middle failure outcome: %v %v", indices, err)
	}
	s := leader.Status()
	if s.Ready || s.Commit != first+2 || s.Applied != first {
		t.Fatalf("failed Apply crossed prefix: %+v", s)
	}
	mu.Lock()
	got := append([]uint64(nil), calls...)
	mu.Unlock()
	if !reflect.DeepEqual(got, []uint64{first, first + 1}) {
		t.Fatalf("applied after failure: %v", got)
	}
	_ = c
}

func TestWeightedRaftBatchLearnerCannotSupplyWeight(t *testing.T) {
	c := newWeightedHTTPCluster(t, []Member{{"a", 1, 10}, {"b", 1, 1}, {"observer", 0, 0}})
	leader := c.leader("a", "b")
	before := leader.Status()
	commands := batchCommands("learner")
	mark, processed := batchObserveProcessedACK(c, leader)
	c.mu.Lock()
	c.responseHook = func(_ context.Context, from, to string, q Request, p Response) (Response, error) {
		if from == leader.cfg.NodeID && pendingTestContains(q, string(commands[0])) {
			if to == "observer" {
				p.VotingReady = true
				defer mark(to)
				return p, nil
			}
			return p, errors.New("voter ACK withheld")
		}
		return p, nil
	}
	c.mu.Unlock()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan batchOutcome, 1)
	go func() {
		indices, err := leader.ProposeBatchInTerm(ctx, before.Term, commands)
		result <- batchOutcome{indices, err}
	}()
	batchAwaitProcessedACK(t, processed, result)
	if s := leader.Status(); s.Commit != before.Commit || s.Last != before.Last {
		t.Fatalf("learner supplied quorum: %+v", s)
	}
	cancel()
	out := batchAwait(t, result)
	if !errors.Is(out.err, ErrIndeterminate) || len(out.indices) != 3 {
		t.Fatalf("learner result: %+v", out)
	}
}

func TestWeightedRaftBatchRetiredACKCannotCrossTermSnapshotOrClose(t *testing.T) {
	for _, mode := range []string{"term", "snapshot", "snapshot-shortcut", "close"} {
		t.Run(mode, func(t *testing.T) {
			c, leader := pendingTestCluster(t)
			var snapshot Snapshot
			if mode == "snapshot-shortcut" {
				snapshot = raftSnapshotNow(t, leader, c.machines[leader.cfg.NodeID])
			}
			before := leader.Status()
			commands := batchCommands("retired")
			seen := make(chan struct{}, 1)
			release := make(chan struct{})
			var once sync.Once
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			c.mu.Lock()
			c.responseHook = func(ctx context.Context, from, _ string, q Request, p Response) (Response, error) {
				if from == leader.cfg.NodeID && pendingTestContains(q, string(commands[0])) {
					select {
					case seen <- struct{}{}:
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
			result := make(chan batchOutcome, 1)
			go func() {
				indices, err := leader.ProposeBatchInTerm(ctx, before.Term, commands)
				result <- batchOutcome{indices, err}
			}()
			batchWait(t, seen)
			other := "a"
			if other == leader.cfg.NodeID {
				other = "b"
			}
			if mode == "term" {
				q := Request{Operation: "vote", ClusterID: leader.cfg.ClusterID, ConfigHash: before.ConfigHash, NodeID: other, Term: before.Term + 1, LastLogIndex: before.Last + 3, LastLogTerm: before.Term}
				if p, err := leader.Handle(ctx, other, q); err != nil || !p.VoteGranted {
					t.Fatalf("real higher-term vote: %+v %v", p, err)
				}
			} else if mode == "close" {
				if err := leader.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				body := []byte("{}")
				chunk := SnapshotInstall{Generation: 1, LastIncludedIndex: before.Commit, LastIncludedTerm: before.Term, Commit: before.Commit, Applied: before.Commit, TotalBytes: int64(len(body)), Data: body[:1], PayloadChecksum: weightedBytesChecksum(body), ChunkChecksum: weightedBytesChecksum(body[:1])}
				if mode == "snapshot-shortcut" {
					chunk.Generation = snapshot.Generation
					chunk.LastIncludedIndex = snapshot.LastIncludedIndex
					chunk.LastIncludedTerm = snapshot.LastIncludedTerm
					chunk.Commit = snapshot.LastIncludedIndex
					chunk.Applied = snapshot.LastIncludedIndex
					chunk.TotalBytes = int64(len(snapshot.Payload))
					chunk.Data = append([]byte(nil), snapshot.Payload...)
					chunk.PayloadChecksum = weightedBytesChecksum(snapshot.Payload)
					chunk.ChunkChecksum = chunk.PayloadChecksum
				}
				q := Request{Operation: "install_snapshot", ClusterID: leader.cfg.ClusterID, ConfigHash: before.ConfigHash, NodeID: other, Term: before.Term, Snapshot: &chunk}
				if p, err := leader.Handle(ctx, other, q); err != nil || !p.Success {
					t.Fatalf("real same-term snapshot: %+v %v", p, err)
				}
			}
			once.Do(func() { close(release) })
			out := batchAwait(t, result)
			if !errors.Is(out.err, ErrIndeterminate) || !reflect.DeepEqual(out.indices, batchIndices(before.Last+1)) {
				t.Fatalf("retired batch became success: %+v", out)
			}
			leader.mu.Lock()
			retained := leader.pending != nil
			self := leader.match[leader.cfg.NodeID]
			leader.mu.Unlock()
			if retained || self > before.Last {
				t.Fatal("retired owner/self ACK survived")
			}
			if mode != "close" {
				for _, index := range out.indices {
					disk := pendingTestReadDisk(t, leader, index)
					if disk.entry != nil || disk.hard.Commit != before.Commit {
						t.Fatalf("retired ACK persisted batch: %+v", disk)
					}
				}
			}
		})
	}
}

func TestWeightedRaftBatchCatchesUpDurablePrefixBeforeWholeGroup(t *testing.T) {
	c, leader := pendingTestCluster(t)
	var lag, other string
	for _, m := range c.members {
		if m.ID != leader.cfg.NodeID {
			if lag == "" {
				lag = m.ID
			} else {
				other = m.ID
			}
		}
	}
	c.mu.Lock()
	c.blocked[leader.cfg.NodeID+":"+lag] = true
	c.mu.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	// An old single-command API WAL and multiple explicit groups precede the
	// group under test; the lagging peer must consume several bounded requests.
	weightedPropose(t, leader, "old-single-format")
	for i := 0; i < 2; i++ {
		if _, err := leader.ProposeBatchInTerm(ctx, leader.Status().Term, batchCommands(fmt.Sprint("prefix", i))); err != nil {
			t.Fatal(err)
		}
	}
	before := leader.Status()
	commands := batchCommands("after-prefix")
	var mu sync.Mutex
	var ranges [][2]uint64
	c.mu.Lock()
	c.responseHook = func(_ context.Context, from, to string, q Request, p Response) (Response, error) {
		if from == leader.cfg.NodeID && q.Operation == "append" && len(q.Entries) > 0 {
			if to == lag {
				mu.Lock()
				ranges = append(ranges, [2]uint64{q.Entries[0].Index, q.Entries[len(q.Entries)-1].Index})
				mu.Unlock()
			}
			if to == other && pendingTestContains(q, string(commands[0])) {
				return p, errors.New("only lagging voter may release this group")
			}
		}
		return p, nil
	}
	delete(c.blocked, leader.cfg.NodeID+":"+lag)
	c.mu.Unlock()
	indices, err := leader.ProposeBatchInTerm(ctx, before.Term, commands)
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	got := append([][2]uint64(nil), ranges...)
	mu.Unlock()
	full := false
	for _, r := range got {
		if r[1] >= indices[0] {
			if r != [2]uint64{indices[0], indices[2]} {
				t.Fatalf("partial/mixed pending range sent: %v all=%v", r, got)
			}
			full = true
		}
	}
	if !full {
		t.Fatalf("lagging voter never ACKed complete group: %v", got)
	}
	for i, data := range commands {
		disk := pendingTestReadDisk(t, c.nodes[lag], indices[i])
		if disk.entry == nil || string(disk.entry.Data) != string(data) {
			t.Fatalf("lagging voter missing group: %+v", disk)
		}
	}
}

func TestWeightedRaftBatchSnapshotTailAndOldWALReopenTwice(t *testing.T) {
	c, leader := pendingTestCluster(t)
	id := leader.cfg.NodeID
	old := weightedPropose(t, leader, "old-WAL-command")
	snapshot := raftSnapshotNow(t, leader, c.machines[id])
	before := leader.Status()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	commands := batchCommands("snapshot-tail")
	indices, err := leader.ProposeBatchInTerm(ctx, before.Term, commands)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.LastIncludedIndex != old || indices[0] != old+1 {
		t.Fatalf("wrong snapshot-tail cut: snapshot=%+v indices=%v", snapshot, indices)
	}
	want := c.machines[id].snapshot()
	cfg := leader.cfg
	for _, m := range c.members {
		c.stop(m.ID)
	}
	for round := 0; round < 2; round++ {
		machine := newSnapshotTestFSM()
		cfg.Bootstrap = false
		cfg.Apply = machine.apply
		cfg.RestoreSnapshot = machine.restore
		cfg.ElectionTimeout = time.Hour
		cfg.HeartbeatInterval = time.Minute
		cfg.Call = func(context.Context, string, Request) (Response, error) {
			return Response{}, errors.New("reopen peers offline")
		}
		n, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Start(t.Context()); err != nil {
			_ = n.Close()
			t.Fatal(err)
		}
		s := n.Status()
		data, applied, restores := machine.view()
		// Compact only after actual restore and full tail replay have
		// established the preexisting verified-snapshot requirement.
		if err := n.CompactWAL(t.Context()); err != nil {
			_ = n.Close()
			t.Fatal(err)
		}
		if err := n.Close(); err != nil {
			t.Fatal(err)
		}
		if s.Last != indices[2] || s.Commit != indices[2] || s.Applied != indices[2] || s.SnapshotIndex != old || !reflect.DeepEqual(data, want) || !reflect.DeepEqual(applied, indices) || restores != 1 {
			t.Fatalf("reopen=%d snapshot/tail changed: %+v data=%v applied=%v restores=%d", round, s, data, applied, restores)
		}
	}
}

func TestWeightedRaftBatchLocalWriteTransactionCount(t *testing.T) {
	_, leader := pendingTestCluster(t)
	before := leader.Status()
	diskBefore := pendingTestReadDisk(t, leader, before.Last+1)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	indices, err := leader.ProposeBatchInTerm(ctx, before.Term, batchCommands("count-real-write-transactions"))
	if err != nil {
		t.Fatal(err)
	}
	after := pendingTestReadDisk(t, leader, indices[2])
	if after.txid-diskBefore.txid != 1 {
		t.Fatalf("explicit batch must use one real bbolt write transaction: before=%d after=%d delta=%d commands=%d", diskBefore.txid, after.txid, after.txid-diskBefore.txid, len(indices))
	}
	if after.hard.Commit != indices[2] || after.entry == nil {
		t.Fatalf("transaction did not persist complete committed tail: %+v", after)
	}
	t.Logf("commands=%d bbolt_tx_before=%d bbolt_tx_after=%d delta=%d commit=%d applied=%d", len(indices), diskBefore.txid, after.txid, after.txid-diskBefore.txid, after.hard.Commit, leader.Status().Applied)
}

func TestWeightedRaftBatchLocalTransactionFailureRollsBackWholeGroup(t *testing.T) {
	_, leader := pendingTestCluster(t)
	before := leader.Status()
	first := before.Last + 1
	diskBefore := pendingTestReadDisk(t, leader, first)
	leader.mu.Lock()
	leader.pendingCommitBefore = func() error { return errors.New("batch final transaction failed after all puts") }
	leader.mu.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	indices, err := leader.ProposeBatchInTerm(ctx, before.Term, batchCommands("rollback"))
	if !errors.Is(err, ErrIndeterminate) || !reflect.DeepEqual(indices, batchIndices(first)) {
		t.Fatalf("transaction failure lost range: %v %v", indices, err)
	}
	for _, index := range indices {
		disk := pendingTestReadDisk(t, leader, index)
		if disk.entry != nil || disk.hard.Commit != before.Commit || disk.txid != diskBefore.txid {
			t.Fatalf("partial batch survived rolled back transaction: %+v", disk)
		}
	}
	if s := leader.Status(); s.Ready || s.Last != before.Last || s.Commit != before.Commit || s.Applied != before.Applied {
		t.Fatalf("transaction failure published prefix: %+v", s)
	}
}
