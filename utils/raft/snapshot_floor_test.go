package raft

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// This legal single-entry byte limit exposes conflict backtracking that a
// multi-entry batch can accidentally repair. All replies are from real HTTP
// handlers; the hooks only count/record and stop this test after a fixed budget.
func TestWeightedRaftSnapshotConflictFloorHTTP(t *testing.T) {
	const requestLimit = 16
	c := newWeightedHTTPClusterLimits(t, []Member{{"a", 1, 10}, {"b", 1, 1}, {"c", 1, 1}}, 2048, 64)
	old := c.leader("a", "b", "c")
	oldID := old.cfg.NodeID
	var others []string
	for _, m := range c.members {
		if m.ID != oldID {
			others = append(others, m.ID)
		}
	}
	var sourceLast uint64
	for i := 0; i < 3; i++ {
		sourceLast = weightedPropose(t, old, fmt.Sprintf("committed-prefix-%d-", i)+strings.Repeat("p", 160))
	}
	prefix := c.machines[oldID].snapshot()
	weightedWait(t, func() bool {
		for _, m := range c.members {
			if c.nodes[m.ID].Status().Applied != sourceLast || !reflect.DeepEqual(prefix, c.machines[m.ID].snapshot()) {
				return false
			}
		}
		return true
	})
	oldTerm := old.Status().Term
	c.partition([]string{oldID}, others)
	abandoned := "never-committed-old-tail-" + strings.Repeat("x", 160)
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Millisecond)
	pending, err := old.Propose(ctx, []byte(abandoned))
	cancel()
	if pending != sourceLast+1 || !errors.Is(err, ErrIndeterminate) {
		t.Fatalf("durable uncommitted tail: index=%d want=%d err=%v", pending, sourceLast+1, err)
	}
	before := old.Status()
	if before.Last != pending || before.Applied != sourceLast || before.Commit != sourceLast || before.Term != oldTerm {
		t.Fatalf("isolated old leader cut changed: %+v", before)
	}
	snap := raftSnapshotNow(t, old, c.machines[oldID])
	if snap.LastIncludedIndex != sourceLast || snap.LastIncludedTerm != oldTerm {
		t.Fatalf("wrong committed snapshot: %+v", snap)
	}
	// Compaction requires a snapshot restored by this runtime, so use the
	// actual cold lifecycle rather than manufacturing its verification proof.
	c.stop(oldID)
	c.start(oldID, false)
	old = c.nodes[oldID]
	if c.machines[oldID].restoreCount() != 1 {
		t.Fatal("cold snapshot was not actually restored")
	}
	ctx, cancel = context.WithTimeout(context.Background(), 3*time.Second)
	err = old.CompactWAL(ctx)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	if state := old.Status(); state.Last != pending || state.SnapshotIndex != sourceLast || state.Applied != sourceLast {
		t.Fatalf("compaction lost the original boundary or uncommitted tail: %+v", state)
	}
	second := c.leader(others...)
	secondTerm := second.Status().Term
	weightedPropose(t, second, "replacement-term-prefix-"+strings.Repeat("r", 160))
	replacementLast := second.Status().Last
	weightedWait(t, func() bool {
		for _, id := range others {
			if c.nodes[id].Status().Applied != replacementLast {
				return false
			}
		}
		return true
	})
	// A further real election starts with the replacement-term suffix already
	// durable. Its initial next for the still-isolated member is above that suffix,
	// so it must compare the conflicting previous term rather than append at S.
	c.stop(second.cfg.NodeID)
	c.start(second.cfg.NodeID, false)
	next := c.leader(others...)
	nextID, nextTerm := next.cfg.NodeID, next.Status().Term
	if nextTerm <= secondTerm {
		t.Fatalf("replacement prefix did not survive a real new election: second=%d now=%d", secondTerm, nextTerm)
	}
	if nextTerm <= oldTerm || next.Status().SnapshotIndex != 0 {
		t.Fatalf("replacement leader cut: %+v", next.Status())
	}
	replacementBefore := next.Status()
	finalIndex := weightedPropose(t, next, "majority-replacement-"+strings.Repeat("n", 160))
	if finalIndex != replacementBefore.Last+1 {
		t.Fatalf("unexpected replacement index %d want %d", finalIndex, replacementBefore.Last+1)
	}
	expected := c.machines[nextID].snapshot()
	for index, value := range prefix {
		if expected[index] != value {
			t.Fatalf("replacement leader changed committed prefix %d", index)
		}
	}
	type exchange struct {
		Prev, PrevTerm  uint64
		Entries         int
		First, Conflict uint64
		Success         bool
	}
	var mu sync.Mutex
	var transcript []exchange
	limitReached := make(chan struct{})
	budgetError := errors.New("snapshot conflict test HTTP budget exhausted")
	c.mu.Lock()
	c.requestHook = func(_ context.Context, from, target string, q Request) (Request, error) {
		if from == nextID && target == oldID && q.Operation == "append" {
			mu.Lock()
			full := len(transcript) >= requestLimit
			mu.Unlock()
			if full {
				return q, budgetError
			}
		}
		return q, nil
	}
	c.responseHook = func(_ context.Context, from, target string, q Request, response Response) (Response, error) {
		if from == nextID && target == oldID && q.Operation == "append" {
			x := exchange{Prev: q.PrevLogIndex, PrevTerm: q.PrevLogTerm, Entries: len(q.Entries), Conflict: response.ConflictIndex, Success: response.Success}
			if len(q.Entries) > 0 {
				x.First = q.Entries[0].Index
			}
			mu.Lock()
			transcript = append(transcript, x)
			if len(transcript) == requestLimit {
				close(limitReached)
			}
			mu.Unlock()
		}
		return response, nil
	}
	c.mu.Unlock()
	c.heal()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	complete := false
	for !complete {
		complete = old.Status().Applied == finalIndex && reflect.DeepEqual(expected, c.machines[oldID].snapshot())
		if complete {
			break
		}
		select {
		case <-limitReached:
			mu.Lock()
			got := append([]exchange(nil), transcript...)
			mu.Unlock()
			t.Fatalf("snapshot conflict stalled after %d real HTTP responses; snapshot=%d old=%+v leader=%+v transcript=%+v", len(got), sourceLast, old.Status(), next.Status(), got)
		case <-deadline.C:
			mu.Lock()
			got := append([]exchange(nil), transcript...)
			mu.Unlock()
			t.Fatalf("snapshot conflict did not converge within bounded deadline: transcript=%+v old=%+v", got, old.Status())
		case <-tick.C:
		}
	}
	mu.Lock()
	got := append([]exchange(nil), transcript...)
	mu.Unlock()
	t.Logf("snapshot=%d term=%d replacement_term=%d HTTP_count=%d/%d transcript=%+v", sourceLast, oldTerm, nextTerm, len(got), requestLimit, got)
	sawConflict, sawBoundaryAppend := false, false
	for _, x := range got {
		if !x.Success && x.Prev == sourceLast+1 {
			if x.Conflict != sourceLast+1 {
				t.Fatalf("conflict hint crossed immutable snapshot: %+v", x)
			}
			sawConflict = true
		}
		if x.Success && x.Prev == sourceLast && x.First == sourceLast+1 {
			sawBoundaryAppend = true
		}
		if x.Prev < sourceLast {
			t.Fatalf("conflict retry probed below snapshot: %+v", x)
		}
	}
	if !sawConflict || !sawBoundaryAppend {
		t.Fatalf("missing real conflict/boundary replacement: %+v", got)
	}
	if state := next.Status(); state.Term != nextTerm || state.Role != "leader" {
		t.Fatalf("unexpected leadership change: %+v", state)
	}
	weightedWait(t, func() bool {
		for _, m := range c.members {
			if c.nodes[m.ID].Status().Applied != finalIndex || !reflect.DeepEqual(expected, c.machines[m.ID].snapshot()) {
				return false
			}
		}
		return true
	})
	for _, m := range c.members {
		for _, value := range c.machines[m.ID].snapshot() {
			if value == abandoned {
				t.Fatalf("abandoned tail applied on %s", m.ID)
			}
		}
	}
	// Close owns and joins the follower's runtime before reopening its unchanged
	// directory. Cold restore plus its retained replacement tail must match fully.
	c.stop(oldID)
	c.start(oldID, false)
	weightedWait(t, func() bool {
		return c.nodes[oldID].Status().Applied == finalIndex && reflect.DeepEqual(expected, c.machines[oldID].snapshot())
	})
	c.mu.Lock()
	c.requestHook = nil
	c.responseHook = nil
	c.mu.Unlock()
	for _, m := range c.members {
		c.stop(m.ID)
	}
}
