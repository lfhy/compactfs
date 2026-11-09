package clustermeta

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestWeightedRaftReadQuorumAddsNoWALAndRejectsOldRound(t *testing.T) {
	c := newWeightedHTTPCluster(t, []WeightedMember{{"a", 1, 10}, {"b", 1, 1}, {"c", 1, 1}})
	leader := c.leader("a", "b", "c")
	before := leader.Status().Last
	for i := 0; i < 12; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := leader.ReadBarrier(ctx)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
	}
	if leader.Status().Last != before {
		t.Fatal("steady linearizable reads grew the WAL")
	}
	c.mu.Lock()
	c.responseHook = func(_ context.Context, from, to string, q WeightedRaftRequest, p WeightedRaftResponse) (WeightedRaftResponse, error) {
		if from == leader.cfg.NodeID && q.ReadID != "" {
			p.ReadID = "prior-round-nonce"
		}
		return p, nil
	}
	c.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 140*time.Millisecond)
	err := leader.ReadBarrier(ctx)
	cancel()
	if err == nil {
		t.Fatal("old-round heartbeat ACK passed fresh quorum check")
	}
	if leader.Status().Last != before {
		t.Fatal("failed read round appended noop after current-term commit")
	}
	c.mu.Lock()
	c.responseHook = nil
	c.mu.Unlock()
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	err = leader.ReadBarrier(ctx)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
}
func TestWeightedRaftReadQuorumWaitsForTimedOutCommittedApply(t *testing.T) {
	c := newWeightedHTTPCluster(t, []WeightedMember{{"a", 1, 1}})
	leader := c.leader("a")
	machine := c.machines["a"]
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	machine.mu.Lock()
	machine.block = release
	machine.entered = entered
	machine.mu.Unlock()
	writeCtx, stopWrite := context.WithTimeout(context.Background(), 60*time.Millisecond)
	index, err := leader.Propose(writeCtx, []byte("committed-owned-apply"))
	stopWrite()
	if !errors.Is(err, ErrIndeterminate) || index == 0 {
		t.Fatalf("expected indeterminate native gap: %d %v", index, err)
	}
	select {
	case <-entered:
	default:
		t.Fatal("native Apply did not enter")
	}
	before := leader.Status().Last
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	err = leader.ReadBarrier(ctx)
	cancel()
	if err == nil {
		t.Fatal("read quorum passed an unapplied captured log tail")
	}
	if leader.Status().Last != before {
		t.Fatal("native wait appended another noop")
	}
	close(release)
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	err = leader.ReadBarrier(ctx)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	if leader.Status().Applied < index || leader.Status().Last != before {
		t.Fatal("read did not retain and apply original indeterminate write")
	}
}
func TestWeightedRaftReadQuorumCommitsEarlierPendingTail(t *testing.T) {
	c := newWeightedHTTPCluster(t, []WeightedMember{{"a", 1, 10}, {"b", 1, 1}, {"c", 1, 1}})
	leader := c.leader("a", "b", "c")
	for _, node := range c.nodes {
		node.mu.Lock()
		node.cfg.ElectionTimeout = 2 * time.Second
		node.resetElectionLocked()
		node.mu.Unlock()
	}
	var others []string
	for _, m := range c.members {
		if m.ID != leader.cfg.NodeID {
			others = append(others, m.ID)
		}
	}
	c.partition([]string{leader.cfg.NodeID}, others)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	index, err := leader.Propose(ctx, []byte("pending-tail"))
	cancel()
	if index == 0 || !errors.Is(err, ErrIndeterminate) {
		t.Fatalf("pending proposal outcome %d %v", index, err)
	}
	if leader.Status().Commit >= index {
		t.Fatal("isolated write committed")
	}
	c.heal()
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	err = leader.ReadBarrier(ctx)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	if s := leader.Status(); s.Commit < index || s.Applied < index || s.Last != index {
		t.Fatalf("read skipped pending tail or grew WAL: %+v", s)
	}
	if got := c.machines[leader.cfg.NodeID].snapshot()[index]; got != "pending-tail" {
		t.Fatalf("pending tail not applied: %q", got)
	}
}
func TestWeightedRaftReadQuorumDelayedRepliesCannotCrossTerm(t *testing.T) {
	c := newWeightedHTTPCluster(t, []WeightedMember{{"a", 1, 10}, {"b", 1, 1}, {"c", 1, 1}})
	leader := c.leader("a", "b", "c")
	before := leader.Status()
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	c.mu.Lock()
	c.responseHook = func(ctx context.Context, from, to string, q WeightedRaftRequest, p WeightedRaftResponse) (WeightedRaftResponse, error) {
		if from == leader.cfg.NodeID && q.ReadID != "" {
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
	result := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		result <- leader.ReadBarrier(ctx)
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("read response did not reach delay point")
	}
	other := ""
	for _, m := range c.members {
		if m.ID != leader.cfg.NodeID {
			other = m.ID
			break
		}
	}
	request := WeightedRaftRequest{Operation: "vote", ClusterID: leader.cfg.ClusterID, ConfigHash: before.ConfigHash, NodeID: other, Term: before.Term + 1, LastLogIndex: before.Last, LastLogTerm: before.Term}
	if _, err := leader.Handle(context.Background(), other, request); err != nil {
		t.Fatal(err)
	}
	close(release)
	select {
	case err := <-result:
		if !errors.Is(err, ErrNotLeader) {
			t.Fatalf("delayed old-term ACK admitted read: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("read did not observe stepdown")
	}
	if leader.Status().Last != before.Last {
		t.Fatal("read appended a log entry despite established term")
	}
}

func TestWeightedRaftReadQuorumCancellationAndCloseReleaseRPC(t *testing.T) {
	c := newWeightedHTTPCluster(t, []WeightedMember{{"a", 1, 10}, {"b", 1, 1}, {"c", 1, 1}})
	leader := c.leader("a", "b", "c")
	before := leader.Status().Last
	cancelled, stop := context.WithCancel(context.Background())
	stop()
	if err := leader.ReadBarrier(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("already cancelled read: %v", err)
	}
	if leader.Status().Last != before {
		t.Fatal("cancelled read appended log")
	}
	entered := make(chan struct{}, 2)
	c.mu.Lock()
	c.responseHook = func(ctx context.Context, from, to string, q WeightedRaftRequest, p WeightedRaftResponse) (WeightedRaftResponse, error) {
		if from == leader.cfg.NodeID && q.ReadID != "" {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return p, ctx.Err()
		}
		return p, nil
	}
	c.mu.Unlock()
	result := make(chan error, 1)
	go func() { result <- leader.ReadBarrier(context.Background()) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("fresh read RPC never began")
	}
	closed := make(chan error, 1)
	go func() { closed <- leader.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close leaked quorum RPC")
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("closed read admitted")
		}
	case <-time.After(time.Second):
		t.Fatal("read barrier leaked on Close")
	}
}
