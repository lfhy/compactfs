package raft

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// These tests use the existing real HTTP/Node/bbolt cluster. Only the leader's
// scheduling is paused: follower Handle still persists before returning ACK.
// Holding run after a real broadcast prevents its ticker from rescuing a lost
// handoff; changing cfg.HeartbeatInterval after Start would not do that.
type replicationHandoffPause struct {
	leader        *Node
	workersPaused chan struct{}
	runPaused     chan struct{}
	workerRelease chan struct{}
	runRelease    chan struct{}
	workerOnce    sync.Once
	runOnce       sync.Once
	parkRun       atomic.Bool
	mu            sync.Mutex
	sent, paused  map[string]bool
	peerCount     int
}

func pauseReplicationHandoff(t *testing.T, c *weightedHTTPCluster, leader *Node, payload string) *replicationHandoffPause {
	t.Helper()
	p := &replicationHandoffPause{leader: leader, workersPaused: make(chan struct{}), runPaused: make(chan struct{}), workerRelease: make(chan struct{}), runRelease: make(chan struct{}), sent: map[string]bool{}, paused: map[string]bool{}, peerCount: len(c.members) - 1}
	t.Cleanup(func() { p.releaseWorkers(); p.releaseRun() })
	c.mu.Lock()
	c.requestHook = func(_ context.Context, from, to string, q Request) (Request, error) {
		if from == leader.cfg.NodeID && (pendingTestContains(q, payload) || payload == "" && q.Operation == "append" && q.ReadID == "") {
			p.mu.Lock()
			p.sent[to] = true
			p.mu.Unlock()
		}
		return q, nil
	}
	c.mu.Unlock()
	leader.mu.Lock()
	leader.beforeReplicationRelease = func(target string) {
		p.mu.Lock()
		stop := p.sent[target] && !p.paused[target]
		if stop {
			p.paused[target] = true
			if len(p.paused) == p.peerCount {
				close(p.workersPaused)
			}
		}
		p.mu.Unlock()
		if stop {
			select {
			case <-p.workerRelease:
			case <-leader.ctx.Done():
			}
		}
	}
	leader.afterReplicationBroadcast = func() {
		if p.parkRun.CompareAndSwap(true, false) {
			close(p.runPaused)
			select {
			case <-p.runRelease:
			case <-leader.ctx.Done():
			}
		}
	}
	leader.mu.Unlock()
	return p
}

func (p *replicationHandoffPause) releaseWorkers() {
	p.workerOnce.Do(func() { close(p.workerRelease) })
}
func (p *replicationHandoffPause) releaseRun() { p.runOnce.Do(func() { close(p.runRelease) }) }

func (p *replicationHandoffPause) consumeKickAndParkRun(t *testing.T) {
	t.Helper()
	select {
	case <-p.workersPaused:
	case <-time.After(2 * time.Second):
		t.Fatal("actual peer workers did not reach their release boundary")
	}
	p.parkRun.Store(true)
	p.leader.notifyReplication()
	select {
	case <-p.runPaused:
	case <-time.After(2 * time.Second):
		t.Fatal("actual run did not consume a kick and broadcast while peers were owned")
	}
	p.leader.mu.Lock()
	defer p.leader.mu.Unlock()
	for target := range p.paused {
		if !p.leader.inflight[target] {
			t.Fatalf("peer %s was released before the competing proposal", target)
		}
	}
}

func replicationHandoffAwaitPending(t *testing.T, leader *Node, payload string) {
	t.Helper()
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	for {
		leader.mu.Lock()
		pending := leader.pending != nil && string(leader.pending.entry.Data) == payload
		changed := leader.changed
		leader.mu.Unlock()
		if pending {
			// The proposal releases mu only after its immediate broadcast, so
			// this observes admission after the busy-peer kick was requested.
			return
		}
		select {
		case <-changed:
		case <-deadline.C:
			t.Fatal("competing proposal did not install its real pending entry")
		}
	}
}

func TestWeightedRaftReplicationHandoffDoesNotLoseProposalKick(t *testing.T) {
	c, leader := pendingTestCluster(t)
	before := leader.Status()
	const first = "handoff-first-durable-quorum"
	const next = "handoff-next-before-old-release"
	p := pauseReplicationHandoff(t, c, leader, first)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	initial, err := leader.ProposeInTermProof(ctx, before.Term, []byte(first))
	if err != nil {
		t.Fatal(err)
	}
	p.consumeKickAndParkRun(t)
	result := make(chan pendingTestOutcome, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		proof, err := leader.ProposeInTermProof(ctx, before.Term, []byte(next))
		result <- pendingTestOutcome{proof, err}
	}()
	t.Cleanup(func() {
		cancel()
		p.releaseWorkers()
		p.releaseRun()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("competing proposal did not return its owner")
		}
	})
	replicationHandoffAwaitPending(t, leader, next)
	p.releaseWorkers()
	select {
	case out := <-result:
		if out.err != nil || out.proof.Index != initial.Index+1 || out.proof.Applied < out.proof.Index {
			t.Fatalf("queued peer kick failed its real durable quorum/Apply: %+v", out)
		}
		if c.machines[leader.cfg.NodeID].snapshot()[out.proof.Index] != next {
			t.Fatal("handoff returned before actual local Apply")
		}
		durablePeers := 0
		for id, node := range c.nodes {
			if id == leader.cfg.NodeID {
				continue
			}
			disk := pendingTestReadDisk(t, node, out.proof.Index)
			if disk.entry != nil && string(disk.entry.Data) == next {
				durablePeers++
			}
		}
		if durablePeers == 0 {
			t.Fatal("handoff manufactured completion without a real durable remote append")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("lost replication kick: next proposal cannot reach an actual peer while the periodic run is parked")
	}
}

// Counting actual ordinary Call attempts, separately from independent ReadID
// RPCs, detects a cross-peer handoff loop rather than a synthetic kick counter.
func replicationHandoffCountCalls(c *weightedHTTPCluster, leader *Node, fault string) func() map[string]int {
	var mu sync.Mutex
	counts := map[string]int{}
	c.mu.Lock()
	previousRequest, previousResponse := c.requestHook, c.responseHook
	c.requestHook = func(ctx context.Context, from, to string, q Request) (Request, error) {
		if from == leader.cfg.NodeID && q.Operation == "append" && q.ReadID == "" {
			mu.Lock()
			counts[to]++
			mu.Unlock()
		}
		if previousRequest != nil {
			return previousRequest(ctx, from, to, q)
		}
		return q, nil
	}
	badPeer := ""
	for _, member := range c.members {
		if member.ID != leader.cfg.NodeID {
			badPeer = member.ID
			break
		}
	}
	c.responseHook = func(ctx context.Context, from, to string, q Request, response Response) (Response, error) {
		if previousResponse != nil {
			var err error
			response, err = previousResponse(ctx, from, to, q, response)
			if err != nil {
				return response, err
			}
		}
		if from == leader.cfg.NodeID && to == badPeer && q.Operation == "append" && q.ReadID == "" {
			switch fault {
			case "delivery-error":
				return response, errors.New("injected ACK delivery error after real Handle")
			case "wrong-match":
				response.MatchIndex++
			}
		}
		return response, nil
	}
	c.mu.Unlock()
	return func() map[string]int {
		mu.Lock()
		defer mu.Unlock()
		out := map[string]int{}
		for peer, count := range counts {
			out[peer] = count
		}
		return out
	}
}

func TestWeightedRaftReplicationHandoffCoalescesFaultsWithoutSpin(t *testing.T) {
	for _, fault := range []string{"delivery-error", "wrong-match"} {
		t.Run(fault, func(t *testing.T) {
			c, leader := pendingTestCluster(t)
			p := pauseReplicationHandoff(t, c, leader, "")
			counts := replicationHandoffCountCalls(c, leader, fault)
			leader.notifyReplication()
			p.consumeKickAndParkRun(t)
			// Several genuine external requests while each peer is still owned
			// coalesce; an error itself must not manufacture another kick.
			leader.mu.Lock()
			for i := 0; i < 3; i++ {
				leader.broadcastLocked()
			}
			leader.mu.Unlock()
			before := counts()
			p.releaseWorkers()
			weightedWait(t, func() bool {
				after := counts()
				for peer, count := range before {
					if after[peer] < count+1 {
						return false
					}
				}
				leader.mu.Lock()
				defer leader.mu.Unlock()
				for peer := range before {
					if leader.inflight[peer] {
						return false
					}
				}
				return true
			})
			// The periodic run is still parked. With no new external kick or
			// progress, both healthy and faulty peers must become quiet.
			time.Sleep(100 * time.Millisecond)
			after := counts()
			for peer, count := range before {
				if after[peer] != count+1 {
					t.Fatalf("peer handoff self-retried without another kick (%s): before=%v after=%v", fault, before, after)
				}
			}
		})
	}
}

func TestWeightedRaftReplicationHandoffStopsOnTermChangeOrClose(t *testing.T) {
	for _, boundary := range []string{"higher-term", "close"} {
		t.Run(boundary, func(t *testing.T) {
			c, leader := pendingTestCluster(t)
			p := pauseReplicationHandoff(t, c, leader, "handoff-before-retirement")
			counts := replicationHandoffCountCalls(c, leader, "")
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if _, err := leader.ProposeInTermProof(ctx, leader.Status().Term, []byte("handoff-before-retirement")); err != nil {
				t.Fatal(err)
			}
			p.consumeKickAndParkRun(t)
			before := counts()
			if boundary == "close" {
				// Both hooks honor the real lifecycle cancellation. Close must
				// join them without restarting any queued peer owner.
				if err := leader.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				status := leader.Status()
				peer := ""
				for _, member := range c.members {
					if member.ID != leader.cfg.NodeID {
						peer = member.ID
						break
					}
				}
				response, err := leader.Handle(ctx, peer, Request{Operation: "append", ClusterID: leader.cfg.ClusterID, ConfigHash: status.ConfigHash, NodeID: peer, Term: status.Term + 1, PrevLogIndex: status.Last, PrevLogTerm: status.Term, LeaderCommit: status.Commit})
				if err != nil || !response.Success || leader.Status().Role != "follower" {
					t.Fatalf("actual higher-term handler did not retire leader: %+v %v", response, err)
				}
				p.releaseWorkers()
				weightedWait(t, func() bool {
					leader.mu.Lock()
					defer leader.mu.Unlock()
					for peer := range before {
						if leader.inflight[peer] {
							return false
						}
					}
					return true
				})
			}
			if after := counts(); !sameReplicationHandoffCounts(before, after) {
				t.Fatalf("retired node restarted a queued peer: before=%v after=%v", before, after)
			}
		})
	}
}

func sameReplicationHandoffCounts(a, b map[string]int) bool {
	if len(a) != len(b) {
		return false
	}
	for peer, count := range a {
		if b[peer] != count {
			return false
		}
	}
	return true
}

func TestWeightedRaftReplicationHandoffPreservesCancelledPendingBeforeNext(t *testing.T) {
	c, leader := pendingTestCluster(t)
	before := leader.Status()
	const first = "handoff-cancelled-pending"
	const next = "handoff-after-cancelled-pending"
	p := pauseReplicationHandoff(t, c, leader, first)
	var acceptACK atomic.Bool
	c.mu.Lock()
	c.responseHook = func(_ context.Context, from, _ string, q Request, response Response) (Response, error) {
		if from == leader.cfg.NodeID && pendingTestContains(q, first) && !acceptACK.Load() {
			response.VotingReady = false
		}
		return response, nil
	}
	c.mu.Unlock()
	firstCtx, cancelFirst := context.WithCancel(t.Context())
	defer cancelFirst()
	firstResult := make(chan pendingTestOutcome, 1)
	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		proof, err := leader.ProposeInTermProof(firstCtx, before.Term, []byte(first))
		firstResult <- pendingTestOutcome{proof, err}
	}()
	t.Cleanup(func() {
		cancelFirst()
		p.releaseWorkers()
		p.releaseRun()
		select {
		case <-firstDone:
		case <-time.After(time.Second):
			t.Error("cancelled pending proposal retained its caller")
		}
	})
	p.consumeKickAndParkRun(t)
	cancelFirst()
	cancelled := pendingTestOutcomeWithin(t, firstResult)
	if !errors.Is(cancelled.err, ErrIndeterminate) || !errors.Is(cancelled.err, context.Canceled) || cancelled.proof.Index != before.Last+1 {
		t.Fatalf("pending cancellation lost its ambiguous index: %+v", cancelled)
	}
	disk := pendingTestReadDisk(t, leader, cancelled.proof.Index)
	if disk.entry == nil || string(disk.entry.Data) != first || disk.hard.Commit != before.Commit {
		t.Fatalf("cancelled pending was not retained as the original durable uncommitted tail: %+v", disk)
	}
	acceptACK.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result := make(chan pendingTestOutcome, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		proof, err := leader.ProposeInTermProof(ctx, before.Term, []byte(next))
		result <- pendingTestOutcome{proof, err}
	}()
	t.Cleanup(func() {
		cancel()
		p.releaseWorkers()
		p.releaseRun()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("next proposal retained its caller")
		}
	})
	weightedWait(t, func() bool { return leader.Status().Last == cancelled.proof.Index+1 })
	p.releaseWorkers()
	out := pendingTestOutcomeWithin(t, result)
	if out.err != nil || out.proof.Index != cancelled.proof.Index+1 {
		t.Fatalf("handoff did not complete the distinct next proposal: %+v", out)
	}
	if state := c.machines[leader.cfg.NodeID].snapshot(); state[cancelled.proof.Index] != first || state[out.proof.Index] != next {
		t.Fatalf("handoff reused a cancelled index or lost committed application: %+v", state)
	}
}
