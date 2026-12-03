package raft

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Every transcript response comes from actual HTTP Handle. Initial successful
// replies are deliberately lost after Handle has persisted the request. No
// role, next/match, commit, applied, or verified-snapshot field is fabricated.
func TestWeightedRaftSnapshotForwardFloorAfterLostACKHTTP(t *testing.T) {
	const requestLimit = 16
	c := newWeightedHTTPClusterConfigured(t, []Member{{"a", 1, 10}, {"b", 1, 1}, {"c", 1, 1}}, func(cfg *Config) {
		cfg.ElectionTimeout = 2 * time.Second
		cfg.RPCTimeout = 2 * time.Second
	})
	leader := c.leader("a", "b", "c")
	leaderID, leaderTerm := leader.cfg.NodeID, leader.Status().Term
	var peers []string
	for _, m := range c.members {
		if m.ID != leaderID {
			peers = append(peers, m.ID)
		}
	}
	target, other := peers[0], peers[1]
	type exchange struct {
		Prev, PrevTerm, Commit, Match, Conflict uint64
		Entries                                 int
		Success                                 bool
	}
	var phase atomic.Int32
	var source uint64
	var transcriptMu sync.Mutex
	var transcript []exchange
	budgetReached, anchorReached, releaseAnchor := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var anchorOnce, releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseAnchor) }) }
	t.Cleanup(func() {
		release()
		c.cancel()
		for _, m := range c.members {
			c.mu.Lock()
			n := c.nodes[m.ID]
			c.mu.Unlock()
			if n != nil {
				if err := n.Close(); err != nil {
					t.Errorf("join owned node %s: %v", m.ID, err)
				}
			}
		}
		for _, server := range c.servers {
			address := server.Listener.Addr().String()
			server.Close()
			listener, err := net.Listen("tcp", address)
			if err != nil {
				t.Errorf("owned HTTP port %s not released: %v", address, err)
			} else if err := listener.Close(); err != nil {
				t.Errorf("close rebound owned port: %v", err)
			}
		}
		c.client.CloseIdleConnections()
		t.Log("owned resources joined: 3 real HTTP nodes closed, 3 ports rebound and closed")
	})
	lostACK := errors.New("deliberately lost real post-Handle ACK")
	budgetError := errors.New("snapshot forward-floor HTTP budget exhausted")
	hook := func(ctx context.Context, from, to string, q Request, response Response) (Response, error) {
		if from != leaderID || to != target || q.Operation != "append" || q.ReadID != "" {
			return response, nil
		}
		if phase.Load() == 0 {
			return Response{}, lostACK
		}
		x := exchange{Prev: q.PrevLogIndex, PrevTerm: q.PrevLogTerm, Commit: q.LeaderCommit, Match: response.MatchIndex,
			Conflict: response.ConflictIndex, Entries: len(q.Entries), Success: response.Success}
		transcriptMu.Lock()
		transcript = append(transcript, x)
		if len(transcript) == requestLimit {
			close(budgetReached)
		}
		transcriptMu.Unlock()
		if phase.Load() == 1 && response.Success && q.PrevLogIndex == source {
			anchorOnce.Do(func() { close(anchorReached) })
			select {
			case <-releaseAnchor:
			case <-ctx.Done():
				return Response{}, ctx.Err()
			}
		}
		return response, nil
	}
	var originalNext uint64
	// Arm ACK loss only after an old owner has retired; an earlier captured nil
	// hook must not race the first loss and accidentally advance next.
	weightedWait(t, func() bool {
		leader.mu.Lock()
		defer leader.mu.Unlock()
		if leader.inflight[target] {
			return false
		}
		c.mu.Lock()
		c.responseHook = hook
		c.requestHook = func(_ context.Context, from, to string, q Request) (Request, error) {
			if from == leaderID && to == target && q.Operation == "append" && phase.Load() != 0 {
				transcriptMu.Lock()
				full := len(transcript) >= requestLimit
				transcriptMu.Unlock()
				if full {
					return q, budgetError
				}
			}
			return q, nil
		}
		c.mu.Unlock()
		originalNext = leader.next[target]
		return true
	})
	for i := 0; i < 2; i++ {
		source = weightedPropose(t, leader, fmt.Sprintf("lost-ack-complete-prefix-%d", i))
	}
	weightedWait(t, func() bool {
		return c.nodes[target].Status().Applied == source && leader.Status().Applied == source
	})
	prefix := c.machines[leaderID].snapshot()
	if !reflect.DeepEqual(prefix, c.machines[target].snapshot()) {
		t.Fatal("target did not actually apply the complete committed prefix before snapshot")
	}
	leader.mu.Lock()
	lowNext := leader.next[target]
	leader.mu.Unlock()
	if lowNext != originalNext || lowNext > source || leader.Status().Last != source || leader.Status().Commit != source {
		t.Fatalf("ACK loss did not leave a legal low next/full current source: initial=%d next=%d source=%d status=%+v", originalNext, lowNext, source, leader.Status())
	}
	snapshot := raftSnapshotNow(t, c.nodes[target], c.machines[target])
	if snapshot.LastIncludedIndex != source {
		t.Fatalf("wrong actual target snapshot: %+v", snapshot)
	}
	c.stop(target)
	c.start(target, false)
	reopened := c.nodes[target]
	if c.machines[target].restoreCount() != 1 {
		t.Fatal("target did not execute actual cold restore")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	err := reopened.CompactWAL(ctx)
	cancel()
	if err != nil {
		t.Fatalf("real verified target compaction: %v", err)
	}
	if status := reopened.Status(); status.Applied != source || status.SnapshotIndex != source || !reflect.DeepEqual(prefix, c.machines[target].snapshot()) {
		t.Fatalf("cold snapshot/compaction did not retain complete source: %+v", status)
	}
	leader.mu.Lock()
	oldMatch, oldVoting, oldCommit := leader.match[target], leader.peerVoting[target], leader.state.Commit
	leader.mu.Unlock()
	phase.Store(1)
	leader.mu.Lock()
	leader.broadcastLocked()
	leader.mu.Unlock()
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	select {
	case <-anchorReached:
	case <-budgetReached:
		transcriptMu.Lock()
		got := append([]exchange(nil), transcript...)
		transcriptMu.Unlock()
		t.Fatalf("no successful snapshot anchor after %d real HTTP replies; target was already applied=%d; next=%d source=%d transcript=%+v", len(got), reopened.Status().Applied, lowNext, source, got)
	case <-timer.C:
		transcriptMu.Lock()
		got := append([]exchange(nil), transcript...)
		transcriptMu.Unlock()
		t.Fatalf("no actual successful snapshot anchor before deadline: %+v", got)
	}
	// The real anchor reply is still outside the leader. Only the search next
	// may have changed; a floor hint cannot supply quorum or native progress.
	leader.mu.Lock()
	if leader.next[target] != source+1 || leader.match[target] != oldMatch || leader.peerVoting[target] != oldVoting || leader.state.Commit != oldCommit || leader.applied != source {
		t.Errorf("floor changed more than probe position before exact ACK: next=%d match=%d/%d voting=%v/%v commit=%d/%d applied=%d", leader.next[target], leader.match[target], oldMatch, leader.peerVoting[target], oldVoting, leader.state.Commit, oldCommit, leader.applied)
	}
	leader.mu.Unlock()
	release()
	weightedWait(t, func() bool {
		leader.mu.Lock()
		defer leader.mu.Unlock()
		return leader.next[target] == source+1 && leader.match[target] == source && !leader.inflight[target]
	})
	phase.Store(2)
	transcriptMu.Lock()
	got := append([]exchange(nil), transcript...)
	transcriptMu.Unlock()
	sawFloor, sawAnchor := false, false
	for _, x := range got {
		if !x.Success && x.Prev < source && x.Conflict == source+1 {
			sawFloor = true
		}
		if x.Success && x.Prev == source && x.PrevTerm == snapshot.LastIncludedTerm && x.Match == source {
			sawAnchor = true
		}
	}
	if !sawFloor || !sawAnchor || len(got) >= requestLimit {
		t.Fatalf("missing real forward floor/exact anchor recovery: %+v", got)
	}
	t.Logf("actual ACK-loss floor recovery source=%d original_next=%d HTTP=%d/%d transcript=%+v", source, originalNext, len(got), requestLimit, got)
	c.partition([]string{leaderID, target}, []string{other})
	last := weightedPropose(t, leader, "post-floor-real-two-voter-quorum-command")
	if last != source+1 {
		t.Fatalf("post-floor command index=%d want=%d", last, source+1)
	}
	weightedWait(t, func() bool { return reopened.Status().Applied == last })
	if leader.Status().Term != leaderTerm || !reflect.DeepEqual(c.machines[leaderID].snapshot(), c.machines[target].snapshot()) {
		t.Fatal("post-floor original-term quorum/native state did not match")
	}
	c.heal()
	expected := c.machines[leaderID].snapshot()
	weightedWait(t, func() bool {
		for _, m := range c.members {
			if c.nodes[m.ID].Status().Applied != last || !reflect.DeepEqual(expected, c.machines[m.ID].snapshot()) {
				return false
			}
		}
		return true
	})
	c.stop(target)
	c.start(target, false)
	weightedWait(t, func() bool {
		return c.nodes[target].Status().Applied == last && reflect.DeepEqual(expected, c.machines[target].snapshot())
	})
	if c.machines[target].restoreCount() != 1 {
		t.Fatal("final cold reopen did not restore original snapshot and replay tail")
	}
}

// These are explicit response fault controls, not legal snapshot histories.
// Each request still reaches real HTTP Handle before only its reply is changed.
// Park the existing run seam to distinguish bounded owner exit from a ticker
// that merely starts another worker. No consensus/probe field is assigned.
func TestWeightedRaftSnapshotForwardFloorRejectsBadHintsHTTP(t *testing.T) {
	c := newWeightedHTTPClusterConfigured(t, []Member{{"a", 1, 10}, {"b", 1, 1}, {"c", 1, 1}}, func(cfg *Config) {
		cfg.ElectionTimeout = 2 * time.Second
		cfg.RPCTimeout = 2 * time.Second
	})
	leader := c.leader("a", "b", "c")
	var target string
	for _, m := range c.members {
		if m.ID != leader.cfg.NodeID {
			target = m.ID
			break
		}
	}
	parked, resume := make(chan struct{}), make(chan struct{})
	var parkedOnce sync.Once
	leader.mu.Lock()
	leader.afterReplicationBroadcast = func() {
		parkedOnce.Do(func() { close(parked) })
		select {
		case <-resume:
		case <-leader.ctx.Done():
		}
	}
	leader.mu.Unlock()
	t.Cleanup(func() {
		leader.mu.Lock()
		leader.afterReplicationBroadcast = nil
		leader.mu.Unlock()
		close(resume)
	})
	leader.notifyReplication()
	select {
	case <-parked:
	case <-time.After(3 * time.Second):
		t.Fatal("run did not park after its actual broadcast")
	}
	weightedWait(t, func() bool {
		leader.mu.Lock()
		defer leader.mu.Unlock()
		for _, busy := range leader.inflight {
			if busy {
				return false
			}
		}
		return true
	})
	before := leader.Status()
	if before.Commit != before.Last || before.Last != before.Applied {
		t.Fatalf("fault control requires a fully applied durable cut: %+v", before)
	}
	prefix := c.machines[target].snapshot()
	for _, tc := range []struct {
		name         string
		requests     uint64
		next         uint64
		responseHint func(uint64) uint64
	}{
		{"beyond-durable-commit", 1, before.Last + 1, func(uint64) uint64 { return before.Commit + 2 }},
		{"max-uint", 1, before.Last + 1, func(uint64) uint64 { return ^uint64(0) }},
		{"index-one-stops", 2, 1, func(uint64) uint64 { return 1 }},
		// The previous actual owner searched down to1. A false higher floor
		// is then followed by an anchor rejection trying to go below it.
		{"floor-anchor-cannot-oscillate", 2, before.Last + 1, func(call uint64) uint64 {
			if call == 1 {
				return before.Last + 1
			}
			return 1
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Uint64
			c.mu.Lock()
			c.responseHook = func(_ context.Context, from, to string, q Request, response Response) (Response, error) {
				if from != leader.cfg.NodeID || to != target || q.Operation != "append" || q.ReadID != "" {
					return response, nil
				}
				n := calls.Add(1)
				if n > 8 {
					return Response{}, errors.New("bad-hint control exhausted bounded real HTTP budget")
				}
				response.Success, response.MatchIndex = false, 0
				response.ConflictIndex = tc.responseHint(n)
				return response, nil
			}
			c.mu.Unlock()
			leader.mu.Lock()
			match, voting, commit, applied := leader.match[target], leader.peerVoting[target], leader.state.Commit, leader.applied
			leader.startPeerReplicationLocked(target)
			leader.mu.Unlock()
			weightedWait(t, func() bool {
				leader.mu.Lock()
				defer leader.mu.Unlock()
				return !leader.inflight[target]
			})
			leader.mu.Lock()
			if calls.Load() != tc.requests || leader.next[target] != tc.next || leader.match[target] != match || leader.peerVoting[target] != voting || leader.state.Commit != commit || leader.applied != applied {
				t.Errorf("bad hint changed quorum or failed bounded exit: calls=%d/%d next=%d/%d match=%d/%d voting=%v/%v commit=%d/%d applied=%d/%d", calls.Load(), tc.requests, leader.next[target], tc.next, leader.match[target], match, leader.peerVoting[target], voting, leader.state.Commit, commit, leader.applied, applied)
			}
			leader.mu.Unlock()
			if !reflect.DeepEqual(prefix, c.machines[target].snapshot()) || leader.Status().Term != before.Term {
				t.Fatal("response fault changed native contents or term")
			}
		})
	}
}
