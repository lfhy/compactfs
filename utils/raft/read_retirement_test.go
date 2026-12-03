package raft

import (
	"context"
	"errors"
	"net"
	"os"
	"sync"
	"testing"
	"time"
)

// Park only the existing run scheduling seam, after a real HTTP broadcast.
// Followers and all read RPCs still execute real Handle/persistence. The run
// ticker was constructed at Start; changing cfg alone cannot keep it from
// rescuing a lost wakeup. No role, term, quorum or apply field is fabricated.
func readRetirementCluster(t *testing.T) (*weightedHTTPCluster, *Node, string, string) {
	t.Helper()
	if root := os.Getenv("COMPACTFS_READ_RETIREMENT_ROOT"); root != "" {
		t.Setenv("TMPDIR", root)
	}
	c := newWeightedHTTPCluster(t, []Member{{"a", 1, 10}, {"b", 1, 1}, {"c", 1, 1}})
	t.Cleanup(func() {
		c.cancel()
		for _, member := range c.members {
			if err := c.nodes[member.ID].Close(); err != nil {
				t.Errorf("owned node %s did not close cleanly: %v", member.ID, err)
			}
		}
		for _, server := range c.servers {
			address := server.Listener.Addr().String()
			server.Close()
			listener, err := net.Listen("tcp", address)
			if err != nil {
				t.Errorf("owned HTTP port %s was not released: %v", address, err)
				continue
			}
			if err := listener.Close(); err != nil {
				t.Errorf("owned port-rebind listener did not close: %v", err)
			}
		}
		c.client.CloseIdleConnections()
		t.Log("owned real HTTP resources closed: 3 nodes joined, 3 ports rebound and closed")
	})
	leader := c.leader("a", "b", "c")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	err := leader.ReadBarrier(ctx)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	for _, node := range c.nodes {
		node.mu.Lock()
		node.cfg.ElectionTimeout = 30 * time.Second
		node.resetElectionLocked()
		node.mu.Unlock()
	}
	parked, release := make(chan struct{}), make(chan struct{})
	var parkedOnce, releaseOnce sync.Once
	leader.mu.Lock()
	if leader.afterReplicationBroadcast != nil {
		leader.mu.Unlock()
		t.Fatal("existing run hook is already owned")
	}
	leader.afterReplicationBroadcast = func() {
		parkedOnce.Do(func() { close(parked) })
		select {
		case <-release:
		case <-leader.ctx.Done():
		}
	}
	leader.mu.Unlock()
	t.Cleanup(func() {
		leader.mu.Lock()
		leader.afterReplicationBroadcast = nil
		leader.mu.Unlock()
		releaseOnce.Do(func() { close(release) })
	})
	leader.notifyReplication()
	select {
	case <-parked:
	case <-time.After(2 * time.Second):
		t.Fatal("real leader run did not park after its broadcast")
	}
	idle := time.NewTimer(2 * time.Second)
	defer idle.Stop()
	poll := time.NewTicker(time.Millisecond)
	defer poll.Stop()
	for {
		leader.mu.Lock()
		busy := false
		for _, inFlight := range leader.inflight {
			busy = busy || inFlight
		}
		for _, inFlight := range leader.readInflight {
			busy = busy || inFlight
		}
		if !busy {
			// This controls only the read retry timer. The independently parked
			// run owns the original ticker, so no heartbeat can mask the case.
			leader.cfg.HeartbeatInterval = 5 * time.Second
			leader.cfg.RPCTimeout = 2 * time.Second
			leader.mu.Unlock()
			break
		}
		leader.mu.Unlock()
		select {
		case <-idle.C:
			t.Fatal("previous real RPC owners did not retire")
		case <-poll.C:
		}
	}
	var peers []string
	for _, member := range c.members {
		if member.ID != leader.cfg.NodeID {
			peers = append(peers, member.ID)
		}
	}
	return c, leader, peers[0], peers[1]
}

// The first round succeeds with fast, cancels old, and leaves old's real HTTP
// response in transport teardown. The next round skips old. Its only launched
// peer fails after old has already released its slot and emitted its signal.
// The failed round must notice the now-free skipped slot and obtain a NEW
// nonce-bound real quorum, rather than sleeping for HeartbeatInterval.
func TestWeightedRaftReadBarrierRetiredSkippedPeerRetriesWithoutHeartbeat(t *testing.T) {
	c, leader, fast, old := readRetirementCluster(t)
	before := leader.Status()
	oldEntered, releaseOld := make(chan struct{}), make(chan struct{})
	fastFailedEntered, releaseFastFailed := make(chan struct{}), make(chan struct{})
	var oldOnce, fastOnce, releaseOldOnce, releaseFastOnce sync.Once
	var mu sync.Mutex
	firstID, failedID := "", ""
	calls := make(map[string][]string)
	freshOldACKs := 0
	c.mu.Lock()
	c.requestHook = func(_ context.Context, from, to string, q Request) (Request, error) {
		if from == leader.cfg.NodeID && q.ReadID != "" {
			mu.Lock()
			if firstID == "" {
				firstID = q.ReadID
			} else if q.ReadID != firstID && failedID == "" {
				failedID = q.ReadID
			}
			calls[to] = append(calls[to], q.ReadID)
			mu.Unlock()
		}
		return q, nil
	}
	c.responseHook = func(_ context.Context, from, to string, q Request, p Response) (Response, error) {
		if from != leader.cfg.NodeID || q.ReadID == "" {
			return p, nil
		}
		mu.Lock()
		first, failed := firstID, failedID
		mu.Unlock()
		if q.ReadID == first {
			if to == old {
				oldOnce.Do(func() { close(oldEntered) })
				// Deliberately retain only transport teardown after cancellation;
				// the response was already returned by the actual follower Handle.
				<-releaseOld
			} else {
				<-oldEntered
			}
			return p, nil
		}
		if q.ReadID == failed && to == fast {
			fastOnce.Do(func() { close(fastFailedEntered) })
			<-releaseFastFailed
			return Response{}, errors.New("controlled completed-round transport failure")
		}
		if to == fast {
			return Response{}, errors.New("fast peer remains unavailable")
		}
		if p.Success && p.ReadID == q.ReadID && p.VotingReady && p.MatchIndex == before.Last {
			mu.Lock()
			freshOldACKs++
			mu.Unlock()
		}
		return p, nil
	}
	c.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	var readDone chan error
	t.Cleanup(func() {
		cancel()
		releaseOldOnce.Do(func() { close(releaseOld) })
		releaseFastOnce.Do(func() { close(releaseFastFailed) })
		if readDone != nil {
			select {
			case <-readDone:
			case <-time.After(2 * time.Second):
				t.Error("owned read caller did not join")
			}
		}
	})
	if err := leader.ReadBarrier(ctx); err != nil {
		t.Fatal(err)
	}
	readCtx, stop := context.WithTimeout(ctx, 750*time.Millisecond)
	defer stop()
	readDone = make(chan error, 1)
	go func() { readDone <- leader.ReadBarrier(readCtx) }()
	select {
	case <-fastFailedEntered:
	case <-ctx.Done():
		t.Fatal("second round did not reach its actual fast-peer response")
	}
	leader.mu.Lock()
	if !leader.readInflight[old] {
		leader.mu.Unlock()
		t.Fatal("second round did not skip the still-owned old peer")
	}
	leader.mu.Unlock()
	releaseOldOnce.Do(func() { close(releaseOld) })
	for {
		leader.mu.Lock()
		busy, changed := leader.readInflight[old], leader.changed
		leader.mu.Unlock()
		if !busy {
			break
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatal("cancelled old owner did not release its slot")
		}
	}
	// old's release and signal are now strictly BEFORE the failed current
	// response, hence before ReadBarrier's original post-round changed read.
	releaseFastOnce.Do(func() { close(releaseFastFailed) })
	select {
	case err := <-readDone:
		readDone = nil
		if err != nil {
			t.Fatalf("retired skipped peer waited for heartbeat instead of a fresh quorum: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("read caller did not return")
	}
	mu.Lock()
	fresh := freshOldACKs
	oldCalls := append([]string(nil), calls[old]...)
	first, failed := firstID, failedID
	mu.Unlock()
	if fresh != 1 || len(oldCalls) != 2 || oldCalls[0] != first || oldCalls[1] == first || oldCalls[1] == failed {
		t.Fatalf("read did not use exactly one fresh old-peer ACK: fresh=%d calls=%v first=%q failed=%q", fresh, oldCalls, first, failed)
	}
	if after := leader.Status(); after.Term != before.Term || after.Last != before.Last || after.Commit != before.Commit || after.Applied != before.Applied {
		t.Fatalf("read changed the established durable/apply cut: before=%+v after=%+v", before, after)
	}
}

// Ordinary failures must not turn readInflight retirement signals into a busy
// retry loop. Cover both no skipped peer and a genuinely still-owned skipped
// peer; only an observed transition of a skipped slot to free earns a retry.
func TestWeightedRaftReadBarrierFailedRoundKeepsHeartbeatBackoff(t *testing.T) {
	for _, skipOld := range []bool{false, true} {
		name := "ordinary-failures"
		if skipOld {
			name = "skipped-peer-still-owned"
		}
		t.Run(name, func(t *testing.T) {
			c, leader, fast, old := readRetirementCluster(t)
			before := leader.Status()
			oldEntered, releaseOld := make(chan struct{}), make(chan struct{})
			var oldOnce, releaseOnce sync.Once
			var mu sync.Mutex
			firstID := ""
			calls := make(map[string]int)
			c.mu.Lock()
			c.requestHook = func(_ context.Context, from, to string, q Request) (Request, error) {
				if from == leader.cfg.NodeID && q.ReadID != "" {
					mu.Lock()
					if firstID == "" {
						firstID = q.ReadID
					}
					calls[to]++
					mu.Unlock()
				}
				return q, nil
			}
			c.responseHook = func(_ context.Context, from, to string, q Request, p Response) (Response, error) {
				if from != leader.cfg.NodeID || q.ReadID == "" {
					return p, nil
				}
				mu.Lock()
				first := firstID
				mu.Unlock()
				if skipOld && q.ReadID == first {
					if to == old {
						oldOnce.Do(func() { close(oldEntered) })
						<-releaseOld
					} else {
						<-oldEntered
					}
					return p, nil
				}
				return Response{}, errors.New("ordinary read transport failure")
			}
			c.mu.Unlock()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			var done chan error
			t.Cleanup(func() {
				cancel()
				releaseOnce.Do(func() { close(releaseOld) })
				if done != nil {
					select {
					case <-done:
					case <-time.After(2 * time.Second):
						t.Error("owned failed-read caller did not join")
					}
				}
			})
			if skipOld {
				if err := leader.ReadBarrier(ctx); err != nil {
					t.Fatal(err)
				}
			}
			mu.Lock()
			startFast, startOld := calls[fast], calls[old]
			mu.Unlock()
			readCtx, stop := context.WithTimeout(ctx, 120*time.Millisecond)
			defer stop()
			done = make(chan error, 1)
			go func() { done <- leader.ReadBarrier(readCtx) }()
			select {
			case err := <-done:
				done = nil
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("failed quorum did not retain caller cancellation: %v", err)
				}
			case <-ctx.Done():
				t.Fatal("failed read did not finish")
			}
			mu.Lock()
			fastCalls, oldCalls := calls[fast]-startFast, calls[old]-startOld
			mu.Unlock()
			wantOld := 1
			if skipOld {
				wantOld = 0
			}
			if fastCalls != 1 || oldCalls != wantOld {
				t.Fatalf("ordinary failure bypassed heartbeat backoff: fast=%d old=%d wantOld=%d", fastCalls, oldCalls, wantOld)
			}
			if after := leader.Status(); after.Term != before.Term || after.Last != before.Last || after.Commit != before.Commit || after.Applied != before.Applied {
				t.Fatalf("failed read changed established durable/apply cut: before=%+v after=%+v", before, after)
			}
		})
	}
}
