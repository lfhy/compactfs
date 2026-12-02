package raft

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func weightedCapabilitySet() []Capability {
	return []Capability{{Name: "authority-engine", Version: 1}, {Name: "authority-migration-fence", Version: 1}}
}

func startWeightedCapabilityCluster(t *testing.T, missing string) *weightedHTTPCluster {
	t.Helper()
	members := []Member{{ID: "a", Weight: 1, Priority: 100}, {ID: "b", Weight: 1, Priority: 90}, {ID: "c", Weight: 1, Priority: 80}}
	c := newWeightedHTTPCluster(t, members)
	for _, member := range members {
		c.stop(member.ID)
	}
	wanted := weightedCapabilitySet()
	for _, member := range members {
		if member.ID != missing {
			c.capabilities[member.ID] = wanted
		}
	}
	for _, member := range members {
		c.start(member.ID, false)
	}
	return c
}

func waitWeightedCapabilityLeader(t *testing.T, c *weightedHTTPCluster) *Node {
	t.Helper()
	var leader *Node
	weightedWait(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, node := range c.nodes {
			if node != nil {
				status := node.Status()
				if status.Role == "leader" && status.Ready && status.Term > 0 {
					leader = node
					return true
				}
			}
		}
		return false
	})
	return leader
}

func weightedCapabilityLeaderID(c *weightedHTTPCluster, leader *Node) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, node := range c.nodes {
		if node == leader {
			return id
		}
	}
	return ""
}

func TestAllVoterCapabilityBarrierRequiresEveryVoter(t *testing.T) {
	c := startWeightedCapabilityCluster(t, "")
	leader := waitWeightedCapabilityLeader(t, c)
	wanted := weightedCapabilitySet()
	status := leader.Status()
	if err := leader.AllVoterCapabilityBarrier(context.Background(), status.Term, wanted); err != nil {
		t.Fatalf("all-voter capability barrier: %v", err)
	}
}

func TestAllVoterRequiredCapabilitiesBarrierPreservesExactAndMixedVoters(t *testing.T) {
	c := startWeightedCapabilityCluster(t, "")
	leader := waitWeightedCapabilityLeader(t, c)
	wanted := weightedCapabilitySet()
	required := wanted[:1]
	term := leader.Status().Term
	if err := leader.AllVoterCapabilityBarrier(context.Background(), term, required); !errors.Is(err, ErrCapabilityMismatch) {
		t.Fatalf("exact API accepted additional advertisements: %v", err)
	}
	if err := leader.AllVoterRequiredCapabilitiesBarrier(context.Background(), term, required); err != nil {
		t.Fatalf("required subset rejected additional advertisements: %v", err)
	}
	leaderID := weightedCapabilityLeaderID(c, leader)
	oldVoter := ""
	for _, member := range c.members {
		if member.ID != leaderID {
			oldVoter = member.ID
			break
		}
	}
	c.mu.Lock()
	c.responseHook = func(_ context.Context, _, target string, request Request, response Response) (Response, error) {
		if request.Operation == CapabilityProbeOperation && target == oldVoter {
			response.Capabilities = cloneCapabilities(required)
		}
		return response, nil
	}
	c.mu.Unlock()
	if err := leader.AllVoterRequiredCapabilitiesBarrier(context.Background(), term, required); err != nil {
		t.Fatalf("mixed old/new voters rejected old capability subset: %v", err)
	}
	if err := leader.AllVoterRequiredCapabilitiesBarrier(context.Background(), term, wanted); !errors.Is(err, ErrCapabilityMismatch) {
		t.Fatalf("mixed voter missing new capability accepted: %v", err)
	}
	for _, tc := range []struct {
		name string
		caps []Capability
	}{
		{"missing", nil},
		{"wrong version", []Capability{{Name: required[0].Name, Version: required[0].Version + 1}}},
		{"duplicate", []Capability{required[0], required[0]}},
		{"zero version", []Capability{{Name: required[0].Name, Version: 0}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c.mu.Lock()
			c.responseHook = func(_ context.Context, _, target string, request Request, response Response) (Response, error) {
				if request.Operation == CapabilityProbeOperation && target == oldVoter {
					response.Capabilities = tc.caps
				}
				return response, nil
			}
			c.mu.Unlock()
			if err := leader.AllVoterRequiredCapabilitiesBarrier(context.Background(), term, required); !errors.Is(err, ErrCapabilityMismatch) {
				t.Fatalf("invalid required advertisement accepted: %v", err)
			}
		})
	}
}

func TestAllVoterCapabilityBarrierMissingPeerFailsClosedAfterAllCalls(t *testing.T) {
	c := startWeightedCapabilityCluster(t, "c")
	leader := waitWeightedCapabilityLeader(t, c)
	wanted := weightedCapabilitySet()
	leaderID := weightedCapabilityLeaderID(c, leader)
	var probes atomic.Int64
	c.mu.Lock()
	previousRequestHook := c.requestHook
	c.requestHook = func(ctx context.Context, from, target string, request Request) (Request, error) {
		if request.Operation == CapabilityProbeOperation {
			probes.Add(1)
		}
		if previousRequestHook != nil {
			return previousRequestHook(ctx, from, target, request)
		}
		return request, nil
	}
	previousResponseHook := c.responseHook
	c.responseHook = func(ctx context.Context, from, target string, request Request, response Response) (Response, error) {
		if request.Operation == CapabilityProbeOperation && target != leaderID && target != "c" {
			timer := time.NewTimer(120 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return Response{}, ctx.Err()
			case <-timer.C:
			}
		}
		if previousResponseHook != nil {
			return previousResponseHook(ctx, from, target, request, response)
		}
		return response, nil
	}
	c.mu.Unlock()
	status := leader.Status()
	started := time.Now()
	err := leader.AllVoterCapabilityBarrier(context.Background(), status.Term, wanted)
	elapsed := time.Since(started)
	if !errors.Is(err, ErrCapabilityMismatch) {
		t.Fatalf("missing capability peer returned %v, want ErrCapabilityMismatch", err)
	}
	if got := probes.Load(); got != 2 {
		t.Fatalf("capability probe stopped before every remote voter: calls=%d want=2", got)
	}
	if elapsed < 100*time.Millisecond {
		t.Fatalf("capability barrier returned before delayed healthy voter: elapsed=%s", elapsed)
	}
}

func TestAllVoterCapabilityBarrierRejectsOldResponse(t *testing.T) {
	c := startWeightedCapabilityCluster(t, "")
	leader := waitWeightedCapabilityLeader(t, c)
	wanted := weightedCapabilitySet()
	leaderID := weightedCapabilityLeaderID(c, leader)
	c.mu.Lock()
	previous := c.responseHook
	c.responseHook = func(ctx context.Context, from, target string, request Request, response Response) (Response, error) {
		if request.Operation == CapabilityProbeOperation && target != leaderID {
			response.CapabilityVersion = 0
			response.Capabilities = nil
		}
		if previous != nil {
			return previous(ctx, from, target, request, response)
		}
		return response, nil
	}
	c.mu.Unlock()
	status := leader.Status()
	if err := leader.AllVoterCapabilityBarrier(context.Background(), status.Term, wanted); !errors.Is(err, ErrCapabilityMismatch) {
		t.Fatalf("old response accepted: %v", err)
	}
}

func TestAllVoterCapabilityBarrierRejectsPartitionWithHealthyMajority(t *testing.T) {
	c := startWeightedCapabilityCluster(t, "")
	leader := waitWeightedCapabilityLeader(t, c)
	leaderID := weightedCapabilityLeaderID(c, leader)
	isolated := ""
	for _, member := range c.members {
		if member.ID != leaderID {
			isolated = member.ID
			break
		}
	}
	var healthy []string
	for _, member := range c.members {
		if member.ID != isolated {
			healthy = append(healthy, member.ID)
		}
	}
	c.partition(healthy, []string{isolated})
	defer c.heal()
	status := leader.Status()
	err := leader.AllVoterCapabilityBarrier(context.Background(), status.Term, weightedCapabilitySet())
	if !errors.Is(err, ErrCapabilityMismatch) {
		t.Fatalf("partition with healthy majority returned %v", err)
	}
}

func TestAllVoterCapabilityBarrierRejectsExpectedTermChange(t *testing.T) {
	c := startWeightedCapabilityCluster(t, "")
	leader := waitWeightedCapabilityLeader(t, c)
	status := leader.Status()
	if err := leader.AllVoterCapabilityBarrier(context.Background(), status.Term+1, weightedCapabilitySet()); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("future expected term returned %v", err)
	}
}
