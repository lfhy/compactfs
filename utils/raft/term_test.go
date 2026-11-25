package raft

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestWeightedRaftProposeInTermRejectsPreparedPayloadAfterReelection(t *testing.T) {
	c := newWeightedHTTPCluster(t, []Member{{"a", 5, 100}, {"b", 1, 1}, {"c", 1, 1}})
	// The weight-five member owns a real weighted majority, so campaigning uses
	// the actual election protocol without waiting for a randomized timer.
	c.nodes["a"].campaign()
	leader := c.leader("a")
	preparedTerm := leader.Status().Term
	<-leader.proposal
	result := make(chan struct {
		index uint64
		err   error
	}, 1)
	started := make(chan struct{})
	go func() {
		close(started)
		index, err := leader.ProposeInTerm(context.Background(), preparedTerm, []byte("stale prepared state"))
		result <- struct {
			index uint64
			err   error
		}{index, err}
	}()
	<-started
	current := leader.Status()
	request := Request{Operation: "vote", ClusterID: leader.cfg.ClusterID, ConfigHash: current.ConfigHash, NodeID: "b", Term: current.Term + 1, LastLogIndex: current.Last, LastLogTerm: current.Term}
	resp, err := leader.Handle(context.Background(), "b", request)
	if err != nil || !resp.VoteGranted {
		leader.proposal <- struct{}{}
		t.Fatalf("higher-term vote did not step down leader: %+v %v", resp, err)
	}
	leader.campaign()
	if s := leader.Status(); s.Role != "leader" || s.Term <= preparedTerm {
		leader.proposal <- struct{}{}
		t.Fatalf("same physical member did not regain leadership in a new term: %+v", s)
	}
	before := leader.Status().Last
	leader.proposal <- struct{}{}
	select {
	case outcome := <-result:
		if outcome.index != 0 || !errors.Is(outcome.err, ErrNotLeader) {
			t.Fatalf("stale prepare entered newer-term log: %+v", outcome)
		}
	case <-time.After(time.Second):
		t.Fatal("term-bound proposal leaked")
	}
	if leader.Status().Last != before {
		t.Fatal("rejected stale proposal changed the durable log")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if index, err := leader.ProposeInTerm(ctx, 0, []byte("missing term")); index != 0 || !errors.Is(err, ErrNotLeader) {
		t.Fatalf("zero expected term bypassed contract: %d %v", index, err)
	}
	proof, err := leader.ProposeInTermProof(ctx, leader.Status().Term, []byte("fresh prepared state"))
	if err != nil {
		t.Fatal(err)
	}
	if proof.Index == 0 || proof.Term == 0 || proof.Applied < proof.Index || proof.Role != "leader" || !proof.Ready {
		t.Fatalf("incomplete proposal proof: %+v", proof)
	}
	if got := c.machines["a"].snapshot()[proof.Index]; got != "fresh prepared state" {
		t.Fatalf("fresh current-term payload not applied: %q", got)
	}
}
