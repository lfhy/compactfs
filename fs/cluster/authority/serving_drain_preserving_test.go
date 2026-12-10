package authority_test

import (
	"context"
	"errors"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// TestWeightedAuthorityFollowerServingDrainReplicatesAndClears proves that a
// leader can record a version-2 pre-serving exclusion for a healthy follower
// and that every member applies and clears the exact per-node record. The
// target follower is never required to own a Files barrier because it is not
// serving; the record is what prevents later publication if it becomes leader.
func TestWeightedAuthorityFollowerServingDrainReplicatesAndClears(t *testing.T) {
	f := newWeightedAuthorityCluster(t, true)
	leader := f.leader("a", "b", "c")
	leaderStatus := leader.authority.Status()

	var followerID string
	var followerStatus cm.Status
	awaitWeightedAuthority(t, func() bool {
		for _, member := range f.members {
			f.mu.Lock()
			node := f.nodes[member.ID]
			f.mu.Unlock()
			if node == nil || node == leader {
				continue
			}
			status := node.authority.Status()
			if status.Role == cm.Follower && status.VotingReady && !status.Pending &&
				status.LeaderID == leaderStatus.NodeID && status.Term == leaderStatus.Term &&
				status.Last >= status.Committed && status.Committed >= status.Applied {
				followerID, followerStatus = member.ID, status
				return true
			}
		}
		return false
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	drain, err := leader.authority.BeginServingDrainForMember(ctx, followerStatus)
	if err != nil {
		t.Fatalf("begin follower drain: %v", err)
	}
	if drain.NodeID != followerID || drain.Phase != "preserving" || drain.Version != 2 ||
		drain.Term != followerStatus.Term || drain.ConsensusEpoch != followerStatus.Epoch ||
		drain.Incarnation != followerStatus.Incarnation || drain.Applied != followerStatus.Applied ||
		drain.HeadHash != followerStatus.HeadHash {
		t.Fatalf("unexpected follower drain: %+v target=%+v", drain, followerStatus)
	}
	if drain.Activation != followerStatus.Activation {
		t.Fatalf("follower drain activation=%d want=%d", drain.Activation, followerStatus.Activation)
	}
	if _, ok := leader.authority.ServingDrain(followerID); !ok {
		t.Fatal("leader did not retain the follower drain")
	}
	awaitWeightedAuthority(t, func() bool {
		f.mu.Lock()
		node := f.nodes[followerID]
		f.mu.Unlock()
		if node == nil {
			return false
		}
		current, ok := node.authority.ServingDrain(followerID)
		return ok && current.ID == drain.ID && current.Epoch == drain.Epoch && current.Phase == "preserving"
	})

	if _, err := leader.authority.BeginServingDrainForMember(ctx, followerStatus); !errors.Is(err, cm.ErrServingDrained) {
		t.Fatalf("repeated follower drain error=%v, want ErrServingDrained", err)
	}
	if _, err := leader.authority.BeginServingDrainForMember(ctx, leaderStatus); !errors.Is(err, cm.ErrServingDrainMismatch) {
		t.Fatalf("leader self-target error=%v, want ErrServingDrainMismatch", err)
	}
	foreign := followerStatus
	foreign.NodeID = "not-a-member"
	if _, err := leader.authority.BeginServingDrainForMember(ctx, foreign); !errors.Is(err, cm.ErrServingDrainMismatch) {
		t.Fatalf("foreign target error=%v, want ErrServingDrainMismatch", err)
	}

	if err := leader.authority.EndServingDrain(ctx, followerID, drain.ID, drain.Epoch); err != nil {
		t.Fatalf("end follower drain: %v", err)
	}
	if _, ok := leader.authority.ServingDrain(followerID); ok {
		t.Fatal("leader retained the ended follower drain")
	}
	awaitWeightedAuthority(t, func() bool {
		f.mu.Lock()
		node := f.nodes[followerID]
		f.mu.Unlock()
		if node == nil {
			return false
		}
		_, ok := node.authority.ServingDrain(followerID)
		return !ok
	})
}
