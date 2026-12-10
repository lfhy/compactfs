package authority_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// TestWeightedAuthorityFollowerServingDrainUnderMigration exercises the
// migration-hold lifecycle as a real three-voter weighted consensus change: a
// follower proves the exact hold through its applied state, the leader records
// a pre-serving exclusion at that follower's cut, every member applies it, and
// the same retired leader can clear the exact record without reopening serving.
func TestWeightedAuthorityFollowerServingDrainUnderMigration(t *testing.T) {
	f := newWeightedAuthorityCluster(t, true)
	leader := f.leader("a", "b", "c")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	token := strings.Repeat("ab", 32)
	template := cm.NewMigrationFenceTemplate(strings.Repeat("1", 32), strings.Repeat("2", 32), strings.Repeat("3", 32),
		cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1})
	operation, err := leader.authority.FenceAndBeginMigrationOperation(ctx, template, token)
	if err != nil {
		t.Fatalf("fence and begin: %v", err)
	}
	fencedLeader := leader.authority.Status()
	if fencedLeader.Role != cm.Leader || fencedLeader.Active || fencedLeader.Activation == 0 ||
		fencedLeader.Pending || fencedLeader.Last != fencedLeader.Committed || fencedLeader.Committed != fencedLeader.Applied {
		t.Fatalf("leader is not a retired stable cut: %+v", fencedLeader)
	}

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
			fence, applied := node.authority.MigrationFence()
			status := node.authority.Status()
			if applied && fence.MigrationID == operation.MigrationID && status.Role == cm.Follower &&
				status.Ready && status.VotingReady && !status.Pending && !status.Active &&
				status.LeaderID == fencedLeader.NodeID && status.Term == fencedLeader.Term &&
				status.Last >= status.Committed && status.Committed >= status.Applied && status.Applied <= fencedLeader.Applied {
				followerID, followerStatus = member.ID, status
				return true
			}
		}
		return false
	})

	wrong := operation
	wrong.FenceSHA256 = strings.Repeat("0", 64)
	if _, err := leader.authority.BeginServingDrainForMemberUnderMigration(ctx, wrong, followerStatus); !errors.Is(err, cm.ErrMigrationMismatch) {
		t.Fatalf("wrong fence digest err=%v, want ErrMigrationMismatch", err)
	}
	if _, ok := leader.authority.ServingDrain(followerID); ok {
		t.Fatal("wrong hold wrote a follower drain")
	}
	if _, err := leader.authority.BeginServingDrainForMemberUnderMigration(ctx, operation, fencedLeader); !errors.Is(err, cm.ErrServingDrainMismatch) {
		t.Fatalf("leader self-target under hold err=%v, want ErrServingDrainMismatch", err)
	}

	drain, err := leader.authority.BeginServingDrainForMemberUnderMigration(ctx, operation, followerStatus)
	if err != nil {
		t.Fatalf("begin follower drain under hold: %v", err)
	}
	if drain.NodeID != followerID || drain.Phase != "preserving" || drain.Version != 2 ||
		drain.Term != followerStatus.Term || drain.ConsensusEpoch != followerStatus.Epoch ||
		drain.Incarnation != followerStatus.Incarnation || drain.Applied != followerStatus.Applied ||
		drain.HeadHash != followerStatus.HeadHash || len(drain.Evidence) != 0 {
		t.Fatalf("unexpected hold-aware follower drain: %+v target=%+v", drain, followerStatus)
	}
	awaitWeightedAuthority(t, func() bool {
		f.mu.Lock()
		node := f.nodes[followerID]
		f.mu.Unlock()
		if node == nil {
			return false
		}
		current, ok := node.authority.ServingDrain(followerID)
		return ok && current.ID == drain.ID && current.Epoch == drain.Epoch
	})
	if _, err := leader.authority.BeginServingDrainForMemberUnderMigration(ctx, operation, followerStatus); !errors.Is(err, cm.ErrServingDrained) {
		t.Fatalf("repeat hold-aware follower drain err=%v, want ErrServingDrained", err)
	}
	if err := leader.authority.EndServingDrainUnderMigration(ctx, wrong, followerID, drain.ID, drain.Epoch); !errors.Is(err, cm.ErrMigrationMismatch) {
		t.Fatalf("wrong hold end err=%v, want ErrMigrationMismatch", err)
	}
	if err := leader.authority.EndServingDrainUnderMigration(ctx, operation, followerID, drain.ID, drain.Epoch); err != nil {
		t.Fatalf("end follower drain under hold: %v", err)
	}
	if _, ok := leader.authority.ServingDrain(followerID); ok {
		t.Fatal("hold-aware end retained the follower drain")
	}
	if fence, ok := leader.authority.MigrationFence(); !ok || fence.MigrationID != operation.MigrationID || fence.OperationToken != token {
		t.Fatalf("hold-aware end changed the migration hold: fence=%+v ok=%t", fence, ok)
	}
	if after := leader.authority.Status(); after.Active || after.Last != fencedLeader.Last || after.Applied != fencedLeader.Applied {
		t.Fatalf("hold-aware end changed serving or the retired cut: after=%+v before=%+v", after, fencedLeader)
	}
}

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

// TestWeightedAuthorityServingDrainV2RequiresEveryVoter covers the rolling
// upgrade boundary for the v2 preserving record. A new begin and the clear of
// an active v2 record must fail before proposal while any voter does not
// advertise the independent serving-drain-v2 capability. Neither refusal may
// append a control record or advance any member's application cut.
func TestWeightedAuthorityServingDrainV2RequiresEveryVoter(t *testing.T) {
	f := newWeightedAuthorityCluster(t, true)
	leader := f.leader("a", "b", "c")

	var target, blocker *weightedAuthorityNode
	var targetStatus cm.Status
	leaderStatus := leader.authority.Status()
	awaitWeightedAuthority(t, func() bool {
		var followers []*weightedAuthorityNode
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
				followers = append(followers, node)
			}
		}
		if len(followers) < 2 {
			return false
		}
		target, blocker = followers[0], followers[1]
		targetStatus = target.authority.Status()
		return true
	})

	type appliedCut struct {
		last      uint64
		committed uint64
		applied   uint64
	}
	cuts := func() map[string]appliedCut {
		out := make(map[string]appliedCut, len(f.members))
		for _, member := range f.members {
			f.mu.Lock()
			node := f.nodes[member.ID]
			f.mu.Unlock()
			if node == nil {
				continue
			}
			status := node.authority.Status()
			out[member.ID] = appliedCut{last: status.Last, committed: status.Committed, applied: status.Applied}
		}
		return out
	}
	requireUnchanged := func(before, after map[string]appliedCut) {
		t.Helper()
		if len(before) != len(after) {
			t.Fatalf("member cut set changed: before=%v after=%v", before, after)
		}
		for id, want := range before {
			if got := after[id]; got != want {
				t.Fatalf("capability refusal advanced %s: before=%+v after=%+v", id, want, got)
			}
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	blocker.hideServingDrainV2Capability.Store(true)
	beforeBegin := cuts()
	if _, err := leader.authority.BeginServingDrainForMember(ctx, targetStatus); !errors.Is(err, cm.ErrNotReady) {
		t.Fatalf("begin without serving-drain-v2 on one voter err=%v, want ErrNotReady", err)
	}
	requireUnchanged(beforeBegin, cuts())
	for _, member := range f.members {
		f.mu.Lock()
		node := f.nodes[member.ID]
		f.mu.Unlock()
		if node == nil {
			continue
		}
		if _, ok := node.authority.ServingDrain(targetStatus.NodeID); ok {
			t.Fatalf("%s applied a drain after a definite capability refusal", member.ID)
		}
	}

	blocker.hideServingDrainV2Capability.Store(false)
	drain, err := leader.authority.BeginServingDrainForMember(ctx, targetStatus)
	if err != nil {
		t.Fatalf("begin after capability restoration: %v", err)
	}
	awaitWeightedAuthority(t, func() bool {
		for _, member := range f.members {
			f.mu.Lock()
			node := f.nodes[member.ID]
			f.mu.Unlock()
			got, ok := node.authority.ServingDrain(targetStatus.NodeID)
			if !ok || got.ID != drain.ID || got.Epoch != drain.Epoch {
				return false
			}
		}
		return true
	})

	blocker.hideServingDrainV2Capability.Store(true)
	beforeEnd := cuts()
	if err := leader.authority.EndServingDrain(ctx, targetStatus.NodeID, drain.ID, drain.Epoch); !errors.Is(err, cm.ErrNotReady) {
		t.Fatalf("active v2 end without one voter capability err=%v, want ErrNotReady", err)
	}
	requireUnchanged(beforeEnd, cuts())
	for _, member := range f.members {
		f.mu.Lock()
		node := f.nodes[member.ID]
		f.mu.Unlock()
		if node == nil {
			continue
		}
		got, ok := node.authority.ServingDrain(targetStatus.NodeID)
		if !ok || got.ID != drain.ID || got.Epoch != drain.Epoch {
			t.Fatalf("%s lost the active drain after a definite capability refusal: %+v ok=%t", member.ID, got, ok)
		}
	}

	blocker.hideServingDrainV2Capability.Store(false)
	if err := leader.authority.EndServingDrain(ctx, targetStatus.NodeID, drain.ID, drain.Epoch); err != nil {
		t.Fatalf("end after capability restoration: %v", err)
	}
	awaitWeightedAuthority(t, func() bool {
		for _, member := range f.members {
			f.mu.Lock()
			node := f.nodes[member.ID]
			f.mu.Unlock()
			if _, ok := node.authority.ServingDrain(targetStatus.NodeID); ok {
				return false
			}
		}
		return true
	})
}
