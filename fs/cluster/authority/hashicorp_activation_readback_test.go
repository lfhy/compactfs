package authority

import (
	"errors"
	"strings"
	"testing"
)

// activationContinuationFixture builds the minimum detached member/status
// shape needed to exercise the monotonic continuation check. It deliberately
// bypasses whole-proof construction; the public entry point separately runs
// ValidateHashiCorpActivationReadbackEvidence over the immutable proof.
func activationContinuationFixture() (map[string]HashiCorpActivationReadbackMember, []HashiCorpMemberStatusReadback, HashiCorpTargetStateInventory) {
	ids := []string{"auth-1", "auth-2", "auth-3"}
	baseline := make(map[string]HashiCorpActivationReadbackMember, len(ids))
	readbacks := make([]HashiCorpMemberStatusReadback, 0, len(ids))
	inventory := HashiCorpTargetStateInventory{Members: make([]HashiCorpTargetStateRecord, 0, len(ids))}
	for index, id := range ids {
		role := Follower
		leader := "auth-3"
		if id == "auth-3" {
			role = Leader
		}
		app := HashiCorpApplicationCut{
			Version: 1, ClusterID: "auth-cluster", NodeID: id, PeerNodeID: "raft:" + id,
			Incarnation: "incarnation-1", Epoch: 3, Last: 2, Committed: 2, Applied: 2,
			HeadHash: strings.Repeat("a", 32), DomainApplied: map[string]uint64{"auth": 2},
		}
		baseline[id] = HashiCorpActivationReadbackMember{
			NodeID: id, Role: role, Term: 2, LeaderID: leader, Application: app,
			IdentitySHA256: strings.Repeat("1", 64), BootstrapSHA256: strings.Repeat("2", 64),
			SnapshotsSHA256: strings.Repeat("3", 64), RaftStoreSHA256: strings.Repeat(string(rune('4'+index)), 64),
			StateSHA256: strings.Repeat("5", 64),
		}
		readbacks = append(readbacks, HashiCorpMemberStatusReadback{
			Member: HashiCorpTargetMember{NodeID: id},
			Status: Status{Version: 1, ClusterID: "auth-cluster", NodeID: id, PeerNodeID: "raft:" + id,
				Incarnation: "incarnation-1", Epoch: 3, Role: role, Term: 2, LeaderID: leader,
				Last: 2, Committed: 2, Applied: 2, HeadHash: strings.Repeat("a", 32),
				DomainApplied: map[string]uint64{"auth": 2}},
		})
		inventory.Members = append(inventory.Members, HashiCorpTargetStateRecord{
			NodeID: id, IdentitySHA256: strings.Repeat("1", 64), BootstrapSHA256: strings.Repeat("2", 64),
			SnapshotsSHA256: strings.Repeat("3", 64), SnapshotFiles: 2, SnapshotBytes: 4096,
			RaftStoreSHA256: strings.Repeat("4", 64), StateSHA256: strings.Repeat("5", 64),
		})
	}
	return baseline, readbacks, inventory
}

func TestHashiCorpActivationReadbackContinuationAcceptsBusinessAdvance(t *testing.T) {
	baseline, readbacks, current := activationContinuationFixture()
	for index := range readbacks {
		readbacks[index].Status.Last = 3
		readbacks[index].Status.Committed = 3
		readbacks[index].Status.Applied = 3
		readbacks[index].Status.HeadHash = strings.Repeat("b", 32)
		readbacks[index].Status.DomainApplied["auth"] = 3
		current.Members[index].StateSHA256 = strings.Repeat("6", 64)
		current.Members[index].RaftStoreSHA256 = strings.Repeat("7", 64)
	}
	if err := validateHashiCorpActivationReadbackContinuationMembers(baseline, readbacks, current); err != nil {
		t.Fatalf("monotonic business advance rejected: %v", err)
	}
}

func TestHashiCorpActivationReadbackContinuationRejectsDrift(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(map[string]HashiCorpActivationReadbackMember, []HashiCorpMemberStatusReadback, *HashiCorpTargetStateInventory)
		wantErr error
	}{
		{"application-regression", func(_ map[string]HashiCorpActivationReadbackMember, r []HashiCorpMemberStatusReadback, _ *HashiCorpTargetStateInventory) {
			r[0].Status.Last, r[0].Status.Committed, r[0].Status.Applied = 1, 1, 1
			r[0].Status.DomainApplied["auth"] = 1
		}, ErrMigrationMismatch},
		{"pending-cut", func(_ map[string]HashiCorpActivationReadbackMember, r []HashiCorpMemberStatusReadback, _ *HashiCorpTargetStateInventory) {
			r[0].Status.Pending = true
		}, ErrMigrationMismatch},
		{"head-at-same-cut", func(_ map[string]HashiCorpActivationReadbackMember, r []HashiCorpMemberStatusReadback, _ *HashiCorpTargetStateInventory) {
			r[0].Status.HeadHash = strings.Repeat("b", 32)
		}, ErrMigrationMismatch},
		{"state-at-same-cut", func(_ map[string]HashiCorpActivationReadbackMember, _ []HashiCorpMemberStatusReadback, c *HashiCorpTargetStateInventory) {
			c.Members[0].StateSHA256 = strings.Repeat("6", 64)
		}, ErrMigrationMismatch},
		{"identity-drift", func(_ map[string]HashiCorpActivationReadbackMember, _ []HashiCorpMemberStatusReadback, c *HashiCorpTargetStateInventory) {
			c.Members[0].IdentitySHA256 = strings.Repeat("9", 64)
		}, ErrMigrationMismatch},
		{"bootstrap-drift", func(_ map[string]HashiCorpActivationReadbackMember, _ []HashiCorpMemberStatusReadback, c *HashiCorpTargetStateInventory) {
			c.Members[0].BootstrapSHA256 = strings.Repeat("9", 64)
		}, ErrMigrationMismatch},
		{"incarnation-drift", func(_ map[string]HashiCorpActivationReadbackMember, r []HashiCorpMemberStatusReadback, _ *HashiCorpTargetStateInventory) {
			r[0].Status.Incarnation = "incarnation-2"
		}, ErrMigrationMismatch},
		{"domain-regression", func(_ map[string]HashiCorpActivationReadbackMember, r []HashiCorpMemberStatusReadback, _ *HashiCorpTargetStateInventory) {
			r[0].Status.DomainApplied["auth"] = 1
		}, ErrMigrationMismatch},
		{"term-regression", func(_ map[string]HashiCorpActivationReadbackMember, r []HashiCorpMemberStatusReadback, _ *HashiCorpTargetStateInventory) {
			r[0].Status.Term = 1
		}, ErrMigrationMismatch},
		{"missing-current-member", func(_ map[string]HashiCorpActivationReadbackMember, _ []HashiCorpMemberStatusReadback, c *HashiCorpTargetStateInventory) {
			c.Members = c.Members[:len(c.Members)-1]
		}, ErrMigrationMismatch},
		{"leader-role-not-shared", func(_ map[string]HashiCorpActivationReadbackMember, r []HashiCorpMemberStatusReadback, _ *HashiCorpTargetStateInventory) {
			r[0].Status.Role = Leader
			r[0].Status.LeaderID = r[0].Status.NodeID
		}, ErrMigrationMismatch},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			baseline, readbacks, current := activationContinuationFixture()
			test.mutate(baseline, readbacks, &current)
			err := validateHashiCorpActivationReadbackContinuationMembers(baseline, readbacks, current)
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("continuation accepted drift %s: %v", test.name, err)
			}
		})
	}
}
