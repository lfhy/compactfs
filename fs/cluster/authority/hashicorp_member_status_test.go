package authority

import (
	"errors"
	"strings"
	"testing"
)

func hashicorpMemberStatusTarget(t *testing.T) HashiCorpTargetManifest {
	t.Helper()
	members := []HashiCorpTargetMember{
		{NodeID: "node-a", Address: "10.0.0.1:17410", PeerNodeID: "raft:a", Incarnation: "inc", Epoch: 7, CertificateFingerprint: strings.Repeat("a", 64)},
		{NodeID: "node-b", Address: "10.0.0.2:17410", PeerNodeID: "raft:b", Incarnation: "inc", Epoch: 7, CertificateFingerprint: strings.Repeat("b", 64)},
		{NodeID: "node-c", Address: "10.0.0.3:17410", PeerNodeID: "raft:c", Incarnation: "inc", Epoch: 7, CertificateFingerprint: strings.Repeat("c", 64)},
	}
	target := HashiCorpTargetManifest{Format: hashicorpTargetManifestFormat, FormatVersion: hashicorpTargetManifestVersion, MigrationID: strings.Repeat("a", 32), ClusterID: "cluster", GroupID: "group", Generation: 4, Epoch: 7, Members: members, CreatedAt: "2026-12-05T00:00:00Z"}
	var err error
	target.TargetDigest, err = hashicorpTargetDigest(target)
	if err != nil {
		t.Fatal(err)
	}
	return target
}

func hashicorpMemberStatusFor(target HashiCorpTargetManifest, member HashiCorpTargetMember) Status {
	role := Follower
	if member.NodeID == "node-a" {
		role = Leader
	}
	return Status{Version: Version, ClusterID: target.ClusterID, NodeID: member.NodeID, PeerNodeID: member.PeerNodeID, Incarnation: member.Incarnation, Epoch: member.Epoch, Role: role, Last: 9, Committed: 9, Applied: 9, Ready: true, VotingReady: true, Consensus: string(EngineHashiCorpRaft), Term: 3, LeaderID: "node-a", DomainApplied: map[string]uint64{"auth": 9}}
}

func TestValidateHashiCorpMemberStatusAllowsHeldOpenMembers(t *testing.T) {
	target := hashicorpMemberStatusTarget(t)
	for _, member := range target.Members {
		status := hashicorpMemberStatusFor(target, member)
		status.Active = false
		if err := ValidateHashiCorpMemberStatus(target, member, status, true); err != nil {
			t.Fatalf("member %s rejected while activation is held: %v", member.NodeID, err)
		}
	}
}

func TestValidateHashiCorpMemberStatusRejectsIdentityAndFrontierDrift(t *testing.T) {
	target := hashicorpMemberStatusTarget(t)
	member := target.Members[1]
	base := hashicorpMemberStatusFor(target, member)
	tests := []struct {
		name string
		edit func(*Status)
	}{
		{name: "node", edit: func(s *Status) { s.NodeID = "node-c" }},
		{name: "peer", edit: func(s *Status) { s.PeerNodeID = "raft:other" }},
		{name: "consensus", edit: func(s *Status) { s.Consensus = string(EngineWeightedRaft) }},
		{name: "unknown leader", edit: func(s *Status) { s.LeaderID = "node-x" }},
		{name: "frontier", edit: func(s *Status) { s.Applied = 8 }},
		{name: "pending", edit: func(s *Status) { s.Pending = true }},
		{name: "not ready", edit: func(s *Status) { s.Ready = false }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			candidate := base
			tc.edit(&candidate)
			if err := ValidateHashiCorpMemberStatus(target, member, candidate, true); err == nil {
				t.Fatal("invalid status accepted")
			} else if !errors.Is(err, ErrMigrationMismatch) && !errors.Is(err, ErrEngineIdentity) {
				t.Fatalf("invalid status returned unrelated error: %v", err)
			}
		})
	}
}

func TestValidateHashiCorpMemberStatusSetBindsExactMembers(t *testing.T) {
	target := hashicorpMemberStatusTarget(t)
	statuses := make(map[string]Status, len(target.Members))
	for _, member := range target.Members {
		statuses[member.NodeID] = hashicorpMemberStatusFor(target, member)
	}
	readbacks, err := ValidateHashiCorpMemberStatusSet(target, statuses, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(readbacks) != len(target.Members) || readbacks[0].Member.NodeID != "node-a" || readbacks[2].Member.NodeID != "node-c" {
		t.Fatalf("readbacks are not deterministic: %+v", readbacks)
	}
	delete(statuses, "node-b")
	if _, err := ValidateHashiCorpMemberStatusSet(target, statuses, true); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("missing member status accepted: %v", err)
	}
	statuses["node-b"] = hashicorpMemberStatusFor(target, target.Members[1])
	statuses["node-x"] = statuses["node-b"]
	if _, err := ValidateHashiCorpMemberStatusSet(target, statuses, true); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("unknown member status accepted: %v", err)
	}
}

func TestValidateHashiCorpMemberStatusSetRejectsSplitRaftWindow(t *testing.T) {
	target := hashicorpMemberStatusTarget(t)
	statuses := make(map[string]Status, len(target.Members))
	for _, member := range target.Members {
		statuses[member.NodeID] = hashicorpMemberStatusFor(target, member)
	}
	statuses["node-b"] = hashicorpMemberStatusFor(target, target.Members[1])
	split := statuses["node-b"]
	split.Term = 4
	statuses["node-b"] = split
	if _, err := ValidateHashiCorpMemberStatusSet(target, statuses, true); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("split leader term accepted: %v", err)
	}
	statuses["node-b"] = hashicorpMemberStatusFor(target, target.Members[1])
	multiple := statuses["node-b"]
	multiple.Role = Leader
	statuses["node-b"] = multiple
	if _, err := ValidateHashiCorpMemberStatusSet(target, statuses, true); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("multiple leaders accepted: %v", err)
	}
	for nodeID, status := range statuses {
		status.Role = Follower
		status.LeaderID = "node-b"
		if nodeID == "node-a" {
			status.Role = Leader
		}
		statuses[nodeID] = status
	}
	if _, err := ValidateHashiCorpMemberStatusSet(target, statuses, true); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("leader identity disagreement accepted: %v", err)
	}
}
