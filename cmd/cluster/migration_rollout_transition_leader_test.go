package clusterruntime

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestValidateInitializationTransitionLeaderStatusRequiresHashiCorpConsensus(t *testing.T) {
	target := cm.HashiCorpTargetManifest{ClusterID: "cluster-a"}
	member := cm.HashiCorpTargetMember{NodeID: "node-a", PeerNodeID: "raft:node-a", Incarnation: "inc-a", Epoch: 7}
	base := cm.Status{
		ClusterID: target.ClusterID, NodeID: member.NodeID, PeerNodeID: member.PeerNodeID,
		Incarnation: member.Incarnation, Epoch: member.Epoch, Consensus: string(cm.EngineHashiCorpRaft),
		Role: cm.Leader, Term: 4,
	}
	if err := validateInitializationTransitionLeaderStatus(base, target, member); err != nil {
		t.Fatalf("valid HashiCorp leader rejected: %v", err)
	}
	for name, mutate := range map[string]func(*cm.Status){
		"weighted consensus":  func(status *cm.Status) { status.Consensus = string(cm.EngineWeightedRaft) },
		"missing consensus":   func(status *cm.Status) { status.Consensus = "" },
		"foreign incarnation": func(status *cm.Status) { status.Incarnation = "inc-foreign" },
	} {
		t.Run(name, func(t *testing.T) {
			status := base
			mutate(&status)
			if err := validateInitializationTransitionLeaderStatus(status, target, member); !errors.Is(err, ErrMigrationRolloutProof) {
				t.Fatalf("status was accepted with %s: %v", name, err)
			}
		})
	}
}

func TestSelectInitializationTransitionLeaderRequiresCoherentMemberSet(t *testing.T) {
	target := cm.HashiCorpTargetManifest{
		Format: "compactfs-hashicorp-target", FormatVersion: 1,
		MigrationID: strings.Repeat("a", 32), ClusterID: "cluster-a", GroupID: "group-a", Generation: 1, Epoch: 7,
		CreatedAt: time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC).Format(time.RFC3339),
		Members: []cm.HashiCorpTargetMember{
			{NodeID: "node-a", Address: "127.0.0.1:17001", PeerNodeID: "raft:node-a", Incarnation: "inc-a", Epoch: 7, CertificateFingerprint: strings.Repeat("a", 64)},
			{NodeID: "node-b", Address: "127.0.0.1:17002", PeerNodeID: "raft:node-b", Incarnation: "inc-b", Epoch: 7, CertificateFingerprint: strings.Repeat("b", 64)},
			{NodeID: "node-c", Address: "127.0.0.1:17003", PeerNodeID: "raft:node-c", Incarnation: "inc-c", Epoch: 7, CertificateFingerprint: strings.Repeat("c", 64)},
		},
	}
	digestInput, err := json.Marshal(struct {
		ClusterID  string                     `json:"cluster_id"`
		GroupID    string                     `json:"group_id"`
		Generation uint64                     `json:"generation"`
		Epoch      uint64                     `json:"epoch"`
		Members    []cm.HashiCorpTargetMember `json:"members"`
	}{target.ClusterID, target.GroupID, target.Generation, target.Epoch, target.Members})
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(digestInput)
	target.TargetDigest = hex.EncodeToString(digest[:])
	statuses := map[string]cm.Status{}
	for _, member := range target.Members {
		role := cm.Follower
		active := false
		if member.NodeID == "node-a" {
			role, active = cm.Leader, true
		}
		statuses[member.NodeID] = cm.Status{
			Version:   cm.Version,
			ClusterID: target.ClusterID, NodeID: member.NodeID, PeerNodeID: member.PeerNodeID,
			Incarnation: member.Incarnation, Epoch: member.Epoch, Role: role,
			Last: 9, Committed: 9, Applied: 9, Ready: true, Active: active, VotingReady: true,
			Consensus: string(cm.EngineHashiCorpRaft), Term: 3, LeaderID: "node-a",
		}
	}
	if got, err := selectInitializationTransitionLeader(target, statuses); err != nil || got != "node-a" {
		t.Fatalf("coherent target leader selection got %q, %v", got, err)
	}

	for name, mutate := range map[string]func(map[string]cm.Status){
		"missing member": func(got map[string]cm.Status) { delete(got, "node-c") },
		"split term":     func(got map[string]cm.Status) { status := got["node-b"]; status.Term++; got["node-b"] = status },
		"split leader": func(got map[string]cm.Status) {
			status := got["node-b"]
			status.Role, status.Active, status.LeaderID = cm.Leader, true, "node-b"
			got["node-b"] = status
		},
		"unstable frontier": func(got map[string]cm.Status) { status := got["node-c"]; status.Applied--; got["node-c"] = status },
	} {
		t.Run(name, func(t *testing.T) {
			candidate := make(map[string]cm.Status, len(statuses))
			for id, status := range statuses {
				candidate[id] = status
			}
			mutate(candidate)
			if _, err := selectInitializationTransitionLeader(target, candidate); !errors.Is(err, ErrMigrationRolloutProof) {
				t.Fatalf("invalid status set accepted: %v", err)
			}
		})
	}
}
