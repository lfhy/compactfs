package clusterruntime

import (
	"errors"
	"testing"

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
