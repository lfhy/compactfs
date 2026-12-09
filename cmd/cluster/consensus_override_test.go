package clusterruntime

import (
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
)

func consensusOverrideConfig() cluster.Config {
	secret := strings.Repeat("s", 32)
	return cluster.Config{
		Version: cluster.ProtocolVersion, Role: "meta", ClusterID: "cluster", Incarnation: "one",
		MetaNodeID: "meta-a", NodeID: "meta-a", MetaServer: "https://meta-a:7410",
		ReplicaID: "meta-a", ReplicaAccessKeyID: "meta-a", ReplicaSecretAccessKey: secret,
		Identities: map[string]cluster.Identity{
			"meta-a": {Principal: "meta-a", SecretAccessKey: secret, Roles: []string{"meta"}},
		},
		NodeKeys: map[string]cluster.NodeKeys{
			"meta-a": {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("k", 32), ReceiptKey: strings.Repeat("r", 32)},
		},
		Consensus: &cluster.ConsensusConfig{
			Version: 1, GroupID: "meta-group", Generation: 1,
			Members: []cluster.ConsensusMember{{ID: "meta-a", Endpoint: "https://meta-a:7410", Weight: 1, Priority: 1}},
		},
	}
}

func completeConsensusOverride() ConsensusOverrideOptions {
	return ConsensusOverrideOptions{
		Engine: "hashicorp-raft", HashicorpBind: "127.0.0.1:17410", HashicorpAdvertise: "meta-a:17410",
		HashicorpCAFile: "ca.pem", HashicorpCertificateFile: "meta-a.pem", HashicorpPrivateKeyFile: "meta-a.key",
		HashicorpServerName: "compactfs-raft", HashicorpMembers: "meta-a@meta-a:17410",
		HashicorpPeerCertificates: "meta-a=" + strings.Repeat("a", 64),
	}
}

func TestApplyConsensusOverrideBuildsHashicorpIdentity(t *testing.T) {
	cfg := consensusOverrideConfig()
	if err := ApplyConsensusOverride(&cfg, completeConsensusOverride()); err != nil {
		t.Fatal(err)
	}
	if cfg.Consensus.Engine != "hashicorp-raft" || cfg.Consensus.Hashicorp == nil || cfg.Consensus.Hashicorp.Members[0].Address != "meta-a:17410" {
		t.Fatalf("override not applied: %+v", cfg.Consensus)
	}
}

func TestApplyConsensusOverrideDefaultKeepsWeighted(t *testing.T) {
	cfg := consensusOverrideConfig()
	if err := ApplyConsensusOverride(&cfg, ConsensusOverrideOptions{}); err != nil {
		t.Fatal(err)
	}
	if cfg.Consensus.Engine != "" || cfg.Consensus.Hashicorp != nil {
		t.Fatalf("default changed identity: %+v", cfg.Consensus)
	}
}

func TestApplyConsensusOverrideRejectsIncompleteAndDowngrade(t *testing.T) {
	cfg := consensusOverrideConfig()
	incomplete := completeConsensusOverride()
	incomplete.HashicorpPeerCertificates = ""
	if err := ApplyConsensusOverride(&cfg, incomplete); err == nil {
		t.Fatal("incomplete HashiCorp configuration accepted")
	}
	cfg = consensusOverrideConfig()
	cfg.Consensus.Engine = "hashicorp-raft"
	cfg.Consensus.Hashicorp = &cluster.HashicorpConsensusConfig{GroupID: "meta-group", Generation: 1}
	if err := ApplyConsensusOverride(&cfg, ConsensusOverrideOptions{Engine: "weighted-raft"}); err == nil {
		t.Fatal("HashiCorp downgrade accepted")
	} else if !strings.Contains(err.Error(), "downgrade") {
		t.Fatalf("unexpected downgrade error: %v", err)
	}
}

func TestApplyConsensusOverrideAcceptsMembershipPlanWithoutStaticMembers(t *testing.T) {
	cfg := consensusOverrideConfig()
	options := ConsensusOverrideOptions{
		Engine: "hashicorp-raft", HashicorpBind: "127.0.0.1:17410", HashicorpAdvertise: "meta-a:17410",
		HashicorpCAFile: "ca.pem", HashicorpCertificateFile: "meta-a.pem", HashicorpPrivateKeyFile: "meta-a.key",
		HashicorpServerName: "compactfs-raft", HashicorpMembershipPlan: "/tmp/plan.json", HashicorpJoinExisting: true,
	}
	if err := ApplyConsensusOverride(&cfg, options); err != nil {
		t.Fatal(err)
	}
	h := cfg.Consensus.Hashicorp
	if h == nil || h.MembershipPlanFile != "/tmp/plan.json" || !h.JoinExisting || len(h.Members) != 0 {
		t.Fatalf("membership plan override not applied: %+v", h)
	}
}

func TestParseHashicorpOverrideMaterial(t *testing.T) {
	members, err := parseHashicorpMembers("a@[::1]:17410,b@127.0.0.1:17411")
	if err != nil || len(members) != 2 {
		t.Fatalf("members=%+v err=%v", members, err)
	}
	if _, err := parseHashicorpMembers("a@127.0.0.1:1,a@127.0.0.1:2"); err == nil {
		t.Fatal("duplicate member ID accepted")
	}
	pins, err := parseHashicorpPins("a=" + strings.Repeat("a", 64))
	if err != nil || len(pins) != 1 {
		t.Fatalf("pins=%v err=%v", pins, err)
	}
}
