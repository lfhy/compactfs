package clusterruntime

import (
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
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

func TestApplyConsensusOverrideValidatesMembershipPlanBootstrap(t *testing.T) {
	bootstrap := []hashicorpraft.Member{
		{ID: "meta-a", Address: "meta-a:17410"},
		{ID: "meta-b", Address: "meta-b:17411"},
		{ID: "meta-c", Address: "meta-c:17412"},
	}
	planPath := publishConsensusOverridePlan(t, bootstrap, bootstrap)
	cfg := consensusOverrideConfig()
	options := completeConsensusOverride()
	options.HashicorpMembers = "meta-a@meta-a:17410,meta-b@meta-b:17411,meta-c@meta-c:17412"
	options.HashicorpMembershipPlan = planPath
	if err := ApplyConsensusOverride(&cfg, options); err != nil {
		t.Fatal(err)
	}
	h := cfg.Consensus.Hashicorp
	if h == nil || h.MembershipPlanFile != planPath || h.JoinExisting || len(h.Members) != 3 {
		t.Fatalf("membership plan override not applied: %+v", h)
	}
}

func TestApplyConsensusOverrideAcceptsJoinPlanWithBootstrapContext(t *testing.T) {
	bootstrap := []hashicorpraft.Member{
		{ID: "meta-a", Address: "meta-a:17410"},
		{ID: "meta-b", Address: "meta-b:17411"},
		{ID: "meta-c", Address: "meta-c:17412"},
	}
	planned := append(append([]hashicorpraft.Member(nil), bootstrap...),
		hashicorpraft.Member{ID: "meta-d", Address: "meta-d:17413"})
	planPath := publishConsensusOverridePlan(t, bootstrap, planned)
	cfg := consensusOverrideForLocal("meta-d")
	options := ConsensusOverrideOptions{
		Engine: "hashicorp-raft", HashicorpBind: "127.0.0.1:17413", HashicorpAdvertise: "meta-d:17413",
		HashicorpCAFile: "ca.pem", HashicorpCertificateFile: "meta-d.pem", HashicorpPrivateKeyFile: "meta-d.key",
		HashicorpServerName:     "compactfs-raft",
		HashicorpMembers:        "meta-a@meta-a:17410,meta-b@meta-b:17411,meta-c@meta-c:17412",
		HashicorpMembershipPlan: planPath, HashicorpJoinExisting: true,
	}
	if err := ApplyConsensusOverride(&cfg, options); err != nil {
		t.Fatal(err)
	}
	h := cfg.Consensus.Hashicorp
	if h == nil || h.MembershipPlanFile != planPath || !h.JoinExisting || len(h.Members) != 3 {
		t.Fatalf("membership plan join override not applied: %+v", h)
	}
}

func TestApplyConsensusOverrideRejectsUnverifiableMembershipBootstrap(t *testing.T) {
	bootstrap := []hashicorpraft.Member{
		{ID: "meta-a", Address: "meta-a:17410"},
		{ID: "meta-b", Address: "meta-b:17411"},
		{ID: "meta-c", Address: "meta-c:17412"},
	}
	planned := append(append([]hashicorpraft.Member(nil), bootstrap...),
		hashicorpraft.Member{ID: "meta-d", Address: "meta-d:17413"})
	planPath := publishConsensusOverridePlan(t, bootstrap, planned)

	tests := []struct {
		name   string
		cfg    cluster.Config
		change func(*ConsensusOverrideOptions)
		want   string
	}{
		{
			name: "join without static bootstrap context",
			cfg:  consensusOverrideForLocal("meta-d"),
			change: func(o *ConsensusOverrideOptions) {
				o.HashicorpMembers = ""
				o.HashicorpMembershipPlan = planPath
				o.HashicorpJoinExisting = true
			},
			want: "static bootstrap",
		},
		{
			name: "join without plan",
			cfg:  consensusOverrideConfig(),
			change: func(o *ConsensusOverrideOptions) {
				o.HashicorpJoinExisting = true
			},
			want: "join-existing requires a membership plan",
		},
		{
			name: "missing plan",
			cfg:  consensusOverrideConfig(),
			change: func(o *ConsensusOverrideOptions) {
				o.HashicorpMembershipPlan = planPath + ".missing"
			},
			want: "does not exist",
		},
		{
			name: "plan bound to another bootstrap",
			cfg:  consensusOverrideConfig(),
			change: func(o *ConsensusOverrideOptions) {
				o.HashicorpMembers = "meta-a@meta-a:27410,meta-b@meta-b:27411,meta-c@meta-c:27412"
				o.HashicorpMembershipPlan = planPath
			},
			want: "bootstrap digest",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			options := completeConsensusOverride()
			test.change(&options)
			cfg := test.cfg
			err := ApplyConsensusOverride(&cfg, options)
			if err == nil {
				t.Fatalf("unverifiable bootstrap accepted: %+v", cfg.Consensus.Hashicorp)
			}
			if !strings.Contains(err.Error(), test.want) {
				t.Fatalf("unexpected error %q, want substring %q", err, test.want)
			}
		})
	}
}

func publishConsensusOverridePlan(t *testing.T, bootstrap, planned []hashicorpraft.Member) string {
	t.Helper()
	plan, err := hashicorpraft.BuildMembershipPlan("cluster", "meta-group", 1, nil, bootstrap, planned, nil)
	if err != nil {
		t.Fatal(err)
	}
	path := t.TempDir() + "/membership-plan.json"
	if err := hashicorpraft.PublishMembershipPlanFile(path, plan); err != nil {
		t.Fatal(err)
	}
	return path
}

func consensusOverrideForLocal(id string) cluster.Config {
	cfg := consensusOverrideConfig()
	secret := strings.Repeat("s", 32)
	cfg.MetaNodeID, cfg.NodeID, cfg.MetaServer = id, id, "https://"+id+":7410"
	cfg.ReplicaID, cfg.ReplicaAccessKeyID, cfg.ReplicaSecretAccessKey = id, id, secret
	cfg.Identities = map[string]cluster.Identity{
		id: {Principal: id, SecretAccessKey: secret, Roles: []string{"meta"}},
	}
	cfg.NodeKeys = map[string]cluster.NodeKeys{
		id: {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("k", 32), ReceiptKey: strings.Repeat("r", 32)},
	}
	cfg.Consensus.Members = []cluster.ConsensusMember{{ID: id, Endpoint: "https://" + id + ":7410", Weight: 1, Priority: 1}}
	return cfg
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
