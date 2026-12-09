package server

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

func TestMembershipPlanCommandPublishesRevisionChain(t *testing.T) {
	secret := strings.Repeat("s", 32)
	cfg := cluster.Config{
		Version: cluster.ProtocolVersion, Role: "meta", ClusterID: "membership-cli-cluster", Incarnation: "one",
		MetaNodeID: "meta-1", NodeID: "meta-1", MetaServer: "http://127.0.0.1:7410",
		ReplicaID: "meta-1", ReplicaAccessKeyID: "meta-1", ReplicaSecretAccessKey: secret,
		Identities: map[string]cluster.Identity{"meta-1": {Principal: "meta-1", SecretAccessKey: secret, Roles: []string{"meta"}}},
		NodeKeys:   map[string]cluster.NodeKeys{"meta-1": {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("k", 32), ReceiptKey: strings.Repeat("r", 32)}},
		Consensus: &cluster.ConsensusConfig{
			Version: 1, GroupID: "membership-cli-group", Generation: 1,
			Members: []cluster.ConsensusMember{{ID: "meta-1", Endpoint: "http://127.0.0.1:7410", Weight: 1, Priority: 1}},
		},
	}
	body, err := clusterruntime.MarshalConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	configPath := filepath.Join(directory, "meta-1.json")
	if err := os.WriteFile(configPath, body, 0o600); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(directory, "membership-plan.json")
	pin := strings.Repeat("a", 64)
	command := &membershipPlanCommand{config: configPath, revision: 1, bootstrap: "meta-1@127.0.0.1:17411", members: "meta-1@127.0.0.1:17411", pins: "meta-1=" + pin, out: out}
	if err := command.Run(); err != nil {
		t.Fatal(err)
	}
	plan, err := hashicorpraft.LoadMembershipPlanFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if plan == nil || plan.Revision != 1 || plan.ClusterID != cfg.ClusterID || plan.GroupID != "membership-cli-group" {
		t.Fatalf("unexpected revision 1 plan: %+v", plan)
	}
	command.revision = 2
	command.previous = out
	if err := command.Run(); err != nil {
		t.Fatal(err)
	}
	plan, err = hashicorpraft.LoadMembershipPlanFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if plan == nil || plan.Revision != 2 || plan.PreviousSHA256 == "" {
		t.Fatalf("unexpected revision 2 plan: %+v", plan)
	}
	identityPath := filepath.Join(directory, "identities.json")
	identityBody := `[{"id":"meta-1","address":"127.0.0.1:17411","peer_node_id":"raft:meta-1","incarnation":"one","epoch":1}]`
	if err := os.WriteFile(identityPath, []byte(identityBody), 0o600); err != nil {
		t.Fatal(err)
	}
	command.revision = 3
	command.previous = out
	command.identities = identityPath
	if err := command.Run(); err != nil {
		t.Fatal(err)
	}
	plan, err = hashicorpraft.LoadMembershipPlanFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if plan == nil || plan.Revision != 3 || len(plan.Members) != 1 || plan.Members[0].PeerNodeID != "raft:meta-1" || plan.Members[0].Epoch != 1 {
		t.Fatalf("identity-carrying revision 3 plan: %+v", plan)
	}
	newPin := strings.Repeat("b", 64)
	setsPath := filepath.Join(directory, "certificate-sets.json")
	if err := os.WriteFile(setsPath, []byte(`{"meta-1":["`+pin+`","`+newPin+`"]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	command.revision = 4
	command.previous = out
	command.pins = ""
	command.certificateSets = setsPath
	if err := command.Run(); err != nil {
		t.Fatal(err)
	}
	plan, err = hashicorpraft.LoadMembershipPlanFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if plan == nil || plan.Version != 2 || len(plan.PeerCertificateSets["meta-1"]) != 2 || len(plan.PeerCertificates) != 0 || plan.Members[0].PeerNodeID != "raft:meta-1" {
		t.Fatalf("certificate-set revision 4 plan: %+v", plan)
	}
	if err := os.WriteFile(setsPath, []byte(`{"meta-1":["`+newPin+`"]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	command.revision = 5
	if err := command.Run(); err != nil {
		t.Fatal(err)
	}
	plan, err = hashicorpraft.LoadMembershipPlanFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if plan == nil || plan.Version != 2 || len(plan.PeerCertificateSets["meta-1"]) != 1 || plan.PeerCertificateSets["meta-1"][0] != newPin {
		t.Fatalf("new-only revision 5 plan: %+v", plan)
	}
	command.revision = 6
	command.identities = ""
	if err := command.Run(); err == nil {
		t.Fatal("revision 6 unexpectedly dropped the identity binding")
	}
	command.revision = 6
	command.previous = ""
	if err := command.Run(); err == nil {
		t.Fatal("revision jump without the exact previous plan was accepted")
	}
}
