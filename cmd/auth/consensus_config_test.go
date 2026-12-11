package auth

import (
	"os"
	"path/filepath"
	"testing"
)

func TestAuthConsensusEngineTOMLAndCLIOverride(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	config := filepath.Join(t.TempDir(), "auth.toml")
	body := "[auth.consensus]\nengine='hashicorp-raft'\nhashicorp_bind='127.0.0.1:17410'\nhashicorp_advertise='auth:17410'\nhashicorp_ca_file='ca.pem'\nhashicorp_certificate_file='auth.pem'\nhashicorp_private_key_file='auth.key'\nhashicorp_server_name='compactfs-raft'\nhashicorp_members='auth@auth:17410'\nhashicorp_peer_certificates='auth=" + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" + "'\nproduction_preflight=true\n"
	if err := os.WriteFile(config, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	command := &Command{}
	if err := command.Init("-c", config); err != nil {
		t.Fatal(err)
	}
	if command.consensusOverride.Engine != "hashicorp-raft" || command.consensusOverride.HashicorpMembers != "auth@auth:17410" || !command.consensusOverride.ProductionPreflight {
		t.Fatalf("TOML consensus override lost: %+v", command.consensusOverride)
	}
	command = &Command{}
	if err := command.Init("-c", config, "--consensus-engine", "weighted-raft"); err != nil {
		t.Fatal(err)
	}
	if command.consensusOverride.Engine != "weighted-raft" {
		t.Fatalf("CLI did not override consensus engine: %+v", command.consensusOverride)
	}
}
