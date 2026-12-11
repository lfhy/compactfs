package server

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMetaConsensusEngineTOMLAndCLIOverride(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	config := filepath.Join(t.TempDir(), "meta.toml")
	body := "[meta]\ncredentials='/unused/meta.json'\n[meta.consensus]\nengine='hashicorp-raft'\nhashicorp_bind='127.0.0.1:17410'\nhashicorp_advertise='meta-a:17410'\nhashicorp_ca_file='ca.pem'\nhashicorp_certificate_file='meta-a.pem'\nhashicorp_private_key_file='meta-a.key'\nhashicorp_server_name='compactfs-raft'\nhashicorp_members='meta-a@meta-a:17410'\nhashicorp_peer_certificates='meta-a=" + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" + "'\nproduction_preflight=true\n"
	if err := os.WriteFile(config, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	command := &Command{}
	if err := command.Init("meta", "-c", config); err != nil {
		t.Fatal(err)
	}
	if command.consensusOverride.Engine != "hashicorp-raft" || command.consensusOverride.HashicorpBind != "127.0.0.1:17410" || !command.consensusOverride.ProductionPreflight {
		t.Fatalf("TOML consensus override lost: %+v", command.consensusOverride)
	}
	command = &Command{}
	if err := command.Init("meta", "-c", config, "--consensus-engine", "weighted-raft"); err != nil {
		t.Fatal(err)
	}
	if command.consensusOverride.Engine != "weighted-raft" {
		t.Fatalf("CLI did not override consensus engine: %+v", command.consensusOverride)
	}
}
