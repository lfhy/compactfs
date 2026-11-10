package server

import (
	"os"
	"path/filepath"
	"testing"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
)

// Paired-protocol regression fixtures are constructed explicitly: the public
// initializer now provisions weighted Raft, rather than a fixed standby.
func materializePairedTestConfigs(t *testing.T, directory, primary, standby string) {
	t.Helper()
	cfg, err := cluster.LoadConfig(filepath.Join(directory, "meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Consensus != nil {
		for _, m := range cfg.Consensus.Members {
			for ak, id := range cfg.Identities {
				if id.Principal == m.ID {
					delete(cfg.Identities, ak)
				}
			}
		}
	}
	cfg.Consensus = nil
	cfg.ReplicaID = ""
	cfg.ReplicaAccessKeyID = ""
	cfg.ReplicaSecretAccessKey = ""
	cfg.MetaServer = primary
	cfg.MetaServers = nil
	configs := map[string]cluster.Config{}
	if err := addMetadataReplicaIdentities(&cfg, configs, standby); err != nil {
		t.Fatal(err)
	}
	auth, err := cluster.LoadConfig(filepath.Join(directory, "auth.json"))
	if err != nil {
		t.Fatal(err)
	}
	auth.Consensus = nil
	auth.ReplicaID = ""
	auth.ReplicaAccessKeyID = ""
	auth.ReplicaSecretAccessKey = ""
	auth.Identities = cfg.Identities
	configs["auth.json"] = auth
	configs["meta.json"] = cfg
	for name, c := range configs {
		b, err := clusterruntime.MarshalConfig(c)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(directory, name), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
}
