package clustercli

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/clusterauth"
)

func TestInitDefaultsToIndependentSingleNodeRaftGroups(t *testing.T) {
	directory := initializedCluster(t)
	var groups []string
	for _, role := range []string{"meta", "auth"} {
		cfg, err := cluster.LoadConfig(filepath.Join(directory, role+".json"))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Consensus == nil || len(cfg.Consensus.Members) != 1 || cfg.ReplicaID != role+"-a" || cfg.Consensus.Members[0].ID != cfg.ReplicaID || cfg.Consensus.Members[0].Weight != 1 || cfg.Consensus.Members[0].Priority != 100 || cfg.AuthorityRole != "" {
			t.Fatalf("%s did not initialize its own voter: %+v", role, cfg.Consensus)
		}
		groups = append(groups, cfg.Consensus.GroupID)
		image := filepath.Join(directory, cfg.Consensus.BootstrapFile)
		info, err := os.Stat(image)
		if err != nil || info.Mode().Perm() != 0600 || info.Size() == 0 {
			t.Fatalf("%s initial hard state not published privately: %v", role, err)
		}
		alias, err := cluster.LoadConfig(filepath.Join(directory, cfg.ReplicaID+".json"))
		if err != nil || alias.ReplicaAccessKeyID != cfg.ReplicaAccessKeyID || alias.Consensus.BootstrapFile != cfg.Consensus.BootstrapFile {
			t.Fatal("default alias did not retain its physical replica identity", err)
		}
	}
	if groups[0] == groups[1] {
		t.Fatal("Meta/Auth elections share a group")
	}
}

func TestInitExplicitWeightedMembersAndCanonicalAuthSeed(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "roles")
	metaMembers := "m1@http://127.0.0.1:17410@1@100,m2@http://127.0.0.1:17411@2@50,m3@http://127.0.0.1:17412@0@0"
	authMembers := "a1@http://127.0.0.1:17430@1@100,a2@http://127.0.0.1:17431@1@80,a3@http://127.0.0.1:17432@1@60"
	command := &serverCommand{}
	if err := command.Init("init", "--directory", directory, "--meta-raft-members", metaMembers, "--auth-raft-members", authMembers); err != nil {
		t.Fatal(err)
	}
	if err := command.Run(); err != nil {
		t.Fatal(err)
	}
	var seed []byte
	for _, name := range []string{"m1", "m2", "m3", "a1", "a2", "a3"} {
		cfg, err := cluster.LoadConfig(filepath.Join(directory, name+".json"))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.ReplicaID != name || len(cfg.Consensus.Members) != 3 || len(cfg.MetaServers) != 3 || cfg.Identities[cfg.ReplicaAccessKeyID].Principal != name {
			t.Fatal("member config lacks independent identity/catalog")
		}
		if strings.HasPrefix(name, "a") {
			server, err := clusterauth.NewServer(clusterauth.Config{Identity: cfg, StatePath: filepath.Join(t.TempDir(), "state.db")})
			if err != nil {
				t.Fatal(err)
			}
			actual, err := server.ReplicationSeed(context.Background())
			_ = server.Close(context.Background())
			if err != nil || seed != nil && !bytes.Equal(seed, actual) {
				t.Fatal("physical Auth config changed logical bootstrap seed", err)
			}
			seed = actual
		}
	}
	for _, name := range []string{"client", "reader", "data-1", "compute-1"} {
		cfg, err := cluster.LoadConfig(filepath.Join(directory, name+".json"))
		if err != nil || len(cfg.MetaServers) != 3 || cfg.Consensus != nil || len(cfg.Identities) != 0 {
			t.Fatalf("service discovery seeds/secret scope %s: %v", name, err)
		}
	}
}

func TestInitRaftMembersRejectInvalidOrExistingBootstrap(t *testing.T) {
	for _, members := range []string{
		"a@http://127.0.0.1:1@0@100", "a@http://127.0.0.1:1@1@0",
		"../a@http://127.0.0.1:1@1@100", "a@http://127.0.0.1:1@x@100",
		"a@http://127.0.0.1:1@1@100,a@http://127.0.0.1:2@1@100",
		"a@http://127.0.0.1:1@1@100,b@http://127.0.0.1:1@1@100",
	} {
		directory := filepath.Join(t.TempDir(), "roles")
		command := &serverCommand{}
		if err := command.Init("init", "--directory", directory, "--auth-raft-members", members); err != nil {
			t.Fatal(err)
		}
		if err := command.Run(); err == nil {
			t.Fatalf("invalid member configuration accepted: %s", members)
		}
		if _, err := os.Stat(directory); !os.IsNotExist(err) {
			t.Fatal("invalid initialization published role material")
		}
	}
	directory := t.TempDir()
	path := filepath.Join(directory, "auth-a.raft-bootstrap.db")
	if err := os.WriteFile(path, []byte("owned"), 0600); err != nil {
		t.Fatal(err)
	}
	command := &serverCommand{}
	if err := command.Init("init", "--directory", directory); err != nil {
		t.Fatal(err)
	}
	if err := command.Run(); err == nil {
		t.Fatal("existing bootstrap overwritten")
	}
	entries, _ := os.ReadDir(directory)
	body, _ := os.ReadFile(path)
	if len(entries) != 1 || string(body) != "owned" {
		t.Fatal("failed initialization changed pre-existing material")
	}
}
