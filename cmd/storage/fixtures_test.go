package storage

import (
	"encoding/json"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// These fixtures exercise the actual shared parsers while keeping Profile
// assertions inside its owning package. Command lifecycle tests live with each command.
type mountCommand struct{ opts *Profile }

func (c *mountCommand) Init(args ...string) error {
	config, _, err := ParseMount("compactfs mount", args, conf.GatewayOptions{})
	if err == nil {
		c.opts = config.Profile
	}
	return err
}

type blkCommand struct{ storage *Profile }

func (c *blkCommand) Init(args ...string) error {
	profile, flags, err := Flags("compactfs blk", true)
	if err != nil {
		return err
	}
	if err = flags.Parse(args); err != nil {
		return err
	}
	if err = profile.Validate(); err == nil {
		c.storage = profile
	}
	return err
}
func emptyConfig(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "empty.toml")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func clientRoleDirectory(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	cfg := cluster.Config{Version: cluster.ProtocolVersion, Role: "client", ClusterID: "test-cluster", Incarnation: "test-generation", MetaNodeID: "meta", MetaServer: "http://127.0.0.1:7410", AccessKeyID: "client", SecretAccessKey: strings.Repeat("s", 32)}
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "client.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
	return root
}
