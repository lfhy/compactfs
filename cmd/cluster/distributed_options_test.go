package clustercli

import (
	"path/filepath"
	"testing"

	cmdconfig "github.com/lfhy/compactfs/cmd/config"
	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/fs/cluster"
)

func TestDistributedInitGatewayIsPersistedUnlessMetaServerIsExplicit(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	for _, tc := range []struct{ name, server, want string }{
		{name: "global gateway", want: "http://gateway:7420"},
		{name: "explicit meta server", server: "http://specific-meta:7410", want: "http://specific-meta:7410"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			directory := filepath.Join(t.TempDir(), "roles")
			args := []string{"-gw", "gateway:7420", "server", "init", "--directory", directory, "--compute-nodes", "0"}
			if tc.server != "" {
				args = append(args, "--meta-server", tc.server)
			}
			global, remaining, err := prepareGlobalGateway(args)
			if err != nil {
				t.Fatal(err)
			}
			command := &serverCommand{gatewayOptions: global}
			if err := command.Init(remaining[1:]...); err != nil {
				t.Fatal(err)
			}
			if err := command.Run(); err != nil {
				t.Fatal(err)
			}
			for _, role := range []string{"client", "auth", "meta-a", "data-1"} {
				cfg, err := cluster.LoadConfig(filepath.Join(directory, role+".json"))
				if err != nil {
					t.Fatal(err)
				}
				if cfg.MetaServer != tc.want {
					t.Fatalf("%s meta_server=%q want=%q", role, cfg.MetaServer, tc.want)
				}
			}
		})
	}
}

func TestDistributedBackupGatewayUnlessServerIsExplicit(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	for _, tc := range []struct{ name, server, want string }{
		{name: "global gateway", want: "http://gateway:7420"},
		{name: "explicit server", server: "http://specific-meta:7410", want: "http://specific-meta:7410"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{"server", "backup", "create", "-gw", "gateway:7420", "--cluster-config", filepath.Join(t.TempDir(), "admin.json"), "--backend", filepath.Join(t.TempDir(), "backups")}
			if tc.server != "" {
				args = append(args, "--server", tc.server)
			}
			global, remaining, err := prepareGlobalGateway(args)
			if err != nil {
				t.Fatal(err)
			}
			command := &serverCommand{gatewayOptions: global}
			if err := command.Init(remaining[1:]...); err != nil {
				t.Fatal(err)
			}
			if command.backup == nil || command.backup.server != tc.want {
				t.Fatalf("backup did not retain effective gateway/server: %+v", command.backup)
			}
		})
	}
}

func prepareGlobalGateway(args []string) (cmdconfig.GatewayOptions, []string, error) {
	_, schema, err := storage.Flags("compactfs global gateway", false)
	if err != nil {
		return cmdconfig.GatewayOptions{}, nil, err
	}
	return cmdconfig.PrepareGateway(args, schema)
}
