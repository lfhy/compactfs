package blk

import (
	"encoding/json"
	"fmt"
	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDistributedExportGatewayPrecedence(t *testing.T) {
	roles := clientRoleDirectory(t)
	for _, kind := range []string{"blk"} {
		for _, tc := range []struct {
			name, configuredServer, configuredGateway, commandGateway, commandServer, want string
		}{
			{name: "CLI gateway beats server config", configuredServer: "http://config-meta:7410", commandGateway: "cli-gateway:7420", want: "http://cli-gateway:7420"},
			{name: "specific CLI server beats CLI gateway", configuredServer: "http://config-meta:7410", commandGateway: "cli-gateway:7420", commandServer: "http://specific-meta:7410", want: "http://specific-meta:7410"},
			{name: "configured gateway", configuredGateway: "configured-gateway:7420", want: "http://configured-gateway:7420"},
			{name: "CLI gateway beats gateway config", configuredGateway: "http://configured-gateway:7420", commandGateway: "cli-gateway:7420", want: "http://cli-gateway:7420"},
			{name: "specific CLI server beats gateway config", configuredGateway: "http://configured-gateway:7420", commandServer: "http://specific-meta:7410", want: "http://specific-meta:7410"},
		} {
			t.Run(kind+"/"+tc.name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "config.toml")
				group := "storage.remote"
				if kind == "blk" {
					group = "block.storage.remote"
				}
				content := fmt.Sprintf("[%s]\ncredentials = %q\n", group, filepath.Join(roles, "client.json"))
				if tc.configuredServer != "" {
					content += fmt.Sprintf("server = %q\n", tc.configuredServer)
				}
				if tc.configuredGateway != "" {
					content += fmt.Sprintf("[cluster]\ngw = %q\n", tc.configuredGateway)
				}
				if err := os.WriteFile(path, []byte(content), 0600); err != nil {
					t.Fatal(err)
				}
				args := []string{kind}
				if kind == "blk" {
					args = append(args, "serve")
				}
				args = append(args, "-c", path)
				if tc.commandGateway != "" {
					args = append(args, "-gw", tc.commandGateway)
				}
				if tc.commandServer != "" {
					args = append(args, "--server", tc.commandServer)
				}
				if kind == "mount" {
					args = append(args, "/unused-test-mount")
				}
				global, remaining, err := prepareGlobalGatewayAt(args, filepath.Join(t.TempDir(), "missing.toml"))
				if err != nil {
					t.Fatal(err)
				}
				command := New(global)
				if err := command.Init(remaining[1:]...); err != nil {
					t.Fatal(err)
				}
				got := command.storage.Remote().Server
				if got != tc.want {
					t.Fatalf("remote server=%q want=%q", got, tc.want)
				}
			})
		}
	}
}

func clientRoleDirectory(t *testing.T) string {
	t.Helper()
	return clientRoleDirectoryAt(t, t.TempDir())
}
func clientRoleDirectoryAt(t *testing.T, directory string) string {
	t.Helper()
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	cfg := cluster.Config{Version: cluster.ProtocolVersion, Role: "client", ClusterID: "test-cluster", Incarnation: "test-generation", MetaNodeID: "meta", MetaServer: "http://127.0.0.1:7410", AccessKeyID: "client", SecretAccessKey: strings.Repeat("s", 32)}
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(directory, "client.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
	return directory
}
func prepareGlobalGatewayAt(args []string, path string) (conf.GatewayOptions, []string, error) {
	_, schema, err := storage.MountFlags("compactfs global gateway", args)
	if err != nil {
		return conf.GatewayOptions{}, nil, err
	}
	return conf.PrepareGatewayAt(args, path, schema)
}
