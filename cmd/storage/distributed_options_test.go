package storage

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	cmdconfig "github.com/lfhy/compactfs/cmd/config"
	"github.com/lfhy/compactfs/fs/cluster"
)

func TestDistributedExportGatewayPrecedence(t *testing.T) {
	roles := clientRoleDirectory(t)
	for _, kind := range []string{"mount", "blk"} {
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
				var got string
				if kind == "mount" {
					command := &mountCommand{gatewayOptions: global}
					if err := command.Init(remaining[1:]...); err != nil {
						t.Fatal(err)
					}
					got = command.opts.remoteServer
				} else {
					command := &blkCommand{gatewayOptions: global}
					if err := command.Init(remaining[1:]...); err != nil {
						t.Fatal(err)
					}
					got = command.storage.remoteServer
				}
				if got != tc.want {
					t.Fatalf("remote server=%q want=%q", got, tc.want)
				}
			})
		}
	}
}

func TestDistributedGatewayConfigBootstrapsCredentialsButAbsentConfigStaysLocal(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	defaultConfig, err := cmdconfig.DefaultPath()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(defaultConfig), 0700); err != nil {
		t.Fatal(err)
	}
	clientRoleDirectoryAt(t, filepath.Join(filepath.Dir(defaultConfig), "cluster"))
	global, remaining, err := prepareGlobalGateway([]string{"mount", "/unused-test-mount"})
	if err != nil {
		t.Fatal(err)
	}
	local := &mountCommand{gatewayOptions: global}
	if err := local.Init(remaining[1:]...); err != nil {
		t.Fatal(err)
	}
	if local.opts.remoteServer != "" || local.opts.remoteCredentials != "" {
		t.Fatal("built-in local gateway default converted a local volume to remote")
	}
	if err := os.WriteFile(defaultConfig, []byte("[cluster]\ngw='configured-gateway:7420'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	global, remaining, err = prepareGlobalGateway([]string{"mount", "/unused-test-mount"})
	if err != nil {
		t.Fatal(err)
	}
	remote := &mountCommand{gatewayOptions: global}
	if err := remote.Init(remaining[1:]...); err != nil {
		t.Fatal(err)
	}
	wantCredentials := filepath.Join(filepath.Dir(defaultConfig), "cluster", "client.json")
	if remote.opts.remoteServer != "http://configured-gateway:7420" || remote.opts.remoteCredentials != wantCredentials {
		t.Fatalf("configured gateway did not bootstrap remote identity: server=%q credentials=%q", remote.opts.remoteServer, remote.opts.remoteCredentials)
	}
}

func TestDistributedMountReexecPreservesGatewayBeforeLiteralTail(t *testing.T) {
	roles := clientRoleDirectory(t)
	config := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(config, nil, 0600); err != nil {
		t.Fatal(err)
	}
	global, remaining, err := prepareGlobalGatewayAt([]string{"-gw", "http://gateway:7420", "mount", "-c", config, "--cluster-credentials", filepath.Join(roles, "client.json"), "--", "-gw"}, config)
	if err != nil {
		t.Fatal(err)
	}
	command := &mountCommand{gatewayOptions: global}
	if err := command.Init(remaining[1:]...); err != nil {
		t.Fatal(err)
	}
	foundSeparator, foundGateway := false, false
	for _, arg := range command.args {
		if arg == "--" {
			foundSeparator = true
		}
		if strings.HasPrefix(arg, "--gw=") {
			if foundSeparator {
				t.Fatal("gateway override appended after literal separator")
			}
			foundGateway = true
		}
	}
	if !foundGateway {
		t.Fatal("daemon arguments lost global gateway override")
	}
	childGlobal, childArgs, err := prepareGlobalGatewayAt(append([]string{"mount"}, command.args...), config)
	if err != nil {
		t.Fatal(err)
	}
	child := &mountCommand{gatewayOptions: childGlobal}
	if err := child.Init(childArgs[1:]...); err != nil {
		t.Fatal(err)
	}
	if child.opts.remoteServer != command.opts.remoteServer || child.opts.mountpoint != command.opts.mountpoint || filepath.Base(child.opts.mountpoint) != "-gw" {
		t.Fatalf("reexec changed route/literal path: parent=%s/%s child=%s/%s", command.opts.remoteServer, command.opts.mountpoint, child.opts.remoteServer, child.opts.mountpoint)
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
func prepareGlobalGateway(args []string) (cmdconfig.GatewayOptions, []string, error) {
	_, schema, err := Flags("compactfs global gateway", false)
	if err != nil {
		return cmdconfig.GatewayOptions{}, nil, err
	}
	return cmdconfig.PrepareGateway(args, schema)
}
func prepareGlobalGatewayAt(args []string, path string) (cmdconfig.GatewayOptions, []string, error) {
	_, schema, err := Flags("compactfs global gateway", false)
	if err != nil {
		return cmdconfig.GatewayOptions{}, nil, err
	}
	return cmdconfig.PrepareGatewayAt(args, path, schema)
}
