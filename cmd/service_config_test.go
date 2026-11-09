package cmd

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	lfhflag "github.com/lfhy/flag"
)

func serviceConfigHome(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	directory := filepath.Join(home, ".compactfs")
	if err := os.Mkdir(directory, 0700); err != nil {
		t.Fatal(err)
	}
	return directory
}

func serviceConfigWrite(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
}

type serviceConfigValues struct {
	port                 int
	host, gw, key, value string
	peers                []string
}

func parseServiceConfigValues(t *testing.T, kind string, port int, args []string, compatible bool) (serviceConfigValues, *serviceConfigInfo, *lfhflag.FlagSet, error) {
	t.Helper()
	flags, info, err := serviceFlagSet(kind, port, args)
	if err != nil {
		return serviceConfigValues{}, nil, nil, err
	}
	flags.SetOutput(&strings.Builder{})
	var values serviceConfigValues
	flags.IntConfigVar(&values.port, "port", kind, "port", port, "port")
	flags.StringConfigVar(&values.host, "host", kind, "host", "default-host", "host")
	flags.StringConfigVar(&values.gw, "gw", "cluster", "gw", DefaultGatewayURL, "gw")
	flags.StringConfigVar(&values.key, "mesh-key", "cluster", "mesh_key", "default-key", "key")
	flags.StringConfigVar(&values.value, "value", kind, "value", "default-value", "value")
	flags.StringsConfigVar(&values.peers, "peers", kind, "peers", "default-peer", "peers")
	if compatible {
		err = info.parseCompatible(flags, args, []string{info.globalPath, info.PublicPath, info.InstancePath})
	} else {
		err = info.Parse(flags, args)
	}
	return values, info, flags, err
}

func TestServiceConfigLayersSelectInstanceAndPreserveMergedSettings(t *testing.T) {
	directory := serviceConfigHome(t)
	serviceConfigWrite(t, filepath.Join(directory, "config.toml"), "[cluster]\ngw='global:7420'\nmesh_key='global-key'\n[gateway]\nport=7540\nhost='global-host'\npeers=['global-peer']\n[extra]\nkeep='global'\n[extra.nested]\nfirst='global'\n")
	serviceConfigWrite(t, filepath.Join(directory, "gateway.toml"), "[cluster]\ngw='public:7420'\n[gateway]\nport=7541\nhost='public-host'\npeers=['public-peer']\n[extra.nested]\nsecond='public'\n")
	serviceConfigWrite(t, filepath.Join(directory, "gateway-7542.toml"), "[gateway]\nport=7542\nhost='instance-host'\npeers=['instance-peer']\nvalue='instance-value'\n[extra.nested]\nthird='instance'\n")
	explicit := filepath.Join(directory, "explicit.toml")
	serviceConfigWrite(t, explicit, "[gateway]\nport=7542\nhost='explicit-host'\npeers=['https://peer.example/a,b','http://second:7420']\n[extra.nested]\nfourth='explicit'\n")
	args := []string{"-c", explicit, "-host", "cli-host"}
	for _, compatible := range []bool{false, true} {
		values, info, flags, err := parseServiceConfigValues(t, "gateway", 7420, args, compatible)
		if err != nil {
			t.Fatal(err)
		}
		want := serviceConfigValues{port: 7542, host: "cli-host", gw: "public:7420", key: "global-key", value: "instance-value", peers: []string{"https://peer.example/a,b", "http://second:7420"}}
		if !reflect.DeepEqual(values, want) || info.Port != 7542 || info.InstancePath != filepath.Join(directory, "gateway-7542.toml") || info.PublicPath != filepath.Join(directory, "gateway.toml") {
			t.Fatalf("layered values compatible=%t: %+v info=%+v", compatible, values, info)
		}
		for _, key := range []string{"extra.keep", "extra.nested.first", "extra.nested.second", "extra.nested.third", "extra.nested.fourth"} {
			if !flags.GetConfig().IsSet(key) {
				t.Fatalf("merged config lost %s compatible=%t", key, compatible)
			}
		}
	}
}

func TestServiceConfigDefaultsCLISelectionAndDisabledFiles(t *testing.T) {
	directory := serviceConfigHome(t)
	serviceConfigWrite(t, filepath.Join(directory, "config.toml"), "[auth]\nport=7431\nhost='global'\n")
	serviceConfigWrite(t, filepath.Join(directory, "auth.toml"), "[auth]\nport=7432\nhost='public'\n")
	serviceConfigWrite(t, filepath.Join(directory, "auth-7432.toml"), "[auth]\nport=7432\nhost='instance'\n")
	serviceConfigWrite(t, filepath.Join(directory, "auth-7433.toml"), "[auth]\nport=7433\nhost='cli-instance'\n")
	for _, compatible := range []bool{false, true} {
		values, info, _, err := parseServiceConfigValues(t, "auth", 7430, nil, compatible)
		if err != nil || values.port != 7432 || values.host != "instance" || info.Port != 7432 {
			t.Fatalf("public port selection compatible=%t: %+v info=%+v err=%v", compatible, values, info, err)
		}
		values, info, _, err = parseServiceConfigValues(t, "auth", 7430, []string{"-port", "7433"}, compatible)
		if err != nil || values.port != 7433 || values.host != "cli-instance" || info.Port != 7433 {
			t.Fatalf("CLI port selection compatible=%t: %+v info=%+v err=%v", compatible, values, info, err)
		}
		values, info, _, err = parseServiceConfigValues(t, "auth", 7430, []string{"-c="}, compatible)
		if err != nil || values.port != 7430 || values.host != "default-host" || info.Port != 7430 {
			t.Fatalf("disabled file layers compatible=%t: %+v info=%+v err=%v", compatible, values, info, err)
		}
	}
}

func TestServiceConfigRejectsWrongInstanceAndExplicitMissingFile(t *testing.T) {
	directory := serviceConfigHome(t)
	serviceConfigWrite(t, filepath.Join(directory, "gateway-7420.toml"), "[gateway]\nport=7421\n")
	if _, _, err := serviceFlagSet("gateway", 7420, nil); err == nil || !strings.Contains(err.Error(), "selected for port 7420") {
		t.Fatalf("instance redirected itself: %v", err)
	}
	if _, _, err := serviceFlagSet("gateway", 7420, []string{"-c", filepath.Join(directory, "missing.toml")}); err == nil {
		t.Fatal("explicit missing config fell back silently")
	}
	serviceConfigWrite(t, filepath.Join(directory, "gateway-7420.toml"), "[gateway]\nport=7420\n")
	serviceConfigWrite(t, filepath.Join(directory, "gateway.toml"), "not valid TOML {{{")
	if _, _, err := serviceFlagSet("gateway", 7420, nil); err == nil {
		t.Fatal("malformed optional service config was ignored")
	}
}

func TestServiceConfigMapScalarOverridesMatchNativeAndCompatibility(t *testing.T) {
	directory := serviceConfigHome(t)
	serviceConfigWrite(t, filepath.Join(directory, "config.toml"), "[extra]\nvalue='table-before'\n[gateway]\npeers=['global']\n[cluster]\ngw='lower-host:7420'\n")
	serviceConfigWrite(t, filepath.Join(directory, "gateway.toml"), "extra='replaced-by-scalar'\ncluster='also-replaced'\n[gateway]\npeers=[]\n")
	for _, compatible := range []bool{false, true} {
		values, _, flags, err := parseServiceConfigValues(t, "gateway", 7420, nil, compatible)
		if err != nil {
			t.Fatal(err)
		}
		if got := flags.GetConfig().Get("extra"); got != "replaced-by-scalar" {
			t.Fatalf("table was not replaced compatible=%t: %#v", compatible, got)
		}
		if len(values.peers) != 0 {
			t.Fatalf("empty array did not replace defaults compatible=%t: %#v", compatible, values.peers)
		}
		if values.gw != DefaultGatewayURL {
			t.Fatalf("lower child key survived parent table replacement compatible=%t: %q", compatible, values.gw)
		}
	}
}

func TestServiceConfigHelpDoesNotReadBrokenFiles(t *testing.T) {
	directory := serviceConfigHome(t)
	for _, name := range []string{"config.toml", "auth.toml", "auth-7430.toml"} {
		serviceConfigWrite(t, filepath.Join(directory, name), "broken TOML {{")
	}
	for _, compatible := range []bool{false, true} {
		for _, args := range [][]string{{"--help"}, {"-h"}, {"--host", "-h", "--help"}, {"-c", filepath.Join(directory, "missing.toml"), "--help"}} {
			_, _, _, err := parseServiceConfigValues(t, "auth", 7430, args, compatible)
			if !errors.Is(err, lfhflag.ErrHelp) {
				t.Fatalf("help read broken config compatible=%t args=%v err=%v", compatible, args, err)
			}
		}
	}
	for _, args := range [][]string{{"--host", "-h"}, {"--", "--help"}, {"--value=--help"}} {
		if _, _, err := serviceFlagSet("auth", 7430, args); err == nil {
			t.Fatalf("literal help text bypassed broken config: %v", args)
		}
	}
}

func TestSaveGatewayPeersPreservesSettingsAndUsesPrivateAtomicFile(t *testing.T) {
	directory := serviceConfigHome(t)
	path := filepath.Join(directory, "gateway-7420.toml")
	serviceConfigWrite(t, path, "[gateway]\nport=7420\nhost='10.0.0.2'\npeers=['http://old:7420']\n[cluster]\nmesh_key='keep-this-key'\n[other]\nvalue=37\n")
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if err := saveGatewayPeers(path, []string{"http://b:7420", "a:7420", "http://b:7420"}); err != nil {
		t.Fatal(err)
	}
	flags := lfhflag.NewFlagSet("inspect gateway saved config", lfhflag.ContinueOnError)
	flags.ConfigFile(path)
	if err := flags.Parse(nil); err != nil {
		t.Fatal(err)
	}
	config := flags.GetConfig()
	if config.GetInt("gateway.port") != 7420 || config.GetString("gateway.host") != "10.0.0.2" || config.GetString("cluster.mesh_key") != "keep-this-key" || config.GetInt("other.value") != 37 || !reflect.DeepEqual(config.GetStringSlice("gateway.peers"), []string{"http://a:7420", "http://b:7420"}) {
		t.Fatalf("gateway save lost settings: %#v", config.AllSettings())
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("gateway config permissions: %v %v", info, err)
	}
	if matches, _ := filepath.Glob(filepath.Join(directory, ".gateway-config-*")); len(matches) != 0 {
		t.Fatalf("temporary config files leaked: %v", matches)
	}
}

func TestSaveGatewayPeersRejectsConfigAndLockSymlinks(t *testing.T) {
	directory := serviceConfigHome(t)
	for _, suffix := range []string{"", ".lock"} {
		path := filepath.Join(directory, fmt.Sprintf("gateway-%d.toml", len(suffix)))
		target := filepath.Join(directory, fmt.Sprintf("target-%d.toml", len(suffix)))
		serviceConfigWrite(t, target, "[other]\nkeep='unchanged'\n")
		before, _ := os.ReadFile(target)
		if err := os.Symlink(target, path+suffix); err != nil {
			t.Fatal(err)
		}
		if err := saveGatewayPeers(path, []string{"http://peer:7420"}); err == nil {
			t.Fatalf("followed symlink %s", suffix)
		}
		after, _ := os.ReadFile(target)
		if string(after) != string(before) {
			t.Fatal("symlink target changed")
		}
	}
}

func TestSaveGatewayPeersCrossProcessSerializesWithoutLosingOtherSettings(t *testing.T) {
	if path := os.Getenv("CPFS_TEST_GATEWAY_SAVE_PATH"); path != "" {
		if err := saveGatewayPeers(path, []string{os.Getenv("CPFS_TEST_GATEWAY_SAVE_PEER")}); err != nil {
			t.Fatal(err)
		}
		return
	}
	directory := serviceConfigHome(t)
	path := filepath.Join(directory, "gateway-7420.toml")
	serviceConfigWrite(t, path, "[gateway]\nport=7420\n[other]\nkeep='stable'\n")
	var processes []*exec.Cmd
	for i := range 4 {
		process := exec.Command(os.Args[0], "-test.run=^TestSaveGatewayPeersCrossProcessSerializesWithoutLosingOtherSettings$")
		process.Env = append(os.Environ(), "CPFS_TEST_GATEWAY_SAVE_PATH="+path, fmt.Sprintf("CPFS_TEST_GATEWAY_SAVE_PEER=http://peer-%d:7420", i))
		if err := process.Start(); err != nil {
			t.Fatal(err)
		}
		processes = append(processes, process)
	}
	for _, process := range processes {
		if err := process.Wait(); err != nil {
			t.Fatal("concurrent save process failed", err)
		}
	}
	flags := lfhflag.NewFlagSet("inspect concurrent save", lfhflag.ContinueOnError)
	flags.ConfigFile(path)
	if err := flags.Parse(nil); err != nil {
		t.Fatal(err)
	}
	if flags.GetConfig().GetString("other.keep") != "stable" || len(flags.GetConfig().GetStringSlice("gateway.peers")) != 1 {
		t.Fatalf("concurrent writers lost settings: %#v", flags.GetConfig().AllSettings())
	}
}
