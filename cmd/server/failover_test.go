package server

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"

	lfhflag "github.com/lfhy/flag"
)

func TestMetaSupervisorServiceLayersAndChildArguments(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	directory := filepath.Join(home, ".compactfs")
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	common := "[meta]\nport=7444\n[meta.supervisor]\nfence_command='[\"/external/fence\"]'\nprovision_command='[\"/external/provision\"]'\nreplacement_config='old-meta.json'\nreplacement_directory='fresh-standby'\npeer='http://127.0.0.1:7443'\npromoted_server='http://127.0.0.1:7444'\nfailure_timeout='5s'\n"
	if err := os.WriteFile(filepath.Join(directory, "meta.toml"), []byte(common), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "meta-7444.toml"), []byte("[meta.supervisor]\nfailure_timeout='9s'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	command := &metaSupervisorCommand{}
	if err := command.Init("--", "--cluster-config", "meta-b.json", "--metadata", "-gw", "--cache", "", "--writeback=false"); err != nil {
		t.Fatal(err)
	}
	if command.failureTimeout != 9*time.Second || command.meta.storage.MetadataPath() != "-gw" || command.meta.listen != "127.0.0.1:7444" {
		t.Fatalf("layering/literal child args: %+v", command)
	}
	command = &metaSupervisorCommand{}
	if err := command.Init("--failure-timeout", "2s", "--", "--cluster-config", "meta-b.json", "--metadata", "meta.db", "--cache", "", "--writeback=false"); err != nil {
		t.Fatal(err)
	}
	if command.failureTimeout != 2*time.Second {
		t.Fatal("CLI did not override port instance")
	}
	// Explicit config before the separator reaches the supervised child too.
	explicit := filepath.Join(home, "chosen.toml")
	if err := os.WriteFile(explicit, []byte("[storage]\nmetadata='selected.db'\n[meta.supervisor]\nfailure_timeout='3s'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	command = &metaSupervisorCommand{}
	if err := command.Init("-c", explicit, "--", "--cluster-config", "meta-b.json", "--cache", "", "--writeback=false"); err != nil {
		t.Fatal(err)
	}
	if command.failureTimeout != 3*time.Second || command.meta.storage.MetadataPath() != "selected.db" {
		t.Fatal("explicit config failed to reach supervisor and child")
	}
}

func TestSupervisorProductBinaryDigestBindsExactSHA(t *testing.T) {
	path := filepath.Join(t.TempDir(), "compactfs")
	if err := os.WriteFile(path, []byte("exact product binary bytes"), 0o755); err != nil {
		t.Fatal(err)
	}
	digest, err := supervisorProductBinaryDigest(path, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(digest) != 64 {
		t.Fatalf("unexpected digest %q", digest)
	}
	if got, err := supervisorProductBinaryDigest(path, digest); err != nil || got != digest {
		t.Fatalf("accepted digest mismatch: got=%q err=%v", got, err)
	}
	wrong := strings.Repeat("0", 64)
	if _, err := supervisorProductBinaryDigest(path, wrong); err == nil || !strings.Contains(err.Error(), wrong) {
		t.Fatalf("mismatched required digest was accepted or misreported: %v", err)
	}
}

func TestMetaSupervisorHelpAndUnsafeOptions(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	directory := filepath.Join(home, ".compactfs")
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "config.toml"), []byte("invalid = ["), 0600); err != nil {
		t.Fatal(err)
	}
	if err := (&metaSupervisorCommand{}).Init("--help"); !errors.Is(err, lfhflag.ErrHelp) {
		t.Fatalf("help loaded broken configuration: %v", err)
	}
	for _, argv := range []string{`["/bin/true"]`, `["bash","-c","fence"]`, `[]`} {
		if _, err := clusterruntime.ParseProcessCommand(argv); err == nil {
			t.Fatalf("accepted no-op fence %s", argv)
		}
	}
	_, schema, err := storage.Flags("compactfs server meta", false)
	if err != nil {
		t.Fatal(err)
	}
	if args := conf.ConfigArguments(schema, []string{"--metadata", "-c", "--config=chosen.toml", "--port", "7444"}); len(args) != 1 || !strings.Contains(args[0], "chosen.toml") {
		t.Fatal("config extraction consumed metadata value", args)
	}
}
