package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
)

// These exercise CLI policy, bounded input and credential routing only.
// The actual product/coordinator lifecycle is tested separately; these helpers
// never launch a process, send RPC, publish a grant or fabricate target proof.
type initializationCLIFixture struct {
	base   []string
	flags  []string
	values map[string]string
	admin  cluster.Config
}

func newInitializationCLIFixture(t *testing.T, service string) initializationCLIFixture {
	t.Helper()
	root := t.TempDir()
	command, err := json.Marshal([]string{os.Args[0], "-test.run=^TestMigrationRolloutCommandHelper$"})
	if err != nil {
		t.Fatal(err)
	}
	base := migrationRolloutCLIArgs(t, string(command))
	unused := "--auth-quiesce-evidence"
	if service == "auth" {
		unused = "--meta-quiesce-evidence"
	}
	base = append(base, "--authority-service", service, unused, "",
		"--hashicorp-first-start-serving-hold", "--hashicorp-first-start-serving-history",
		"--hashicorp-conversion-receipt", filepath.Join(root, "receipt.json"),
		"--hashicorp-first-start-restore-bundle", filepath.Join(root, "bundle.json"),
		"--hashicorp-first-start-seed-inventory", filepath.Join(root, "seed.json"),
		"--hashicorp-authority-destination-dirs", filepath.Join(root, "roots.json"),
		"--hashicorp-authority-quarantine-dirs", filepath.Join(root, "quarantines.json"))
	values := map[string]string{
		"--hashicorp-initialization-source-image": filepath.Join(root, "source-image"),
		"--hashicorp-activation-intent":           filepath.Join(root, "activation-intent.json"),
		"--hashicorp-initialization-proof":        filepath.Join(root, "transition-proof.json"),
		"--hashicorp-serving-release-plan":        filepath.Join(root, "serving-plan.json"),
		"--hashicorp-initialization-endpoints":    filepath.Join(root, "endpoints.json"),
		"--hashicorp-initialization-admin-config": filepath.Join(root, "admin.json"),
	}
	if err := os.Mkdir(values["--hashicorp-initialization-source-image"], 0700); err != nil {
		t.Fatal(err)
	}
	writeInitializationCLIJSON(t, values["--hashicorp-initialization-endpoints"], map[string]string{"target-a": "https://127.0.0.1:9443"})
	admin := cluster.Config{Version: cluster.ProtocolVersion, Role: "admin", ClusterID: "initialization-cli-cluster", Incarnation: "initialization-cli-incarnation", MetaNodeID: "meta", MetaServer: "https://127.0.0.1:9443", AccessKeyID: "initialization-admin-key", SecretAccessKey: strings.Repeat("initialization-admin-secret-", 3)}
	writeInitializationCLIJSON(t, values["--hashicorp-initialization-admin-config"], admin)
	flags := []string{"--hashicorp-initialization-transition"}
	for _, name := range []string{"--hashicorp-initialization-source-image", "--hashicorp-activation-intent", "--hashicorp-initialization-proof", "--hashicorp-serving-release-plan", "--hashicorp-initialization-endpoints", "--hashicorp-initialization-admin-config"} {
		flags = append(flags, name, values[name])
	}
	return initializationCLIFixture{base: base, flags: flags, values: values, admin: admin}
}

func writeInitializationCLIJSON(t *testing.T, path string, value any) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
}

func initializationCLIArgs(f initializationCLIFixture, extra ...string) []string {
	args := append(append([]string(nil), f.base...), f.flags...)
	return append(args, extra...)
}

func TestMigrationRolloutCLIInitializationExplicitCredentialAndServiceBinding(t *testing.T) {
	for _, service := range []string{"meta", "auth"} {
		t.Run(service, func(t *testing.T) {
			f := newInitializationCLIFixture(t, service)
			var c Command
			if err := c.Init(initializationCLIArgs(f)...); err != nil {
				t.Fatal(err)
			}
			if !c.migrationRollout.hashicorpInitializationTransition {
				t.Fatal("lost explicit transition flag")
			}
			adminBefore, err := os.ReadFile(f.values["--hashicorp-initialization-admin-config"])
			if err != nil {
				t.Fatal(err)
			}
			cfg, err := c.migrationRollout.initializationTransitionConfig()
			if err != nil || cfg == nil {
				t.Fatalf("parse explicit transition config: %v", err)
			}
			if cfg.SourceImageDirectory != f.values["--hashicorp-initialization-source-image"] || cfg.ActivationIntentPath != f.values["--hashicorp-activation-intent"] || cfg.ProofPath != f.values["--hashicorp-initialization-proof"] || cfg.ServingReleasePlanPath != f.values["--hashicorp-serving-release-plan"] {
				t.Fatal("explicit immutable artifact paths were lost")
			}
			if len(cfg.Endpoints) != 1 || cfg.Endpoints["target-a"] != "https://127.0.0.1:9443" || cfg.RPC.NodeID != service || cfg.RPC.ClusterID != f.admin.ClusterID || cfg.RPC.AccessKeyID != f.admin.AccessKeyID || cfg.RPC.SecretAccessKey != f.admin.SecretAccessKey || cfg.RPC.MaxMessageBytes != 64<<20 {
				t.Fatal("admin credentials or exact service routing were not passed to the transient RPC config")
			}
			// RPC credentials must not become durable public metadata if the
			// typed transition configuration is encoded by a future caller.
			raw, err := json.Marshal(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Contains(raw, []byte(f.admin.SecretAccessKey)) || bytes.Contains(raw, []byte(f.admin.AccessKeyID)) || bytes.Contains(raw, []byte("SecretAccessKey")) || bytes.Contains(raw, []byte("secret_access_key")) {
				t.Fatal("transition configuration serializes RPC credentials")
			}
			adminAfter, err := os.ReadFile(f.values["--hashicorp-initialization-admin-config"])
			if err != nil || !bytes.Equal(adminBefore, adminAfter) {
				t.Fatal("RPC assembly rewrote the operator identity file")
			}
		})
	}
}

func TestMigrationRolloutCLIInitializationDefaultAndExplicitInputs(t *testing.T) {
	f := newInitializationCLIFixture(t, "meta")
	var legacy Command
	if err := legacy.Init(f.base...); err != nil {
		t.Fatal(err)
	}
	if legacy.migrationRollout.hashicorpInitializationTransition {
		t.Fatal("legacy CLI enabled the new lane by default")
	}
	if cfg, err := legacy.migrationRollout.initializationTransitionConfig(); err != nil || cfg != nil {
		t.Fatalf("legacy CLI acquired initialization inputs: %v", err)
	}
	for flag, value := range f.values {
		t.Run("disabled-"+flag, func(t *testing.T) {
			args := append(append([]string(nil), f.base...), flag, value)
			if err := new(Command).Init(args...); err == nil || !strings.Contains(err.Error(), "explicit hashicorp-initialization-transition") {
				t.Fatalf("path implicitly enabled new lane: %v", err)
			}
		})
		t.Run("missing-"+flag, func(t *testing.T) {
			if err := new(Command).Init(initializationCLIArgs(f, flag, "")...); err == nil || !strings.Contains(err.Error(), strings.TrimPrefix(flag, "--")) {
				t.Fatalf("incomplete transition inputs accepted: %v", err)
			}
		})
	}
	for name, overrides := range map[string][]string{
		"hold":        {"--hashicorp-first-start-serving-hold=false"},
		"history":     {"--hashicorp-first-start-serving-history=false"},
		"scope":       {"--authority-service", ""},
		"receipt":     {"--hashicorp-conversion-receipt", ""},
		"bundle":      {"--hashicorp-first-start-restore-bundle", ""},
		"seed":        {"--hashicorp-first-start-seed-inventory", ""},
		"roots":       {"--hashicorp-authority-destination-dirs", ""},
		"quarantines": {"--hashicorp-authority-quarantine-dirs", ""},
	} {
		t.Run("policy-"+name, func(t *testing.T) {
			if err := new(Command).Init(initializationCLIArgs(f, overrides...)...); err == nil {
				t.Fatal("transition bypassed required first-start policy")
			}
		})
	}
}

func TestMigrationRolloutCLIInitializationTOMLAndOverride(t *testing.T) {
	f := newInitializationCLIFixture(t, "auth")
	config := filepath.Join(t.TempDir(), "initialization.toml")
	var body strings.Builder
	body.WriteString("[cluster.migration_rollout]\nhashicorp_initialization_transition = true\n")
	for _, flag := range []string{"--hashicorp-initialization-source-image", "--hashicorp-activation-intent", "--hashicorp-initialization-proof", "--hashicorp-serving-release-plan", "--hashicorp-initialization-endpoints", "--hashicorp-initialization-admin-config"} {
		fmt.Fprintf(&body, "%s = %s\n", strings.ReplaceAll(strings.TrimPrefix(flag, "--"), "-", "_"), strconv.Quote(f.values[flag]))
	}
	if err := os.WriteFile(config, []byte(body.String()), 0600); err != nil {
		t.Fatal(err)
	}
	args := append(append([]string(nil), f.base...), "--config", config)
	var c Command
	if err := c.Init(args...); err != nil {
		t.Fatal(err)
	}
	cfg, err := c.migrationRollout.initializationTransitionConfig()
	if err != nil || cfg == nil || cfg.RPC.NodeID != "auth" || cfg.ProofPath != f.values["--hashicorp-initialization-proof"] {
		t.Fatalf("TOML initialization inputs lost: %v", err)
	}
	override := filepath.Join(t.TempDir(), "override-proof.json")
	var changed Command
	if err := changed.Init(append(args, "--hashicorp-initialization-proof", override)...); err != nil {
		t.Fatal(err)
	}
	cfg, err = changed.migrationRollout.initializationTransitionConfig()
	if err != nil || cfg == nil || cfg.ProofPath != override {
		t.Fatalf("CLI did not override TOML artifact path: %v", err)
	}
	if err := new(Command).Init(append(args, "--hashicorp-initialization-transition=false")...); err == nil {
		t.Fatal("disabling flag silently retained transition paths and credentials")
	}
}

func TestMigrationRolloutCLIInitializationRejectsNonAdminWithoutOutput(t *testing.T) {
	f := newInitializationCLIFixture(t, "meta")
	reader := f.admin
	reader.Role = "reader"
	writeInitializationCLIJSON(t, f.values["--hashicorp-initialization-admin-config"], reader)
	var c Command
	if err := c.Init(initializationCLIArgs(f)...); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	err := c.migrationRollout.run(context.Background(), &output)
	if err == nil || !strings.Contains(err.Error(), "requires admin credentials") || output.Len() != 0 {
		t.Fatalf("non-admin produced output or passed: %v bytes=%d", err, output.Len())
	}
	if strings.Contains(err.Error(), reader.SecretAccessKey) || strings.Contains(err.Error(), reader.AccessKeyID) {
		t.Fatal("credential rejection disclosed credentials")
	}
	if _, err := os.Stat(c.migrationRollout.statePath); !os.IsNotExist(err) {
		t.Fatalf("non-admin assembly created state: %v", err)
	}
}

func TestLoadHashiCorpInitializationEndpointsStrictAndBounded(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "endpoints.json")
	canonical := []byte(`{"target-a":"https://127.0.0.1:9443","target-b":"http://127.0.0.1:9080/"}`)
	if err := os.WriteFile(path, canonical, 0600); err != nil {
		t.Fatal(err)
	}
	if endpoints, err := loadHashiCorpInitializationEndpoints(path); err != nil || len(endpoints) != 2 {
		t.Fatalf("canonical HTTP origins rejected: %v", err)
	}
	for name, raw := range map[string][]byte{
		"empty":             []byte(`{}`),
		"null":              []byte(`null`),
		"empty-node":        []byte(`{"":"http://127.0.0.1:9080"}`),
		"non-string":        []byte(`{"target-a":1}`),
		"duplicate":         []byte(`{"target-a":"http://127.0.0.1:9080","target-a":"http://127.0.0.1:9080"}`),
		"trailing":          append(append([]byte(nil), canonical...), '\n'),
		"oversized":         bytes.Repeat([]byte(" "), (64<<10)+1),
		"raft-address":      []byte(`{"target-a":"127.0.0.1:9080"}`),
		"other-scheme":      []byte(`{"target-a":"tcp://127.0.0.1:9080"}`),
		"empty-host":        []byte(`{"target-a":"http://:9080"}`),
		"userinfo":          []byte(`{"target-a":"http://operator:secret@127.0.0.1:9080"}`),
		"query":             []byte(`{"target-a":"http://127.0.0.1:9080?capture=1"}`),
		"empty-query":       []byte(`{"target-a":"http://127.0.0.1:9080?"}`),
		"fragment":          []byte(`{"target-a":"http://127.0.0.1:9080#fragment"}`),
		"control-path":      []byte(`{"target-a":"http://127.0.0.1:9080/v1/control"}`),
		"auth-control-path": []byte(`{"target-a":"http://127.0.0.1:9080/v1/auth/control"}`),
	} {
		t.Run(name, func(t *testing.T) {
			if err := os.WriteFile(path, raw, 0600); err != nil {
				t.Fatal(err)
			}
			if endpoints, err := loadHashiCorpInitializationEndpoints(path); err == nil || endpoints != nil {
				t.Fatal("invalid endpoint map accepted or partial map returned")
			}
		})
	}
	if err := os.WriteFile(path, canonical, 0600); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"final", "ancestor"} {
		t.Run("symlink-"+kind, func(t *testing.T) {
			link := filepath.Join(t.TempDir(), "link")
			target, readPath := path, link
			if kind == "ancestor" {
				target, readPath = root, filepath.Join(link, "endpoints.json")
			}
			if err := os.Symlink(target, link); err != nil {
				t.Fatal(err)
			}
			if endpoints, err := loadHashiCorpInitializationEndpoints(readPath); err == nil || endpoints != nil {
				t.Fatal("symlink redirected endpoint map")
			}
		})
	}
}
