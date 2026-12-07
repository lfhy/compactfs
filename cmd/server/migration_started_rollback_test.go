package server

import (
	"encoding/json"
	"github.com/lfhy/compactfs/fs/cluster"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMigrationRolloutCLIStartedRollbackRequiresExplicitRuntimeInputs(t *testing.T) {
	args := migrationRolloutCLIArgs(t, `["/bin/true"]`)
	args[1] = "started-rollback"
	var command Command
	if err := command.Init(args...); err == nil || !strings.Contains(err.Error(), "started-rollback requires") {
		t.Fatalf("missing started rollback inputs were not rejected: %v", err)
	}
}

func TestLoadStartedRollbackRuntimeRejectsNonCanonicalAndUnknownFields(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "runtime.json")
	for _, raw := range []string{
		`{"authority":{"endpoint":"https://authority","admin_config":"admin.json"},"members":{},"extra":1}`,
		`{"authority":{"endpoint":"https://authority","admin_config":"admin.json"},"members":{}}\n`,
	} {
		if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := loadStartedRollbackRuntime(path); err == nil {
			t.Fatalf("runtime descriptor accepted invalid input %q", raw)
		}
	}
}

func TestLoadStartedRollbackRuntimeRequiresExplicitControlPaths(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "runtime.json")
	descriptor := startedRollbackRuntimeDescriptor{
		Authority: startedRollbackAuthorityDescriptor{Endpoint: "http://authority", AdminConfig: "admin.json"},
		Members: map[string]startedRollbackMemberDescriptor{
			"node-a": {Endpoint: "http://target", AdminConfig: "admin.json"},
		},
	}
	raw, err := json.Marshal(descriptor)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadStartedRollbackRuntime(path); err == nil {
		t.Fatal("runtime descriptor accepted root-only Authority endpoint")
	}
	descriptor.Authority.Endpoint = "http://authority/v1/control"
	descriptor.Members["node-a"] = startedRollbackMemberDescriptor{Endpoint: "http://target/v1/auth/control", AdminConfig: "admin.json"}
	raw, err = json.Marshal(descriptor)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadStartedRollbackRuntime(path); err != nil {
		t.Fatalf("runtime descriptor rejected explicit control paths: %v", err)
	}
}

func TestLoadStartedRollbackRuntimeRejectsUnknownControlPath(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "runtime.json")
	descriptor := startedRollbackRuntimeDescriptor{
		Authority: startedRollbackAuthorityDescriptor{Endpoint: "http://authority/v1/unknown", AdminConfig: "admin.json"},
		Members: map[string]startedRollbackMemberDescriptor{
			"node-a": {Endpoint: "http://target/v1/auth/control", AdminConfig: "admin.json"},
		},
	}
	raw, err := json.Marshal(descriptor)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadStartedRollbackRuntime(path); err == nil {
		t.Fatal("runtime descriptor accepted unknown control path")
	}
}

func TestValidateStartedRollbackHookRejectsShellAndRequiresCommand(t *testing.T) {
	if _, err := validateStartedRollbackHook(nil, "node-a cancel"); err == nil {
		t.Fatal("missing hook accepted")
	}
	if _, err := validateStartedRollbackHook([]string{"/bin/sh", "-c", "true"}, "node-a cancel"); err == nil {
		t.Fatal("shell hook accepted")
	}
	valid, err := validateStartedRollbackHook([]string{os.Args[0], "-test.run=^$"}, "node-a cancel")
	if err != nil || len(valid) != 2 {
		t.Fatalf("valid hook rejected: %v", err)
	}
}

func TestStartedRollbackOperationCanonicalRoundTrip(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "operation.json")
	raw := []byte(`{"migration_id":"migration-1","token":"` + strings.Repeat("a", 64) + `","fence_sha256":"` + strings.Repeat("b", 64) + `"}`)
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadStartedRollbackOperation(path); err != nil {
		t.Fatalf("canonical operation rejected: %v", err)
	}
}

func TestValidateStartedRollbackRPCClusterBindsTargetIdentity(t *testing.T) {
	rpc := cluster.RPCClientConfig{ClusterID: "cluster-a"}
	if err := validateStartedRollbackRPCCluster(rpc, "cluster-a", "Authority"); err != nil {
		t.Fatalf("matching cluster rejected: %v", err)
	}
	if err := validateStartedRollbackRPCCluster(rpc, "cluster-b", "target node-a"); err == nil {
		t.Fatal("mismatched target cluster accepted")
	}
}

func TestLoadStartedRollbackAdminRPCRejectsSymlinkPath(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "admin.json")
	link := filepath.Join(root, "admin-link.json")
	if err := os.WriteFile(target, []byte(`{}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	if _, err := loadStartedRollbackAdminRPC(link); err == nil {
		t.Fatal("symlinked admin config accepted")
	}
}
