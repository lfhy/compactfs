package server

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
)

func TestMigrationRolloutCLIStartedRollbackRequiresExplicitRuntimeInputs(t *testing.T) {
	args := migrationRolloutCLIArgs(t, `["/bin/true"]`)
	args[1] = "started-rollback"
	var command Command
	if err := command.Init(args...); err == nil || !strings.Contains(err.Error(), "started-rollback requires") {
		t.Fatalf("missing started rollback inputs were not rejected: %v", err)
	}
}

func TestValidateStartedRollbackCLIRequiresExplicitOwnerProofInputs(t *testing.T) {
	command := migrationRolloutCommand{
		authorityService: "meta", statePath: "state", authoritySource: "source", nativeManifest: "manifest",
		nativeDestination: "native-destination", nativeQuarantine: "native-quarantine", nativeDrainEvidence: "native-evidence",
		hashicorpTargetManifest: "target-manifest", hashicorpTargetInventory: "target-inventory", hashicorpTargetStateDirs: "target-state",
		hashicorpTargetQuarantine: "target-quarantine", hashicorpAuthorityDestinationDirs: "authority-destination",
		hashicorpAuthorityQuarantineDirs: "authority-quarantine", startedRollbackCheckpoint: "checkpoint",
		startedRollbackOwnerProof: "owner-proof", startedRollbackOwnerIdentity: "meta-a", startedRollbackOwnerIncarnation: "inc-1",
		startedRollbackRuntime: "runtime", startedRollbackOperation: "operation",
		startedRollbackCompletionDirs: "completion", startedRollbackIntentDirs: "intent", startedRollbackTargetIdentity: "target",
		startedRollbackPreStopFrontier: strings.Repeat("a", 64), destinationEngine: "hashicorp-raft", destinationVersion: 1,
		hashicorpConversionReceipt: "receipt", timeout: time.Second,
	}
	if err := command.validateStartedRollbackCLI(); err == nil || !strings.Contains(err.Error(), "started-rollback-owner-evidence") {
		t.Fatalf("missing explicit owner evidence was accepted: %v", err)
	}
	command.startedRollbackOwnerEvidence = "owner-evidence"
	command.authorityService = ""
	if err := command.validateStartedRollbackCLI(); err == nil || !strings.Contains(err.Error(), "explicit Authority service") {
		t.Fatalf("implicit Authority service was accepted: %v", err)
	}
}

func TestValidateStartedRollbackCLIReportsRequiredInputsInOrder(t *testing.T) {
	for i := 0; i < 20; i++ {
		command := migrationRolloutCommand{}
		err := command.validateStartedRollbackCLI()
		if err == nil || !strings.Contains(err.Error(), "started-rollback requires state") {
			t.Fatalf("attempt %d returned unstable first missing input: %v", i, err)
		}
	}
}

func TestValidateStartedRollbackPrepareCLIUsesPreparationInputs(t *testing.T) {
	command := migrationRolloutCommand{
		action: "started-rollback-prepare", authorityService: "meta", statePath: "state", authoritySource: "source",
		nativeManifest: "manifest", nativeDestination: "native-destination", nativeQuarantine: "native-quarantine", nativeDrainEvidence: "native-evidence",
		hashicorpTargetManifest: "target-manifest", hashicorpTargetInventory: "target-inventory", hashicorpTargetStateDirs: "target-state",
		hashicorpTargetQuarantine: "target-quarantine", hashicorpAuthorityDestinationDirs: "authority-destination", hashicorpAuthorityQuarantineDirs: "authority-quarantine",
		hashicorpConversionReceipt: "receipt", startedRollbackRuntime: "runtime", startedRollbackOperation: "operation", startedRollbackCheckpoint: "checkpoint",
		destinationEngine: "hashicorp-raft", destinationVersion: 1, timeout: time.Second,
	}
	if err := command.validateStartedRollbackCLI(); err != nil {
		t.Fatalf("preparation inputs rejected: %v", err)
	}
	command.startedRollbackRuntime = ""
	if err := command.validateStartedRollbackCLI(); err == nil || !strings.Contains(err.Error(), "started-rollback-prepare requires started-rollback-runtime") {
		t.Fatalf("missing preparation runtime was accepted: %v", err)
	}
}

func TestValidateStartedRollbackOwnerProofCLIUsesOwnerProofInputs(t *testing.T) {
	command := migrationRolloutCommand{
		action: "started-rollback-owner-proof", authorityService: "meta", statePath: "state", authoritySource: "source",
		nativeManifest: "manifest", nativeDestination: "native-destination", nativeQuarantine: "native-quarantine", nativeDrainEvidence: "native-evidence",
		hashicorpTargetManifest: "target-manifest", hashicorpTargetInventory: "target-inventory", hashicorpTargetStateDirs: "target-state",
		hashicorpTargetQuarantine: "target-quarantine", hashicorpAuthorityDestinationDirs: "authority-destination", hashicorpAuthorityQuarantineDirs: "authority-quarantine",
		hashicorpConversionReceipt: "receipt", startedRollbackRuntime: "runtime", startedRollbackOperation: "operation", startedRollbackCheckpoint: "checkpoint",
		startedRollbackOwnerProof: "owner-proof", startedRollbackOwnerEvidence: "owner-evidence", startedRollbackOwnerIdentity: "meta-a", startedRollbackOwnerIncarnation: "inc-1",
		destinationEngine: "hashicorp-raft", destinationVersion: 1, timeout: time.Second,
	}
	if err := command.validateStartedRollbackCLI(); err != nil {
		t.Fatalf("owner-proof inputs rejected: %v", err)
	}
	command.startedRollbackOwnerProof = ""
	if err := command.validateStartedRollbackCLI(); err == nil || !strings.Contains(err.Error(), "started-rollback-owner-proof requires started-rollback-owner-proof") {
		t.Fatalf("missing owner proof was accepted: %v", err)
	}
	command.startedRollbackOwnerProof = "owner-proof"
	command.startedRollbackCheckpoint = ""
	if err := command.validateStartedRollbackCLI(); err == nil || !strings.Contains(err.Error(), "started-rollback-owner-proof requires started-rollback-checkpoint") {
		t.Fatalf("missing owner checkpoint was accepted: %v", err)
	}
}

func TestValidateStartedRollbackTargetProofCLIUsesTargetInputs(t *testing.T) {
	command := migrationRolloutCommand{
		action: "started-rollback-target-proof", authorityService: "meta", statePath: "state", authoritySource: "source",
		nativeManifest: "manifest", nativeDestination: "native-destination", nativeQuarantine: "native-quarantine", nativeDrainEvidence: "native-evidence",
		hashicorpTargetManifest: "target-manifest", hashicorpTargetInventory: "target-inventory", hashicorpTargetStateDirs: "target-state",
		hashicorpTargetQuarantine: "target-quarantine", hashicorpAuthorityDestinationDirs: "authority-destination", hashicorpAuthorityQuarantineDirs: "authority-quarantine",
		hashicorpConversionReceipt: "receipt", startedRollbackRuntime: "runtime", startedRollbackOperation: "operation", startedRollbackCheckpoint: "checkpoint",
		startedRollbackOwnerProof: "owner-proof", startedRollbackTargetProof: "target-proof", startedRollbackCompletionDirs: "completion", startedRollbackIntentDirs: "intent",
		startedRollbackTargetIdentity: "target-a", startedRollbackPreStopFrontier: strings.Repeat("a", 64), destinationEngine: "hashicorp-raft", destinationVersion: 1, timeout: time.Second,
	}
	if err := command.validateStartedRollbackCLI(); err != nil {
		t.Fatalf("target-proof inputs rejected: %v", err)
	}
	command.startedRollbackTargetProof = ""
	if err := command.validateStartedRollbackCLI(); err == nil || !strings.Contains(err.Error(), "started-rollback-target-proof requires started-rollback-target-proof") {
		t.Fatalf("missing target proof was accepted: %v", err)
	}
}

func TestValidateStartedRollbackQuarantineCLIUsesQuarantineInputs(t *testing.T) {
	command := migrationRolloutCommand{
		action: "started-rollback-quarantine", authorityService: "meta", statePath: "state", authoritySource: "source",
		nativeManifest: "manifest", nativeDestination: "native-destination", nativeQuarantine: "native-quarantine", nativeDrainEvidence: "native-evidence",
		hashicorpTargetManifest: "target-manifest", hashicorpTargetInventory: "target-inventory", hashicorpTargetStateDirs: "target-state",
		hashicorpTargetQuarantine: "target-quarantine", hashicorpAuthorityDestinationDirs: "authority-destination", hashicorpAuthorityQuarantineDirs: "authority-quarantine",
		hashicorpConversionReceipt: "receipt", startedRollbackRuntime: "runtime", startedRollbackOperation: "operation", startedRollbackCheckpoint: "checkpoint",
		startedRollbackTargetProof: "target-proof", destinationEngine: "hashicorp-raft", destinationVersion: 1, timeout: time.Second,
	}
	if err := command.validateStartedRollbackCLI(); err != nil {
		t.Fatalf("quarantine inputs rejected: %v", err)
	}
	command.startedRollbackTargetProof = ""
	if err := command.validateStartedRollbackCLI(); err == nil || !strings.Contains(err.Error(), "started-rollback-quarantine requires started-rollback-target-proof") {
		t.Fatalf("missing target proof was accepted: %v", err)
	}
}

func TestValidateStartedRollbackEndCLIUsesFinalizationInputs(t *testing.T) {
	command := migrationRolloutCommand{
		action: "started-rollback-end", authorityService: "meta", statePath: "state", authoritySource: "source",
		nativeManifest: "manifest", nativeDestination: "native-destination", nativeQuarantine: "native-quarantine", nativeDrainEvidence: "native-evidence",
		hashicorpTargetManifest: "target-manifest", hashicorpTargetInventory: "target-inventory", hashicorpTargetStateDirs: "target-state",
		hashicorpTargetQuarantine: "target-quarantine", hashicorpAuthorityDestinationDirs: "authority-destination", hashicorpAuthorityQuarantineDirs: "authority-quarantine",
		hashicorpConversionReceipt: "receipt", startedRollbackRuntime: "runtime", startedRollbackOperation: "operation", startedRollbackCheckpoint: "checkpoint",
		startedRollbackTargetProof: "target-proof", destinationEngine: "hashicorp-raft", destinationVersion: 1, timeout: time.Second,
	}
	if err := command.validateStartedRollbackCLI(); err != nil {
		t.Fatalf("end inputs rejected: %v", err)
	}
	command.startedRollbackCheckpoint = ""
	if err := command.validateStartedRollbackCLI(); err == nil || !strings.Contains(err.Error(), "started-rollback-end requires started-rollback-checkpoint") {
		t.Fatalf("missing end checkpoint was accepted: %v", err)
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

func TestStartedRollbackHookBindsAndRejectsExecutableReplacement(t *testing.T) {
	root, err := os.MkdirTemp("/srv/compactfs-xfs/disk4", "compactfs-started-rollback-hook-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	target := filepath.Join(root, "helper")
	raw, err := os.ReadFile(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(target, raw, 0700); err != nil {
		t.Fatal(err)
	}
	hook, err := bindStartedRollbackHook([]string{target, "-test.run=^$"}, "node-a cancel")
	if err != nil {
		t.Fatalf("bind helper: %v", err)
	}
	if hook.argv[0] != hook.executable || !filepath.IsAbs(hook.executable) {
		t.Fatalf("helper was not canonicalized: %+v", hook)
	}
	if err := hook.verify(); err != nil {
		t.Fatalf("fresh helper identity rejected: %v", err)
	}
	raw[len(raw)-1] ^= 1
	if err := os.WriteFile(target, raw, 0700); err != nil {
		t.Fatal(err)
	}
	if err := hook.verify(); err == nil || !strings.Contains(err.Error(), "executable changed") {
		t.Fatalf("replaced helper was accepted: %v", err)
	}
}

func TestBindStartedRollbackHookRequiresExistingExecutable(t *testing.T) {
	_, err := bindStartedRollbackHook([]string{filepath.Join("/srv/compactfs-xfs/disk4", "missing-started-rollback-helper")}, "node-a wait")
	if err == nil {
		t.Fatal("missing helper was accepted")
	}
}

func TestStartedRollbackOperationCanonicalRoundTrip(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "operation.json")
	raw := []byte(`{"migration_id":"` + strings.Repeat("c", 32) + `","token":"` + strings.Repeat("a", 64) + `","fence_sha256":"` + strings.Repeat("b", 64) + `"}`)
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadStartedRollbackOperation(path); err != nil {
		t.Fatalf("canonical operation rejected: %v", err)
	}
	for name, replace := range map[string][2]string{
		"short migration ID": {strings.Repeat("c", 32), strings.Repeat("c", 31)},
		"uppercase token":    {strings.Repeat("a", 64), strings.Repeat("A", 64)},
		"non-hex fence":      {strings.Repeat("b", 64), strings.Repeat("z", 64)},
	} {
		t.Run(name, func(t *testing.T) {
			malformed := strings.Replace(string(raw), replace[0], replace[1], 1)
			if err := os.WriteFile(path, []byte(malformed), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := loadStartedRollbackOperation(path); err == nil || !strings.Contains(err.Error(), "invalid identity") {
				t.Fatalf("malformed operation was accepted: %v", err)
			}
		})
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

func TestValidateStartedRollbackAuthorityServiceEndpoint(t *testing.T) {
	if err := validateStartedRollbackAuthorityServiceEndpoint("https://authority/v1/control", "meta"); err != nil {
		t.Fatalf("matching Meta endpoint rejected: %v", err)
	}
	if err := validateStartedRollbackAuthorityServiceEndpoint("https://authority/v1/auth/control", "auth"); err != nil {
		t.Fatalf("matching Auth endpoint rejected: %v", err)
	}
	if err := validateStartedRollbackAuthorityServiceEndpoint("https://authority/v1/auth/control", "meta"); err == nil {
		t.Fatal("Auth endpoint accepted for Meta owner proof")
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
