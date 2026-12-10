//go:build linux

package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

const metaStartedRollbackPrepareEnv = "COMPACTFS_META_STARTED_ROLLBACK_PREPARE"

func writeMetaStartedRollbackAdminConfig(t *testing.T, root string, rollout *metaInitializationTransitionRollout) string {
	t.Helper()
	if rollout == nil {
		t.Fatal("started-rollback admin config requires a rollout fixture")
	}
	adminPath := filepath.Join(root, "started-rollback-admin.json")
	adminRaw, err := json.Marshal(rollout.adminConfig)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(adminPath, adminRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	return adminPath
}

// runMetaStartedRollbackPrepareOwnerProduct drives the real started-rollback
// open through the product ELF on the live converted three-Meta target. The
// prepare action installs the target-owned fence and begins the exact
// operation inside one owner barrier; the owner proof and checkpoint are then
// retained from that barrier's callback evidence. The later owner-proof action
// must validate the retained artifacts offline. Target stop/quarantine/End are
// deliberately not attempted here: this fixture's target process also owns
// Authority, so stopping every target member would remove the quorum needed by
// the explicit End stage. That boundary is recorded rather than simulated.
func runMetaStartedRollbackPrepareOwnerProduct(t *testing.T, httpClient *http.Client, root string, rollout *metaInitializationTransitionRollout, leaderID, leaderEndpoint string, identity cluster.Config, target cm.HashiCorpTargetManifest, endpoints map[string]string) {
	t.Helper()
	if rollout == nil || rollout.productBinary == "" {
		t.Fatal("started-rollback product lifecycle requires the product ELF lane")
	}
	adminPath := writeMetaStartedRollbackAdminConfig(t, root, rollout)
	authorityEndpoint := leaderEndpoint + "/v1/control"
	runtime := startedRollbackRuntimeDescriptor{
		Authority: startedRollbackAuthorityDescriptor{Endpoint: authorityEndpoint, AdminConfig: adminPath},
		Members:   map[string]startedRollbackMemberDescriptor{},
	}
	for _, member := range target.Members {
		advertise, ok := endpoints[member.NodeID]
		if !ok || strings.TrimSpace(advertise) == "" {
			t.Fatalf("started-rollback runtime endpoint is missing for target member %s", member.NodeID)
		}
		runtime.Members[member.NodeID] = startedRollbackMemberDescriptor{
			Endpoint: advertise + "/v1/control", AdminConfig: adminPath,
			CompletionDirectory: filepath.Join(root, "started-rollback-completions", member.NodeID),
		}
	}
	runtimePath := filepath.Join(root, "started-rollback-runtime.json")
	writeStartedRollbackJSON(t, runtimePath, runtime)
	operationPath := filepath.Join(root, "started-rollback-operation.json")
	checkpointPath := filepath.Join(root, "started-rollback-checkpoint.json")
	ownerProofPath := filepath.Join(root, "started-rollback-owner-proof.json")
	ownerEvidencePath := filepath.Join(root, "started-rollback-owner-evidence.json")
	common := []string{"server", "migration-rollout"}
	base := startedRollbackProductBaseArgs(t, root, rollout, adminPath, runtimePath, operationPath, checkpointPath)
	ownerArgs := []string{
		"--started-rollback-owner-proof=" + ownerProofPath,
		"--started-rollback-owner-evidence=" + ownerEvidencePath,
		"--started-rollback-owner-identity=" + leaderID,
		"--started-rollback-owner-incarnation=" + identity.Incarnation,
	}
	run := func(label string, args []string) {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		var raw []byte
		for {
			callContext, cancel := context.WithTimeout(t.Context(), 90*time.Second)
			command := exec.CommandContext(callContext, rollout.productBinary, args...)
			command.Env = append(os.Environ(), "HOME="+filepath.Join(root, "home"), "GOMAXPROCS=2")
			var err error
			raw, err = command.Output()
			cancel()
			if err == nil {
				break
			}
			var exitErr *exec.ExitError
			// The Authority deliberately refuses, rather than waits for, a
			// migration owner barrier while another gate holder is active. An
			// operator retries that bounded not-ready response, but only while
			// the failed attempt published no operation or checkpoint artifact.
			transient := errors.As(err, &exitErr) && strings.Contains(string(exitErr.Stderr), "Authority gate is busy during migration quiesce")
			if transient {
				if _, statErr := os.Lstat(filepath.Join(root, "started-rollback-operation.json")); statErr == nil {
					transient = false
				}
				if _, statErr := os.Lstat(filepath.Join(root, "started-rollback-checkpoint.json")); statErr == nil {
					transient = false
				}
			}
			if transient && time.Now().Before(deadline) {
				time.Sleep(50 * time.Millisecond)
				continue
			}
			if errors.As(err, &exitErr) {
				t.Fatalf("%s product CLI failed: %v; stderr=%s", label, err, exitErr.Stderr)
			}
			t.Fatalf("%s product CLI failed: %v", label, err)
		}
		var result struct {
			Action string `json:"action"`
			Exists bool   `json:"exists"`
		}
		if err := json.Unmarshal(raw, &result); err != nil || result.Action != label || !result.Exists {
			t.Fatalf("%s product CLI output drift: %s err=%v", label, raw, err)
		}
	}
	prepareArgs := append(append(append(append([]string{}, common...), "started-rollback-prepare"), base...), ownerArgs...)
	var probe migrationRolloutCommand
	if err := probe.Init(prepareArgs[2:]...); err != nil {
		t.Fatalf("started-rollback-prepare CLI preflight: %v", err)
	}
	if _, err := probe.newRollout(); err != nil {
		t.Fatalf("started-rollback-prepare rollout config: %v", err)
	}
	run("started-rollback-prepare", prepareArgs)
	operation, err := loadStartedRollbackOperation(operationPath)
	if err != nil {
		t.Fatalf("real product prepare did not publish the operation artifact: %v", err)
	}
	statusRead, err := clusterruntime.NewMigrationRollout(rollout.cfg)
	if err != nil {
		t.Fatal(err)
	}
	status, exists, err := statusRead.Status()
	if err != nil || !exists || status.StartedRollbackIntent == nil {
		t.Fatalf("real product prepare did not persist the rollback intent: %+v %v", status, err)
	}
	if status.StartedRollbackIntent.OperationToken != operation.Token || status.StartedRollbackIntent.OperationFenceSHA256 != operation.FenceSHA256 {
		t.Fatalf("persisted rollback intent operation differs: token=%s fence=%s want token=%s fence=%s", status.StartedRollbackIntent.OperationToken, status.StartedRollbackIntent.OperationFenceSHA256, operation.Token, operation.FenceSHA256)
	}
	if status.StartedRollbackIntent.TargetStateDigest == "" || !status.StartedRollbackIntent.HoldStarted {
		t.Fatalf("real product prepare did not bind a started hold: %+v", status.StartedRollbackIntent)
	}
	checkpoint, err := clusterruntime.LoadMigrationStartedRollbackCheckpoint(checkpointPath)
	if err != nil {
		t.Fatalf("real product prepare did not retain an owner checkpoint: %v", err)
	}
	if checkpoint.Stage != "owner_drained" || checkpoint.ProofKind != "owner_drain" || checkpoint.ProofSHA256 == "" {
		t.Fatalf("real product owner checkpoint drift: %+v", checkpoint)
	}
	ownerProof, err := clusterruntime.LoadMigrationStartedRollbackProof(ownerProofPath)
	if err != nil {
		t.Fatalf("real product prepare did not retain the owner proof: %v", err)
	}
	ownerDigest, err := clusterruntime.MigrationStartedRollbackProofSHA256(ownerProof)
	if err != nil || ownerDigest != checkpoint.ProofSHA256 {
		t.Fatalf("real product owner proof digest drift: %s vs %s err=%v", ownerDigest, checkpoint.ProofSHA256, err)
	}
	adminRPC, err := loadStartedRollbackAdminRPC(adminPath)
	if err != nil {
		t.Fatalf("started-rollback Authority admin config: %v", err)
	}
	authority := clusterruntime.MigrationAuthorityOperationRPC{Endpoint: authorityEndpoint, RPC: adminRPC}
	live, err := authority.Status(context.Background())
	if err != nil {
		t.Fatalf("read installed target fence: %v", err)
	}
	if live.Fence == nil || live.Operation == nil || *live.Operation != operation {
		t.Fatalf("installed target fence/operation drift: fence=%+v operation=%+v want=%+v", live.Fence, live.Operation, operation)
	}
	if live.Fence.OperationToken != operation.Token || live.Fence.Source.NodeID != leaderID || live.Fence.Source.Engine == "" || live.Fence.Source.Incarnation == "" {
		t.Fatalf("installed target fence is not the leader's post-drain cut: %+v", live.Fence)
	}
	liveDigest, err := cm.MigrationFenceSHA256(*live.Fence)
	if err != nil || liveDigest != operation.FenceSHA256 {
		t.Fatalf("installed target fence digest %q want %q err=%v", liveDigest, operation.FenceSHA256, err)
	}
	run("started-rollback-owner-proof", append(append(append([]string{}, common...), "started-rollback-owner-proof"), append(base, ownerArgs...)...))
	recovered, err := clusterruntime.LoadMigrationStartedRollbackCheckpoint(checkpointPath)
	if err != nil || recovered.Stage != checkpoint.Stage || recovered.ProofSHA256 != checkpoint.ProofSHA256 {
		t.Fatalf("owner-proof replay changed the checkpoint: %+v err=%v", recovered, err)
	}
	record := map[string]any{
		"scope":               "same-host real product ELF fence+begin+owner proof preparation; target stop/quarantine/End blocked by monolithic Authority/target process",
		"product_binary":      rollout.productBinary,
		"operation":           operation,
		"fence_source":        live.Fence.Source,
		"fence_digest":        liveDigest,
		"checkpoint_stage":    checkpoint.Stage,
		"checkpoint_digest":   checkpoint.ProofSHA256,
		"owner_proof_sha256":  ownerDigest,
		"owner_identity":      leaderID,
		"owner_incarnation":   identity.Incarnation,
		"target_state_digest": status.StartedRollbackIntent.TargetStateDigest,
	}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "started-rollback-prepare-owner-runtime.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Logf("real started-rollback fence+begin: operation=%s cut=%d term=%d checkpoint=%s proof=%s", operation.MigrationID, live.Fence.Source.Last, live.Status.Term, checkpoint.Stage, ownerDigest)
}

// startedRollbackProductBaseArgs is the shared product CLI input set for every
// started-rollback stage that operates on the converted target. It names only
// explicit paths owned by the fixture; no stage infers an endpoint or root.
func startedRollbackProductBaseArgs(t *testing.T, root string, rollout *metaInitializationTransitionRollout, adminPath, runtimePath, operationPath, checkpointPath string) []string {
	t.Helper()
	args := []string{
		"--authority-service=meta",
		"--state=" + rollout.cfg.StatePath,
		"--authority-source=" + rollout.cfg.AuthoritySourceDirectory,
		"--native-manifest=" + rollout.cfg.NativeManifestPath,
		"--native-destination=" + rollout.cfg.NativeDestinationDirectory,
		"--native-quarantine=" + rollout.cfg.NativeQuarantineDirectory,
		"--meta-quiesce-evidence=" + rollout.cfg.MetaQuiesceEvidencePath,
		"--native-drain-evidence=" + rollout.cfg.NativeDrainEvidencePath,
		"--hashicorp-target-manifest=" + rollout.cfg.HashiCorpTargetManifestPath,
		"--hashicorp-target-inventory=" + rollout.cfg.HashiCorpTargetInventoryPath,
		"--hashicorp-source-membership=" + rollout.cfg.HashiCorpSourceMembershipEvidencePath,
		"--hashicorp-first-start-restore-bundle=" + rollout.cfg.HashiCorpFirstStartRestoreBundlePath,
		"--hashicorp-first-start-seed-inventory=" + rollout.cfg.HashiCorpFirstStartSeedInventoryPath,
		"--hashicorp-target-state-dirs=" + mustStartedRollbackMap(t, root, "started-rollback-target-state-dirs.json", rollout.cfg.HashiCorpTargetStateDirectories),
		"--hashicorp-target-quarantine=" + rollout.cfg.HashiCorpTargetQuarantineDirectory,
		"--hashicorp-authority-destination-dirs=" + mustStartedRollbackMap(t, root, "started-rollback-authority-destination-dirs.json", rollout.cfg.HashiCorpAuthorityDestinationDirectories),
		"--hashicorp-authority-quarantine-dirs=" + mustStartedRollbackMap(t, root, "started-rollback-authority-quarantine-dirs.json", rollout.cfg.HashiCorpAuthorityQuarantineDirectories),
		"--hashicorp-conversion-receipt=" + rollout.cfg.HashiCorpConversionReceiptPath,
		"--hashicorp-first-start-serving-hold=true",
		"--hashicorp-first-start-serving-history=true",
	}
	if rollout.cfg.HashiCorpInitializationTransition != nil {
		args = append(args,
			"--hashicorp-initialization-transition=true",
			"--hashicorp-initialization-source-image="+rollout.cfg.HashiCorpInitializationTransition.SourceImageDirectory,
			"--hashicorp-activation-intent="+rollout.cfg.HashiCorpInitializationTransition.ActivationIntentPath,
			"--hashicorp-initialization-proof="+rollout.cfg.HashiCorpInitializationTransition.ProofPath,
			"--hashicorp-serving-release-plan="+rollout.cfg.HashiCorpInitializationTransition.ServingReleasePlanPath,
			"--hashicorp-initialization-endpoints="+mustStartedRollbackMap(t, root, "started-rollback-initialization-endpoints.json", rollout.cfg.HashiCorpInitializationTransition.Endpoints),
			"--hashicorp-initialization-admin-config="+adminPath)
	}
	args = append(args,
		"--destination-engine="+string(rollout.cfg.Destination.Engine),
		"--destination-version="+itoa(rollout.cfg.Destination.Version),
		"--timeout="+rollout.cfg.OperationTimeout.String(),
		"--started-rollback-runtime="+runtimePath,
		"--started-rollback-operation="+operationPath,
		"--started-rollback-checkpoint="+checkpointPath,
	)
	if rollout.cfg.HashiCorpStartedRollbackPlanPath != "" {
		args = append(args,
			"--hashicorp-started-rollback-plan="+rollout.cfg.HashiCorpStartedRollbackPlanPath,
			"--hashicorp-membership-plan="+rollout.cfg.HashiCorpMembershipPlanPath)
	}
	if len(rollout.cfg.HashiCorpTargetRuntimeConfigPaths) != 0 {
		args = append(args, "--hashicorp-target-runtime-configs="+mustStartedRollbackMap(t, root, "started-rollback-target-runtime-configs.json", rollout.cfg.HashiCorpTargetRuntimeConfigPaths))
	}
	if rollout.cfg.HashiCorpTargetRuntimeConfigsRequired {
		args = append(args, "--hashicorp-target-runtime-configs-required=true")
	}
	return args
}

func mustStartedRollbackMap(t *testing.T, root, name string, value map[string]string) string {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, name)
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func writeStartedRollbackJSON(t *testing.T, path string, value any) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func itoa(value uint32) string {
	return fmt.Sprintf("%d", value)
}
