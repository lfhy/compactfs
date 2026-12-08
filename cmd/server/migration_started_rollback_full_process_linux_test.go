//go:build linux

package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

const metaStartedRollbackFullEnv = "COMPACTFS_META_STARTED_ROLLBACK_FULL"

func metaStartedRollbackFullEnabled() bool {
	return os.Getenv(metaStartedRollbackFullEnv) == "1"
}

// runMetaStartedRollbackFullLifecycle continues the real product-ELF
// started-rollback lane after prepare: it publishes one exact target-stop
// intent per member, runs the product `started-rollback-target-proof` which
// stops every target through the authenticated RPC and records completions,
// copies the complete stopped Authority roots with the product
// `started-rollback-control`, starts three real control-only processes from
// those copies, runs the control-bound `started-rollback-quarantine`, then the
// control-bound `started-rollback-end` and requires the checkpoint to reach
// `closed`.
//
// The scope is same-host: targets and controls share loopback addresses, and
// the process stop is the real target-stop RPC rather than a parent EOF. It is
// not cross-host or power-loss evidence.
func runMetaStartedRollbackFullLifecycle(t *testing.T, root string, rollout *metaInitializationTransitionRollout,
	nodes, dataNodes []*metaFirstStartServingProcess, specs []metaFirstStartServingSpec, ids []string,
	roots, states map[string]string, target cm.HashiCorpTargetManifest, identity cluster.Config,
	leaderID, leaderEndpoint string, httpClient *http.Client) {
	t.Helper()
	if rollout == nil || rollout.productBinary == "" {
		t.Fatal("full started-rollback lifecycle requires the product ELF lane")
	}
	if len(nodes) != len(ids) || len(specs) != len(ids) || len(dataNodes) == 0 {
		t.Fatalf("full lifecycle fixture mismatch: nodes=%d specs=%d ids=%d data=%d", len(nodes), len(specs), len(ids), len(dataNodes))
	}
	adminPath := filepath.Join(root, "started-rollback-admin.json")
	runtimePath := filepath.Join(root, "started-rollback-runtime.json")
	operationPath := filepath.Join(root, "started-rollback-operation.json")
	checkpointPath := filepath.Join(root, "started-rollback-checkpoint.json")
	ownerProofPath := filepath.Join(root, "started-rollback-owner-proof.json")
	ownerEvidencePath := filepath.Join(root, "started-rollback-owner-evidence.json")
	targetProofPath := filepath.Join(root, "started-rollback-target-proof.json")
	operation, err := loadStartedRollbackOperation(operationPath)
	if err != nil {
		t.Fatalf("full lifecycle operation: %v", err)
	}
	checkpoint, err := clusterruntime.LoadMigrationStartedRollbackCheckpoint(checkpointPath)
	if err != nil || checkpoint.Stage != "owner_drained" {
		t.Fatalf("full lifecycle requires owner_drained checkpoint, got %+v err=%v", checkpoint, err)
	}
	adminRPC, err := loadStartedRollbackAdminRPC(adminPath)
	if err != nil {
		t.Fatalf("full lifecycle admin config: %v", err)
	}
	authority := clusterruntime.MigrationAuthorityOperationRPC{Endpoint: strings.TrimRight(leaderEndpoint, "/") + "/v1/control", RPC: adminRPC}
	liveBefore, err := authority.Status(t.Context())
	if err != nil {
		t.Fatalf("full lifecycle pre-stop Authority status: %v", err)
	}
	if liveBefore.Operation == nil || *liveBefore.Operation != operation || liveBefore.Fence == nil {
		t.Fatalf("full lifecycle pre-stop hold drift: fence=%+v operation=%+v", liveBefore.Fence, liveBefore.Operation)
	}
	// Capture a real pre-stop frontier digest from the live Authority cut.
	cutRaw, err := json.Marshal(liveBefore.Fence.Source)
	if err != nil {
		t.Fatal(err)
	}
	frontierSum := sha256.Sum256(cutRaw)
	frontier := hex.EncodeToString(frontierSum[:])
	targetIdentity := "meta-target"

	// Publish one canonical stop intent per exact target member and bind the
	// product stop supervisor to it. The hook scripts only observe the real
	// process exit; the RPC itself is what asks the target to stop.
	adminIdentity := identity.Identities["admin-ak"].Principal
	if adminIdentity == "" {
		t.Fatal("started-rollback admin identity has no principal")
	}
	intentDirectories := make(map[string]string, len(ids))
	completionDirectories := make(map[string]string, len(ids))
	members := make(map[string]startedRollbackMemberDescriptor, len(ids))
	for i, id := range ids {
		// The product target handler binds the stop route to the intent file at
		// the top of that member's own Authority root, so the operator-published
		// intent must live there too. The intent is a root-level protocol file
		// and is excluded from the hashicorp state inventory digest.
		intentDirectory := roots[id]
		completionDirectory := filepath.Join(root, "started-rollback-completions", id)
		if err := os.MkdirAll(completionDirectory, 0o700); err != nil {
			t.Fatal(err)
		}
		intent, err := cm.BuildHashiCorpTargetStopIntent(target, operation.MigrationID, operation.FenceSHA256, id, time.Now().UTC())
		if err != nil {
			t.Fatalf("build target stop intent for %s: %v", id, err)
		}
		if err := cm.PublishHashiCorpTargetStopIntent(intentDirectory, intent); err != nil {
			t.Fatalf("publish target stop intent for %s: %v", id, err)
		}
		intentSHA, err := cm.HashiCorpTargetStopIntentSHA256(intent)
		if err != nil {
			t.Fatal(err)
		}
		request, err := cm.NewHashiCorpTargetStopRequest(cm.HashiCorpTargetStopIntentPath(intentDirectory), intentSHA, id, adminIdentity)
		if err != nil {
			t.Fatalf("target stop request for %s: %v", id, err)
		}
		intentDirectories[id] = intentDirectory
		completionDirectories[id] = completionDirectory
		members[id] = startedRollbackMemberDescriptor{
			Endpoint:            "http://" + specs[i].Ports[0] + "/v1/control",
			AdminConfig:         adminPath,
			Request:             request,
			CompletionDirectory: completionDirectory,
			CancelCommand:       []string{"/usr/bin/sleep", "0.05"},
			// The five-second independent wait leaves a deterministic window
			// after every target publishes its stopped marker but before the
			// coordinator can publish target proof. The process is SIGKILLed
			// in that window and must resume from target-owned evidence.
			WaitCommand: []string{"/usr/bin/sleep", "5"},
		}
	}
	runtime := startedRollbackRuntimeDescriptor{
		Authority: startedRollbackAuthorityDescriptor{Endpoint: strings.TrimRight(leaderEndpoint, "/") + "/v1/control", AdminConfig: adminPath},
		Members:   members,
	}
	writeStartedRollbackJSON(t, runtimePath, runtime)

	// Record the live fenced inventory immediately before the stop. The
	// product proof later inspects the same roots after every process exited
	// and publishes its own aggregate; retaining both here lets the test show
	// whether a graceful target stop itself rewrites HashiCorp Raft bytes or
	// whether only serving writes move the digest.
	preStopInventory, err := cm.InspectHashiCorpTargetState(target, states, time.Now().UTC())
	if err != nil {
		t.Fatalf("pre-stop target inventory: %v", err)
	}
	preStopDigest, err := cm.HashiCorpTargetStateInventorySHA256(target, preStopInventory)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("pre-stop target inventory digest=%s", preStopDigest)

	base := startedRollbackProductBaseArgs(t, root, rollout, adminPath, runtimePath, operationPath, checkpointPath)
	common := []string{"server", "migration-rollout"}
	ownerArgs := []string{
		"--started-rollback-owner-proof=" + ownerProofPath,
		"--started-rollback-owner-evidence=" + ownerEvidencePath,
		"--started-rollback-owner-identity=" + leaderID,
		"--started-rollback-owner-incarnation=" + identity.Incarnation,
		"--started-rollback-target-proof=" + targetProofPath,
	}
	intentArgs := []string{
		"--started-rollback-completion-dirs=" + mustStartedRollbackMap(t, root, "started-rollback-completion-dirs.json", completionDirectories),
		"--started-rollback-intent-dirs=" + mustStartedRollbackMap(t, root, "started-rollback-intent-dirs.json", intentDirectories),
		"--started-rollback-target-identity=" + targetIdentity,
		"--started-rollback-pre-stop-frontier=" + frontier,
	}
	targetArgs := append(append(append(append([]string{}, common...), "started-rollback-target-proof"), base...), append(ownerArgs, intentArgs...)...)
	crashStartedRollbackTargetProofAfterTargetsStop(t, rollout.productBinary, root, "started-rollback-target-proof", targetArgs, nodes, targetProofPath, checkpointPath)
	runStartedRollbackProductCLI(t, rollout.productBinary, root, "started-rollback-target-proof", targetArgs, 120*time.Second)
	targetProof, err := clusterruntime.LoadMigrationStartedRollbackProof(targetProofPath)
	if err != nil {
		t.Fatalf("product target-proof artifact: %v", err)
	}
	stopped, err := clusterruntime.LoadMigrationStartedRollbackCheckpoint(checkpointPath)
	if err != nil || stopped.Stage != "target_stopped" || stopped.ProofSHA256 == "" {
		t.Fatalf("product target-proof checkpoint drift: %+v err=%v", stopped, err)
	}
	for i := range nodes {
		select {
		case <-nodes[i].done:
		case <-time.After(20 * time.Second):
			t.Fatalf("target %s did not exit after the accepted stop RPC", ids[i])
		}
	}
	for i := range dataNodes {
		dataNodes[i].stop(t)
	}
	t.Logf("real target-stop RPC stopped %d Meta targets; target proof inventory=%s", len(ids), targetProof.Target.PostStopInventorySHA256)

	// Capture the stopped-root bytes before any control copy or quarantine so
	// the test can prove the complete root survives the move.
	originalDigests := make(map[string]string, len(ids))
	controlRoots := make(map[string]string, len(ids))
	for _, id := range ids {
		originalDigests[id] = digestControlTree(t, roots[id])
		controlRoots[id] = filepath.Join(root, "started-rollback-control-copies", id, "authority")
	}
	controlManifestPath := filepath.Join(root, "started-rollback-control-manifest.json")
	controlArgs := []string{
		"--started-rollback-control-dirs=" + mustStartedRollbackMap(t, root, "started-rollback-control-dirs.json", controlRoots),
		"--started-rollback-control-manifest=" + controlManifestPath,
		"--started-rollback-completion-dirs=" + mustStartedRollbackMap(t, root, "started-rollback-control-completion-dirs.json", completionDirectories),
		"--started-rollback-intent-dirs=" + mustStartedRollbackMap(t, root, "started-rollback-control-intent-dirs.json", intentDirectories),
	}
	controlArgs = append(append(append(append([]string{}, common...), "started-rollback-control"), base...), append(ownerArgs, controlArgs...)...)
	runStartedRollbackProductCLI(t, rollout.productBinary, root, "started-rollback-control", controlArgs, 120*time.Second)
	controlManifest, err := clusterruntime.LoadMigrationStartedRollbackControlManifest(controlManifestPath)
	if err != nil {
		t.Fatalf("product control manifest: %v", err)
	}
	if controlManifest.FormatVersion != 2 || len(controlManifest.Members) != len(ids) {
		t.Fatalf("control manifest is not the v2 whole-root record: %+v", controlManifest)
	}
	for _, member := range controlManifest.Members {
		if member.ControlRoot != controlRoots[member.MemberID] || member.Destination != filepath.Join(member.ControlRoot, "hashicorp") {
			t.Fatalf("control manifest root binding drift for %s: %+v", member.MemberID, member)
		}
	}
	for _, id := range ids {
		if got := digestControlTree(t, roots[id]); got != originalDigests[id] {
			t.Fatalf("control copy changed the stopped original %s: %s != %s", id, got, originalDigests[id])
		}
		if got := digestControlTree(t, controlRoots[id]); got != originalDigests[id] {
			t.Fatalf("control copy for %s is not the complete stopped root: %s != %s", id, got, originalDigests[id])
		}
	}

	// Start the three control-only product processes from the copied roots on
	// the same loopback endpoints the stopped targets used. Only the Authority
	// control plane is opened; no metadata, Files or lease is available.
	emptyConfig := filepath.Join(root, "started-rollback-control-empty.toml")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "started-rollback-control-tmp")
	if err := os.MkdirAll(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	controlSpecs := make([]metaFirstStartServingSpec, len(ids))
	controlProcesses := make([]*metaRestartProcess, len(ids))
	for i, id := range ids {
		cfgRaw, err := json.Marshal(specs[i].Config)
		if err != nil {
			t.Fatal(err)
		}
		configPath := filepath.Join(root, "started-rollback-control-config-"+id+".json")
		if err := os.WriteFile(configPath, cfgRaw, 0o600); err != nil {
			t.Fatal(err)
		}
		// The control plane is a new process topology: it keeps the copied
		// member's Raft identity/address but must not reuse the stopped
		// target's serving HTTP endpoint, which the product rejects as an
		// ambiguous End target.
		controlHTTP := backupFreeAddress(t)
		controlAdvertise := "http://" + controlHTTP
		args := []string{
			"server", "meta", "-c", emptyConfig, "--cluster-config", configPath,
			"--listen", controlHTTP, "--advertise", controlAdvertise,
			"--authority-directory", controlRoots[id], "--authority-control-only", "--external-auth=false",
		}
		controlSpecs[i] = specs[i]
		controlSpecs[i].Ports = []string{controlHTTP, specs[i].Ports[1]}
		controlSpecs[i].Advertise = controlAdvertise
		controlProcesses[i] = startMetaRestartProcess(t, root, temp, "started-rollback-control-"+id, rollout.productBinary, args)
	}
	t.Cleanup(func() {
		for i := len(controlProcesses) - 1; i >= 0; i-- {
			if controlProcesses[i] != nil {
				controlProcesses[i].terminate(t)
			}
		}
	})
	controlLeader, controlStatuses := waitStartedRollbackRestartedControlLeader(t, httpClient, controlSpecs, ids)
	for id, status := range controlStatuses {
		if status.Active {
			t.Fatalf("control-only member %s became Active: %+v", id, status)
		}
	}
	t.Logf("three control-only processes elected %s term=%d from copied whole roots", ids[controlLeader], controlStatuses[ids[controlLeader]].Term)

	controlMembers := make(map[string]startedRollbackControlMemberDescriptor, len(ids))
	for _, id := range ids {
		i := indexOfStartedRollbackMember(ids, id)
		controlMembers[id] = startedRollbackControlMemberDescriptor{
			Endpoint:    "http://" + controlSpecs[i].Ports[0] + "/v1/control",
			AdminConfig: adminPath,
			Directory:   controlRoots[id],
		}
	}
	runtime.ControlMembers = controlMembers
	writeStartedRollbackJSON(t, runtimePath, runtime)

	quarantineArgs := append(append(append(append([]string{}, common...), "started-rollback-quarantine"), base...), append(ownerArgs, "--started-rollback-control-manifest="+controlManifestPath)...)
	runStartedRollbackProductCLI(t, rollout.productBinary, root, "started-rollback-quarantine", quarantineArgs, 120*time.Second)
	quarantined, err := clusterruntime.LoadMigrationStartedRollbackCheckpoint(checkpointPath)
	if err != nil || quarantined.Stage != "quarantine_partial" || len(quarantined.CompletedMemberIDs) != len(ids) {
		t.Fatalf("control-bound quarantine checkpoint drift: %+v err=%v", quarantined, err)
	}
	t.Logf("control-bound quarantine moved all %d stopped roots to their quarantine paths", len(ids))

	endArgs := append(append(append(append([]string{}, common...), "started-rollback-end"), base...), append(ownerArgs, "--started-rollback-control-manifest="+controlManifestPath)...)
	runStartedRollbackProductCLI(t, rollout.productBinary, root, "started-rollback-end", endArgs, 120*time.Second)
	final, err := clusterruntime.LoadMigrationStartedRollbackCheckpoint(checkpointPath)
	if err != nil || final.Stage != "closed" {
		t.Fatalf("control-bound End did not close the checkpoint: %+v err=%v", final, err)
	}
	for _, id := range ids {
		select {
		case <-controlProcesses[indexOfStartedRollbackMember(ids, id)].done:
		default:
			continue
		}
		t.Fatalf("control-only member %s exited before the exact End completed", id)
	}
	// Quarantine renames the complete stopped roots. Their bytes must remain
	// exactly those captured before the copy; only the path changes.
	for _, id := range ids {
		quarantinePath := rollout.cfg.HashiCorpAuthorityQuarantineDirectories[id]
		if _, err := os.Lstat(roots[id]); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("quarantine left the original stopped root %s in place: %v", id, err)
		}
		if got := digestControlTree(t, quarantinePath); got != originalDigests[id] {
			t.Fatalf("quarantine changed the stopped root bytes for %s: %s != %s", id, got, originalDigests[id])
		}
	}
	liveAfter, err := (clusterruntime.MigrationAuthorityOperationRPC{
		Endpoint: controlMembers[ids[controlLeader]].Endpoint,
		RPC:      adminRPC,
	}).Status(t.Context())
	if err != nil || liveAfter.Operation != nil {
		t.Fatalf("post-End control Authority still holds the operation: %+v err=%v", liveAfter.Operation, err)
	}
	record := map[string]any{
		"scope":                  "same-host real product ELF target-stop RPC -> target-proof -> whole-root control copies -> three control-only -> quarantine -> End -> closed",
		"product_binary":         rollout.productBinary,
		"operation":              operation,
		"target_identity":        targetIdentity,
		"pre_stop_frontier":      frontier,
		"target_proof_inventory": targetProof.Target.PostStopInventorySHA256,
		"control_manifest":       controlManifestPath,
		"control_leader":         ids[controlLeader],
		"control_term":           controlStatuses[ids[controlLeader]].Term,
		"checkpoint_stage":       final.Stage,
		"quarantine_digests":     originalDigests,
	}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "started-rollback-full-lifecycle.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Logf("full started-rollback lifecycle closed: leader=%s term=%d checkpoint=%s", ids[controlLeader], controlStatuses[ids[controlLeader]].Term, final.Stage)
}

// crashStartedRollbackTargetProofAfterTargetsStop runs the real target-proof
// product command, waits until every target process has published its durable
// stopped marker and exited, then SIGKILLs the coordinator before it can
// publish target proof. The process-local Authority Begin and target stop
// state must be rebuilt from the exact durable operation and stopped markers.
// This is a same-host process crash, not a power-loss qualification.
func crashStartedRollbackTargetProofAfterTargetsStop(t *testing.T, binary, root, action string, args []string,
	nodes []*metaFirstStartServingProcess, targetProofPath, checkpointPath string) {
	t.Helper()
	callContext, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	command := exec.CommandContext(callContext, binary, args...)
	command.Env = append(os.Environ(), "HOME="+filepath.Join(root, "home"), "GOMAXPROCS=2")
	var stdout, stderr bytes.Buffer
	command.Stdout, command.Stderr = &stdout, &stderr
	if err := command.Start(); err != nil {
		t.Fatalf("%s crash process start: %v", action, err)
	}
	for i, node := range nodes {
		select {
		case <-node.done:
		case <-time.After(20 * time.Second):
			_ = command.Process.Kill()
			_ = command.Wait()
			t.Fatalf("target %d did not stop before the crash boundary: stdout=%s stderr=%s", i, stdout.String(), stderr.String())
		}
	}
	if err := command.Process.Kill(); err != nil {
		t.Fatalf("%s finished before the crash boundary: %v; stdout=%s stderr=%s", action, err, stdout.String(), stderr.String())
	}
	waitErr := command.Wait()
	var exitErr *exec.ExitError
	if !errors.As(waitErr, &exitErr) {
		t.Fatalf("%s did not exit through the injected SIGKILL: %v; stdout=%s stderr=%s", action, waitErr, stdout.String(), stderr.String())
	}
	status, ok := exitErr.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("%s crash exit is not Signaled/SIGKILL: %v; stderr=%s", action, waitErr, stderr.String())
	}
	checkpoint, err := clusterruntime.LoadMigrationStartedRollbackCheckpoint(checkpointPath)
	if err != nil || checkpoint.Stage != "owner_drained" {
		t.Fatalf("crash advanced the checkpoint before target proof: %+v err=%v", checkpoint, err)
	}
	if _, err := os.Stat(targetProofPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("target proof was already published when the coordinator was killed: %v", err)
	}
	t.Logf("SIGKILL target-proof coordinator after all %d target-owned stopped markers; checkpoint remains owner_drained", len(nodes))
}

func indexOfStartedRollbackMember(ids []string, id string) int {
	for i, candidate := range ids {
		if candidate == id {
			return i
		}
	}
	panic("started rollback member not found: " + id)
}

// runStartedRollbackProductCLI invokes one real product stage and requires the
// exact action/exists response. It never rewrites stage inputs on failure.
func runStartedRollbackProductCLI(t *testing.T, binary, root, action string, args []string, timeout time.Duration) {
	t.Helper()
	callContext, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	command := exec.CommandContext(callContext, binary, args...)
	command.Env = append(os.Environ(), "HOME="+filepath.Join(root, "home"), "GOMAXPROCS=2")
	raw, err := command.Output()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			t.Fatalf("%s product CLI failed: %v; stderr=%s", action, err, exitErr.Stderr)
		}
		t.Fatalf("%s product CLI failed: %v", action, err)
	}
	var result struct {
		Action string `json:"action"`
		Exists bool   `json:"exists"`
	}
	if err := json.Unmarshal(raw, &result); err != nil || result.Action != action || !result.Exists {
		t.Fatalf("%s product CLI output drift: %s err=%v", action, raw, err)
	}
}
