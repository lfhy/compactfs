//go:build linux

package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

const metaStartedRollbackFullEnv = "COMPACTFS_META_STARTED_ROLLBACK_FULL"

// metaPostClosedRead names a file created before the rollback cut and the
// exact bytes that must survive the target stop, control-copy, End and
// post-closed full-Meta restart.
type metaPostClosedRead struct {
	Name    string
	Payload []byte
}

// metaFirstStartPostClosedReads are the baseline files the standard migrated
// target fixture writes before the cut and expects to read after recovery.
func metaFirstStartPostClosedReads() []metaPostClosedRead {
	return []metaPostClosedRead{
		{Name: "authorized-first-start.bin", Payload: metaRestartPayload("Meta actual first-start baseline", 8192)},
		{Name: "source-native-marker", Payload: metaRestartPayload("first-start reuses source lease range", 4096)},
	}
}

func metaStartedRollbackFullEnabled() bool {
	return os.Getenv(metaStartedRollbackFullEnv) == "1"
}

// runMetaStartedRollbackOperatorSnapshot captures the ordinary operator
// snapshot that precedes started rollback. It must run while Files is still
// serving: the rollback prepare deliberately installs the migration hold and
// retires the serving generation, which closes the generation-owned control
// RPC server. Taking the snapshot after prepare therefore races that expected
// retirement and can observe a transport EOF. HashiCorp snapshots include the
// live no-op/configuration indexes above the last Authority command, and every
// stopped control root must be able to open this exact inserted snapshot.
func runMetaStartedRollbackOperatorSnapshot(t *testing.T, root string, httpClient *http.Client,
	nodes []*metaFirstStartServingProcess, specs []metaFirstStartServingSpec, rollout *metaInitializationTransitionRollout) cm.SnapshotCreateResult {
	t.Helper()
	if rollout == nil || rollout.productBinary == "" || len(nodes) == 0 || len(nodes) != len(specs) {
		t.Fatalf("operator snapshot requires the real product ELF and matching process/spec sets: rollout=%t nodes=%d specs=%d", rollout != nil, len(nodes), len(specs))
	}
	adminPath := writeMetaStartedRollbackAdminConfig(t, root, rollout)
	// A product ELF Meta may restart internally while AddVoter/InstallSnapshot
	// completes. Rediscover the current active leader while the serving
	// generation is still published instead of reusing an older endpoint.
	snapshotLeader, _ := waitMetaFirstStartServingLeader(t, httpClient, nodes, 0, true, 0)
	snapshotTemp := filepath.Join(root, "tmp-started-rollback-snapshot")
	if err := os.MkdirAll(snapshotTemp, 0o700); err != nil {
		t.Fatal(err)
	}
	snapshotEmptyConfig := filepath.Join(root, "started-rollback-snapshot-empty.toml")
	if err := os.WriteFile(snapshotEmptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	result := runMetaRestartCLI(t, t.Context(), root, snapshotTemp, "started-rollback-snapshot", rollout.productBinary,
		"server", "snapshot", "create", "-c", snapshotEmptyConfig,
		"--cluster-config", adminPath, "--server", specs[snapshotLeader].Advertise, "--timeout", "1m")
	var snapshot cm.SnapshotCreateResult
	if err := json.Unmarshal(result.stdout, &snapshot); err != nil {
		t.Fatalf("decode started-rollback operator snapshot %q: %v", result.stdout, err)
	}
	if snapshot.Generation == 0 || snapshot.LastIncludedIndex == 0 || snapshot.LastIncludedTerm == 0 ||
		snapshot.Bytes <= 0 || len(snapshot.SHA256) != 64 || snapshot.Applied < snapshot.LastIncludedIndex {
		t.Fatalf("invalid started-rollback operator snapshot: %+v", snapshot)
	}
	if err := os.WriteFile(filepath.Join(root, "started-rollback-operator-snapshot.json"), result.stdout, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Logf("operator snapshot before started rollback: leader=%s generation=%d index=%d term=%d bytes=%d sha256=%s",
		specs[snapshotLeader].Label, snapshot.Generation, snapshot.LastIncludedIndex, snapshot.LastIncludedTerm, snapshot.Bytes, snapshot.SHA256)
	return snapshot
}

// runMetaStartedRollbackFullLifecycle continues the real product-ELF
// started-rollback lane after prepare: it publishes one exact target-stop
// intent per member and runs the product `started-rollback-target-proof`
// through three crash windows. First only one non-leader target can complete
// its stop (the remaining endpoints are held by test-owned listeners), and the
// coordinator is SIGKILLed with exactly one target-owned stopped marker on
// disk. The resumed coordinator must recover that member from its own marker
// without redialing it, then stop the members that never saw a request. It is
// SIGKILLed again once every marker exists but before any completion or
// target proof, so the third invocation rebuilds the completions, post-stop
// inventory and target proof offline from the durable stopped state. The run
// then copies the complete stopped Authority roots with the product
// `started-rollback-control`, starts the real control-only process for every
// copied root, runs the control-bound `started-rollback-quarantine`, then the
// control-bound `started-rollback-end` and requires the checkpoint to reach
// `closed`.
//
// The scope is same-host: targets and controls share loopback addresses, and
// the process stop is the real target-stop RPC rather than a parent EOF. It is
// not cross-host or power-loss evidence.
func runMetaStartedRollbackFullLifecycle(t *testing.T, root string, rollout *metaInitializationTransitionRollout,
	nodes, dataNodes []*metaFirstStartServingProcess, specs, dataSpecs []metaFirstStartServingSpec, ids []string,
	roots, states map[string]string, target cm.HashiCorpTargetManifest, identity cluster.Config,
	leaderID, leaderEndpoint string, httpClient *http.Client, preCutReads []metaPostClosedRead, controlAudit bool) {
	t.Helper()
	if rollout == nil || rollout.productBinary == "" {
		t.Fatal("full started-rollback lifecycle requires the product ELF lane")
	}
	if len(nodes) != len(ids) || len(specs) != len(ids) || len(dataNodes) == 0 {
		t.Fatalf("full lifecycle fixture mismatch: nodes=%d specs=%d ids=%d data=%d", len(nodes), len(specs), len(ids), len(dataNodes))
	}
	binding, err := metaStartedRollbackEffectiveTarget(t, rollout)
	if err != nil {
		t.Fatalf("full lifecycle effective target: %v", err)
	}
	if len(binding.Target.Members) != len(ids) {
		t.Fatalf("full lifecycle effective target has %d members, process set has %d", len(binding.Target.Members), len(ids))
	}
	target = binding.Target
	roots = binding.Destinations
	states = binding.States
	quarantines := binding.Quarantines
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
	// The started-rollback control flow never serves the original weighted
	// source again. Keep its fenced Authority bytes immutable across the whole
	// lifecycle so a later operator decision cannot be mistaken for an implicit
	// resume, and so post-cut target writes cannot be silently dropped.
	sourceAuthority := rollout.cfg.AuthoritySourceDirectory
	sourceDigestBefore := digestControlTree(t, sourceAuthority)
	sourceFenceBefore, err := cm.ReadMigrationFence(sourceAuthority, operation.MigrationID)
	if err != nil {
		t.Fatalf("weighted source fence baseline: %v", err)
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
	// product stop supervisor to external hooks that observe the owned target
	// pid/start time. The RPC itself asks the target to stop; the hooks never
	// synthesize the stop or accept a timer in place of process exit.
	adminIdentity := identity.Identities["admin-ak"].Principal
	if adminIdentity == "" {
		t.Fatal("started-rollback admin identity has no principal")
	}
	t.Setenv(startedRollbackTargetHookHelperEnv, "1")
	intentDirectories := make(map[string]string, len(ids))
	completionDirectories := make(map[string]string, len(ids))
	hookEvidencePaths := make(map[string]string, len(ids))
	cancelCommands := make(map[string][]string, len(ids))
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
		hookEvidenceDirectory := filepath.Join(root, "started-rollback-hooks")
		if err := os.MkdirAll(hookEvidenceDirectory, 0o700); err != nil {
			t.Fatal(err)
		}
		hookEvidencePath := filepath.Join(hookEvidenceDirectory, id+".jsonl")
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
		hookEvidencePaths[id] = hookEvidencePath
		markerPath := cm.HashiCorpTargetStopStoppedMarkerPath(intentDirectory)
		cancelCommand := startedRollbackTargetHookCommand(t, nodes[i], "cancel", markerPath, hookEvidencePath, 0)
		cancelCommands[id] = cancelCommand
		members[id] = startedRollbackMemberDescriptor{
			Endpoint:            "http://" + specs[i].Ports[0] + "/v1/control",
			AdminConfig:         adminPath,
			Request:             request,
			CompletionDirectory: completionDirectory,
			CancelCommand:       cancelCommand,
			// The helper first observes the exact owned target exit and its
			// target-owned stopped marker, then holds for five seconds. That
			// preserves the deterministic pre-proof crash window without
			// substituting a timer for process-exit evidence.
			WaitCommand: startedRollbackTargetHookCommand(t, nodes[i], "wait", markerPath, hookEvidencePath, 5*time.Second),
		}
	}
	runtime := startedRollbackRuntimeDescriptor{
		Authority: startedRollbackAuthorityDescriptor{Endpoint: strings.TrimRight(leaderEndpoint, "/") + "/v1/control", AdminConfig: adminPath},
		Members:   members,
	}
	// The first crash window leaves exactly one member able to complete its
	// stop. The other two endpoints point at test-owned listeners that accept
	// the authenticated dial and then never forward it, so those real targets
	// keep serving with no stop request, accepted marker or stopped marker.
	partialVictim, partialHeld := startedRollbackPartialStopTargets(t, httpClient, specs, ids, leaderEndpoint)
	hold := startStartedRollbackHoldEndpoints(t)
	for _, index := range partialHeld {
		descriptor := members[ids[index]]
		descriptor.Endpoint = "http://" + hold.address + "/v1/control"
		members[ids[index]] = descriptor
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
	// Window 1: one target stopped, the remaining held targets still serving.
	partialRun := startStartedRollbackProductCommand(t, rollout.productBinary, root, targetArgs)
	waitStartedRollbackNodeOrProductExit(t, nodes[partialVictim], partialRun, 20*time.Second, "partial-stop target "+ids[partialVictim])
	victimMarkerPath := cm.HashiCorpTargetStopStoppedMarkerPath(intentDirectories[ids[partialVictim]])
	waitStartedRollbackRegularFile(t, victimMarkerPath, 10*time.Second)
	victimMarkerSHA := startedRollbackFileSHA256(t, victimMarkerPath)
	waitStartedRollbackTargetHookEvidence(t, hookEvidencePaths[ids[partialVictim]], "cancel", 1, 10*time.Second)
	waitStartedRollbackTargetHookEvidence(t, hookEvidencePaths[ids[partialVictim]], "wait", 1, 10*time.Second)
	// A duplicate cancel after the target-owned marker exists must remain
	// idempotent. This exercises the external helper twice without sending a
	// second signal or manufacturing another stopped observation.
	if err := runStartedRollbackCancel(t.Context(), cancelCommands[ids[partialVictim]]); err != nil {
		t.Fatalf("duplicate cancel for already stopped target %s: %v", ids[partialVictim], err)
	}
	waitStartedRollbackTargetHookEvidence(t, hookEvidencePaths[ids[partialVictim]], "cancel", 2, 10*time.Second)
	victimHookEvidenceSHA := startedRollbackFileSHA256(t, hookEvidencePaths[ids[partialVictim]])
	for _, index := range partialHeld {
		nodes[index].assertAlive(t)
		if _, err := os.Lstat(cm.HashiCorpTargetStopStoppedMarkerPath(intentDirectories[ids[index]])); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("held target %s published a stopped marker while only one target stopped: %v", ids[index], err)
		}
	}
	assertStartedRollbackCompletionDirectoriesEmpty(t, ids, completionDirectories)
	killStartedRollbackProductCommand(t, partialRun, "partial stopped-target window")
	if crashed, err := clusterruntime.LoadMigrationStartedRollbackCheckpoint(checkpointPath); err != nil || crashed.Stage != "owner_drained" {
		t.Fatalf("partial stopped-target crash advanced the checkpoint: %+v err=%v", crashed, err)
	}
	if _, err := os.Stat(targetProofPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("target proof was published in the partial stopped-target window: %v", err)
	}
	t.Logf("SIGKILL with only target %s stopped (%d held targets still serving), checkpoint owner_drained", ids[partialVictim], len(partialHeld))

	// Window 2: the resumed coordinator must not redial the member that already
	// owns a stopped marker. Restore the two held endpoints and let their real
	// process-exit observers enter the post-observation hold before SIGKILL.
	hold.close()
	for _, index := range partialHeld {
		descriptor := members[ids[index]]
		descriptor.Endpoint = "http://" + specs[index].Ports[0] + "/v1/control"
		members[ids[index]] = descriptor
	}
	writeStartedRollbackJSON(t, runtimePath, runtime)
	resumeRun := startStartedRollbackProductCommand(t, rollout.productBinary, root, targetArgs)
	for _, index := range partialHeld {
		waitStartedRollbackNodeOrProductExit(t, nodes[index], resumeRun, 40*time.Second, "resumed stop target "+ids[index])
	}
	for _, id := range ids {
		waitStartedRollbackRegularFile(t, cm.HashiCorpTargetStopStoppedMarkerPath(intentDirectories[id]), 10*time.Second)
		waitStartedRollbackTargetHookEvidence(t, hookEvidencePaths[id], "cancel", 1, 10*time.Second)
		waitStartedRollbackTargetHookEvidence(t, hookEvidencePaths[id], "wait", 1, 10*time.Second)
	}
	if got := startedRollbackFileSHA256(t, hookEvidencePaths[ids[partialVictim]]); got != victimHookEvidenceSHA {
		t.Fatalf("resumed coordinator reran lifecycle hooks for already stopped target %s: %s != %s", ids[partialVictim], got, victimHookEvidenceSHA)
	}
	hookEvidenceHashes := make(map[string]string, len(ids))
	for _, id := range ids {
		hookEvidenceHashes[id] = startedRollbackFileSHA256(t, hookEvidencePaths[id])
	}
	killStartedRollbackProductCommand(t, resumeRun, "all-stopped pre-proof window")
	if crashed, err := clusterruntime.LoadMigrationStartedRollbackCheckpoint(checkpointPath); err != nil || crashed.Stage != "owner_drained" {
		t.Fatalf("all-stopped crash advanced the checkpoint before target proof: %+v err=%v", crashed, err)
	}
	if _, err := os.Stat(targetProofPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("target proof was published before the all-stopped SIGKILL: %v", err)
	}
	if got := startedRollbackFileSHA256(t, victimMarkerPath); got != victimMarkerSHA {
		t.Fatalf("the resumed coordinator rewrote the stopped marker of %s: %s != %s", ids[partialVictim], got, victimMarkerSHA)
	}
	t.Logf("resumed coordinator recovered %s from its own stopped marker and stopped the %d held targets; SIGKILL before target proof", ids[partialVictim], len(partialHeld))

	// Window 3: every target stopped and the Authority writer is gone, so the
	// product must rebuild completions, post-stop inventory and target proof
	// offline from the durable stopped state.
	runStartedRollbackProductCLI(t, rollout.productBinary, root, "started-rollback-target-proof", targetArgs, 120*time.Second)
	for _, id := range ids {
		if got := startedRollbackFileSHA256(t, hookEvidencePaths[id]); got != hookEvidenceHashes[id] {
			t.Fatalf("offline target proof reran lifecycle hooks for stopped target %s: %s != %s", id, got, hookEvidenceHashes[id])
		}
	}
	targetProof, err := clusterruntime.LoadMigrationStartedRollbackProof(targetProofPath)
	if err != nil {
		t.Fatalf("product target-proof artifact: %v", err)
	}
	stopped, err := clusterruntime.LoadMigrationStartedRollbackCheckpoint(checkpointPath)
	if err != nil || stopped.Stage != "target_stopped" || stopped.ProofSHA256 == "" {
		t.Fatalf("product target-proof checkpoint drift: %+v err=%v", stopped, err)
	}
	// A retry after the checkpoint has legitimately advanced to target_stopped
	// must recover the retained owner proof offline and be a true no-op: the
	// Authority writer is already gone, so any attempt to redial it would fail.
	ownerProofBefore := startedRollbackFileSHA256(t, ownerProofPath)
	ownerRerunArgs := append(append(append([]string{}, common...), "started-rollback-owner-proof"), base...)
	ownerRerunArgs = append(ownerRerunArgs, ownerArgs...)
	runStartedRollbackProductCLI(t, rollout.productBinary, root, "started-rollback-owner-proof", ownerRerunArgs, 120*time.Second)
	if got := startedRollbackFileSHA256(t, ownerProofPath); got != ownerProofBefore {
		t.Fatalf("owner-proof retry rewrote the retained artifact: %s != %s", got, ownerProofBefore)
	}
	if retried, err := clusterruntime.LoadMigrationStartedRollbackCheckpoint(checkpointPath); err != nil || retried.Stage != "target_stopped" || retried.ProofSHA256 != stopped.ProofSHA256 {
		t.Fatalf("owner-proof retry changed the target_stopped checkpoint: %+v err=%v", retried, err)
	}
	t.Logf("owner-proof retry after target_stopped was an offline no-op")
	for i := range nodes {
		select {
		case <-nodes[i].done:
		case <-time.After(20 * time.Second):
			t.Fatalf("target %s did not exit after the accepted stop RPC", ids[i])
		}
	}
	targetHookEvidence := make(map[string][]startedRollbackTargetHookEvidence, len(ids))
	allTargetHookEvidence := make([]startedRollbackTargetHookEvidence, 0, 2*len(ids))
	for i, id := range ids {
		records := loadStartedRollbackTargetHookEvidence(t, hookEvidencePaths[id])
		cancelCount, waitCount := 0, 0
		markerSHA := startedRollbackFileSHA256(t, cm.HashiCorpTargetStopStoppedMarkerPath(intentDirectories[id]))
		for _, record := range records {
			if record.TargetPID != nodes[i].processPID() || record.TargetStartTime == "" {
				t.Fatalf("target hook %s for %s lost owned pid/start-time binding: %+v", record.Mode, id, record)
			}
			switch record.Mode {
			case "cancel":
				cancelCount++
			case "wait":
				waitCount++
				if record.TargetObservation != "exited" || !record.MarkerPresent || record.MarkerExitStatus != 0 || record.StoppedMarkerSHA256 != markerSHA {
					t.Fatalf("wait helper for %s did not observe the clean exited target/marker: %+v", id, record)
				}
			default:
				t.Fatalf("unknown target hook mode for %s: %+v", id, record)
			}
		}
		if cancelCount < 1 || waitCount != 1 {
			t.Fatalf("target hook counts for %s: cancel=%d wait=%d", id, cancelCount, waitCount)
		}
		if id == ids[partialVictim] && cancelCount != 2 {
			t.Fatalf("already stopped target %s did not receive exactly one duplicate cancel: %d", id, cancelCount)
		}
		targetHookEvidence[id] = records
		allTargetHookEvidence = append(allTargetHookEvidence, records...)
	}
	assertStartedRollbackTargetHookProcessesExited(t, allTargetHookEvidence)
	t.Logf("external cancel/wait hooks observed all %d owned target exits; victim duplicate cancel stayed idempotent", len(ids))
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

	// Start one control-only product process per copied root on the same
	// loopback endpoints the stopped targets used. Only the Authority control
	// plane is opened; no metadata, Files or lease is available.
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
	controlStartArgs := make([][]string, len(ids))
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
		if controlAudit {
			args = append(args, "--audit-log", filepath.Join(root, id+".audit.jsonl"))
		}
		controlSpecs[i] = specs[i]
		controlSpecs[i].Ports = []string{controlHTTP, specs[i].Ports[1]}
		controlSpecs[i].Advertise = controlAdvertise
		controlStartArgs[i] = args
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
	t.Logf("%d control-only processes elected %s term=%d from copied whole roots", len(ids), ids[controlLeader], controlStatuses[ids[controlLeader]].Term)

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

	// Fail the active control leader between the durable quarantine checkpoint
	// and exact End. Five copied voters must elect a replacement before the
	// stopped member is restarted as a follower. End then runs against the
	// recovered six-member control topology, not the pre-crash leader process.
	oldControlLeader := controlLeader
	oldControlTerm := controlStatuses[ids[controlLeader]].Term
	controlProcesses[oldControlLeader].killNine(t)
	replacementDeadline := time.Now().Add(120 * time.Second)
	replacementLeader := -1
	replacementStatuses := map[string]cm.Status(nil)
	for time.Now().Before(replacementDeadline) {
		statuses := make(map[string]cm.Status, len(ids)-1)
		leaders := make([]int, 0, 1)
		for i, id := range ids {
			if i == oldControlLeader {
				continue
			}
			response, err := httpClient.Get(strings.TrimRight(controlSpecs[i].Advertise, "/") + "/replicaz")
			if err != nil {
				statuses = nil
				break
			}
			var status cm.Status
			decodeErr := json.NewDecoder(response.Body).Decode(&status)
			_ = response.Body.Close()
			if decodeErr != nil || response.StatusCode != http.StatusOK {
				statuses = nil
				break
			}
			statuses[id] = status
			if status.Role == cm.Leader {
				leaders = append(leaders, i)
			}
		}
		if len(statuses) == len(ids)-1 && len(leaders) == 1 && leaders[0] != oldControlLeader {
			replacementLeader = leaders[0]
			replacementStatuses = statuses
			break
		}
		select {
		case <-t.Context().Done():
			t.Fatal("control-only survivors did not elect a replacement after leader SIGKILL")
		case <-time.After(50 * time.Millisecond):
		}
	}
	if replacementLeader < 0 || replacementStatuses == nil {
		t.Fatal("control-only survivors did not elect a replacement before the deadline")
	}
	replacementTerm := replacementStatuses[ids[replacementLeader]].Term
	if replacementTerm <= oldControlTerm {
		t.Fatalf("control leader SIGKILL did not advance the term: old=%s term=%d replacement=%s term=%d",
			ids[oldControlLeader], oldControlTerm, ids[replacementLeader], replacementTerm)
	}
	stillQuarantined, err := clusterruntime.LoadMigrationStartedRollbackCheckpoint(checkpointPath)
	if err != nil || stillQuarantined.Stage != "quarantine_partial" || len(stillQuarantined.CompletedMemberIDs) != len(ids) {
		t.Fatalf("control leader failover changed the durable quarantine checkpoint: %+v err=%v", stillQuarantined, err)
	}
	controlProcesses[oldControlLeader] = startMetaRestartProcess(t, root, temp,
		"started-rollback-control-"+ids[oldControlLeader]+"-restart", rollout.productBinary, controlStartArgs[oldControlLeader])
	controlLeader, controlStatuses = waitStartedRollbackRestartedControlLeader(t, httpClient, controlSpecs, ids)
	if controlStatuses[ids[controlLeader]].Term <= oldControlTerm {
		t.Fatalf("restarted control topology regressed behind the killed leader term: old=%d current=%d",
			oldControlTerm, controlStatuses[ids[controlLeader]].Term)
	}
	if err := waitStartedRollbackControlAppliedCut(t, httpClient, controlSpecs, ids, controlLeader, controlStatuses); err != nil {
		t.Fatalf("restarted control topology did not converge after leader SIGKILL: %v", err)
	}
	controlLeaderFailover := map[string]any{
		"scope":                 "SIGKILL active control-only leader after quarantine_partial, require five-voter replacement and same-root follower restart before exact End",
		"old_leader":            ids[oldControlLeader],
		"old_term":              oldControlTerm,
		"replacement_leader":    ids[replacementLeader],
		"replacement_term":      replacementTerm,
		"final_leader":          ids[controlLeader],
		"final_term":            controlStatuses[ids[controlLeader]].Term,
		"checkpoint_after_kill": stillQuarantined.Stage,
		"completed_members":     len(stillQuarantined.CompletedMemberIDs),
	}
	failoverRaw, err := json.Marshal(controlLeaderFailover)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "started-rollback-control-leader-failover.json"), failoverRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Logf("SIGKILLed control leader %s term=%d after quarantine; %s elected term=%d, stopped root restarted, final leader=%s term=%d",
		ids[oldControlLeader], oldControlTerm, ids[replacementLeader], replacementTerm, ids[controlLeader], controlStatuses[ids[controlLeader]].Term)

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
		quarantinePath := quarantines[id]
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
	postClosed := runMetaStartedRollbackPostClosedServing(t, root, rollout.productBinary,
		specs, dataSpecs, ids, controlRoots, controlSpecs, controlProcesses, controlLeader,
		controlStatuses[ids[controlLeader]].Term, liveAfter.Status.Last, identity, operation, adminPath, adminRPC, httpClient, preCutReads)
	if got := digestControlTree(t, sourceAuthority); got != sourceDigestBefore {
		t.Fatalf("started-rollback changed the fenced weighted source authority: %s != %s", got, sourceDigestBefore)
	}
	sourceFence, err := cm.ReadMigrationFence(sourceAuthority, operation.MigrationID)
	if err != nil {
		t.Fatalf("weighted source lost its durable migration fence: %v", err)
	}
	if !reflect.DeepEqual(sourceFence.Source, sourceFenceBefore.Source) {
		t.Fatalf("weighted source fence drifted after started-rollback: before=%+v after=%+v", sourceFenceBefore.Source, sourceFence.Source)
	}
	t.Logf("weighted source authority stayed byte-identical and fenced at cut=%d (operation token retained=%t); serving resume remains an explicit operator decision", sourceFence.Source.Applied, sourceFence.OperationToken != "")
	var reverse map[string]any
	if metaStartedRollbackReverseEnabled() {
		reverse = runMetaStartedRollbackReverseLifecycle(t, root, rollout.productBinary, postClosed,
			ids, identity, adminPath, adminRPC, httpClient, preCutReads)
	}
	record := map[string]any{
		"scope":                    fmt.Sprintf("same-host real product ELF target-stop RPC -> target-proof -> whole-root control copies -> %d control-only -> quarantine -> End -> closed", len(ids)),
		"product_binary":           rollout.productBinary,
		"operation":                operation,
		"target_identity":          targetIdentity,
		"pre_stop_frontier":        frontier,
		"target_proof_inventory":   targetProof.Target.PostStopInventorySHA256,
		"target_hook_evidence":     targetHookEvidence,
		"target_hook_paths":        hookEvidencePaths,
		"control_manifest":         controlManifestPath,
		"control_leader":           ids[controlLeader],
		"control_term":             controlStatuses[ids[controlLeader]].Term,
		"control_leader_failover":  controlLeaderFailover,
		"checkpoint_stage":         final.Stage,
		"quarantine_digests":       originalDigests,
		"post_closed_serving":      postClosed.Record,
		"reverse_weighted_serving": reverse,
		"source_authority_digest":  sourceDigestBefore,
		"source_fence_retained":    true,
		"source_fence_cut":         sourceFence.Source.Applied,
		"source_operation_token":   sourceFence.OperationToken != "",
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

// metaStartedRollbackPostClosedProcesses keeps the real post-`closed` serving
// processes and their exact specs alive for a caller that continues the same
// lifecycle (for example the reverse HashiCorp-to-weighted conversion). The
// record remains the serializable evidence map.
type metaStartedRollbackPostClosedProcesses struct {
	Specs     []metaFirstStartServingSpec
	Nodes     []*metaFirstStartServingProcess
	DataSpecs []metaFirstStartServingSpec
	DataNodes []*metaFirstStartServingProcess
	Leader    int
	Status    cm.Status
	Record    map[string]any
}

// runMetaStartedRollbackPostClosedServing is the explicit post-`closed`
// recovery plan: stop the control-only copies, restart the verified complete
// control roots as full Meta processes, restart the same RF3 Data roots, clear
// the exact ended migration fence, and serve a read/new-write probe. It also
// proves the ended operation token is absent from the reactivated Authority.
func runMetaStartedRollbackPostClosedServing(t *testing.T, root, binary string,
	specs, dataSpecs []metaFirstStartServingSpec, ids []string, controlRoots map[string]string,
	controlSpecs []metaFirstStartServingSpec, controlProcesses []*metaRestartProcess,
	controlLeader int, controlTerm, endApplied uint64, identity cluster.Config, operation cm.MigrationOperation,
	adminPath string, adminRPC cluster.RPCClientConfig, httpClient *http.Client, preCutReads []metaPostClosedRead) *metaStartedRollbackPostClosedProcesses {
	t.Helper()
	if len(specs) != len(ids) || len(controlSpecs) != len(ids) || len(controlProcesses) != len(ids) || len(dataSpecs) == 0 {
		t.Fatalf("post-closed recovery fixture mismatch: specs=%d controlSpecs=%d controlProcesses=%d ids=%d data=%d",
			len(specs), len(controlSpecs), len(controlProcesses), len(ids), len(dataSpecs))
	}
	if endApplied == 0 {
		t.Fatal("post-closed recovery requires the durable post-End applied cut")
	}
	if len(preCutReads) == 0 {
		t.Fatal("post-closed recovery requires at least one pre-cut read")
	}
	for _, process := range controlProcesses {
		process.terminate(t)
	}
	for i := range ids {
		waitMetaRestartPortFree(t, controlSpecs[i].Ports[0], 10*time.Second)
		waitMetaRestartPortFree(t, controlSpecs[i].Ports[1], 10*time.Second)
	}
	emptyConfig := filepath.Join(root, "started-rollback-post-closed-empty.toml")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "started-rollback-post-closed-tmp")
	if err := os.MkdirAll(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	postSpecs := make([]metaFirstStartServingSpec, len(ids))
	postNodes := make([]*metaFirstStartServingProcess, len(ids))
	for i, id := range ids {
		post := specs[i]
		post.TargetStop = false
		post.AuthorityDirectory = controlRoots[id]
		post.Args = replaceStartedRollbackArg(post.Args, "--authority-directory", controlRoots[id])
		postSpecs[i] = post
		postNodes[i] = startMetaFirstStartServingRuntimeProcess(t, root, post)
	}
	heldLeader, heldStatus := waitMetaFirstStartServingLeader(t, httpClient, postNodes, endApplied, false, controlTerm)
	postEndStatus := clusterruntime.MigrationAuthorityOperationRPC{
		Endpoint: strings.TrimRight(postSpecs[heldLeader].Advertise, "/") + "/v1/control",
		RPC:      adminRPC,
	}
	var postEndResult cm.MigrationAdminResult
	var postEndErr error
	postEndDeadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(postEndDeadline) {
		postEndResult, postEndErr = postEndStatus.Status(t.Context())
		if postEndErr == nil && postEndResult.Operation == nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if postEndErr != nil || postEndResult.Operation != nil || postEndResult.Status.Last < endApplied {
		t.Fatalf("restarted full-Meta did not apply End cut %d before fence clear: status=%+v operation=%+v err=%v",
			endApplied, postEndResult.Status, postEndResult.Operation, postEndErr)
	}
	clear := runMetaRestartCLI(t, t.Context(), root, temp, "started-rollback-post-closed-fence-clear", binary,
		"server", "migration-fence", "clear", "-c", emptyConfig,
		"--cluster-config", adminPath, "--server", postSpecs[heldLeader].Advertise,
		"--migration-id", operation.MigrationID, "--timeout", "1m")
	var cleared cm.MigrationAdminResult
	if err := json.Unmarshal(clear.stdout, &cleared); err != nil || cleared.Fence != nil {
		t.Fatalf("post-closed fence clear output drift: %+v err=%v raw=%s", cleared, err, clear.stdout)
	}
	// Start Data only after the full Meta has cleared the exact ended fence.
	// Starting them before that makes their first registration attempt fail
	// against an inactive Authority and delays the next attempt by the
	// node-failover backoff. They must be running before the serving health
	// wait, because Meta activation opens Files only after Data registration.
	postDataNodes := make([]*metaFirstStartServingProcess, len(dataSpecs))
	for i, dataSpec := range dataSpecs {
		postDataNodes[i] = startMetaFirstStartServingRuntimeProcess(t, root, dataSpec)
	}
	leader, status := waitMetaFirstStartServingHealth(t, httpClient, postNodes, heldStatus.Last, controlTerm)
	for _, dataSpec := range dataSpecs {
		waitStartedRollbackHTTPHealth(t, httpClient, dataSpec.Advertise+"/healthz", 30*time.Second)
	}
	ended, err := (clusterruntime.MigrationAuthorityOperationRPC{
		Endpoint: strings.TrimRight(postSpecs[leader].Advertise, "/") + "/v1/control",
		RPC:      adminRPC,
	}).Status(t.Context())
	if err != nil || ended.Operation != nil || ended.Fence != nil {
		t.Fatalf("post-closed serving reuse of ended operation/fence: fence=%+v operation=%+v err=%v", ended.Fence, ended.Operation, err)
	}
	servingHTTP := &http.Client{Transport: metaRestartTransport(), Timeout: 5 * time.Second}
	defer servingHTTP.CloseIdleConnections()
	client, err := clusterfs.Dial(t.Context(), clusterfs.ClientConfig{
		Server: postSpecs[leader].Advertise, DataRoute: "direct", HTTPClient: servingHTTP,
		ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID,
		AccessKeyID: "client", SecretAccessKey: identity.Identities["client"].SecretAccessKey,
	})
	if err != nil {
		t.Fatalf("dial post-closed serving cluster: %v", err)
	}
	defer client.Close()
	for _, read := range preCutReads {
		if read.Name == "" || len(read.Payload) == 0 {
			t.Fatalf("invalid post-closed pre-cut read %+v", read)
		}
		readMetaRestartFileEventually(t, t.Context(), client, read.Name, read.Payload, 30*time.Second)
	}
	postRollback := metaRestartPayload("post-closed started rollback serving", 16384)
	writeMetaRestartFile(t, t.Context(), client, "post-closed-rollback.bin", postRollback)
	readMetaRestartFile(t, t.Context(), client, "post-closed-rollback.bin", postRollback)
	token := sha256.Sum256([]byte(operation.Token))
	preCutNames := make([]string, len(preCutReads))
	for i := range preCutReads {
		preCutNames[i] = preCutReads[i].Name
	}
	t.Logf("post-closed recovery served from control roots: leader=%s term=%d cut=%d; pre-cut reads and new write succeeded; ended token=%s absent",
		ids[leader], status.Term, status.Last, hex.EncodeToString(token[:]))
	result := &metaStartedRollbackPostClosedProcesses{
		Specs:     postSpecs,
		Nodes:     postNodes,
		DataSpecs: dataSpecs,
		DataNodes: postDataNodes,
		Leader:    leader,
		Status:    status,
	}
	result.Record = map[string]any{
		"scope":                        "same-host real product ELF control-root restart -> exact fence clear -> active serving -> pre-cut readback/new write -> ended-token absence",
		"leader":                       ids[leader],
		"term":                         status.Term,
		"applied":                      status.Last,
		"pre_cut_reads":                preCutNames,
		"new_write":                    "post-closed-rollback.bin",
		"ended_operation_token_sha256": hex.EncodeToString(token[:]),
		"fence_cleared":                true,
		"operation_absent":             true,
	}
	return result
}

// readMetaRestartFileEventually waits for Data registration and placement
// routing after a full-Meta restart. It retries the complete lookup/open/read
// path; a genuine data or metadata error is still fatal at the deadline.
func readMetaRestartFileEventually(t *testing.T, ctx context.Context, client *clusterfs.Client, name string, want []byte, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last string
	for {
		entry, lookupErr := client.Lookup(ctx, 1, name)
		if lookupErr != nil {
			last = "lookup: " + lookupErr.Error()
		} else {
			file, openErr := client.OpenData(ctx, entry.Inode)
			if openErr != nil {
				last = "open: " + openErr.Error()
			} else {
				got := make([]byte, len(want)+1)
				n, readErr := file.ReadAt(ctx, got, 0)
				closeErr := file.Close(ctx)
				if readErr == io.EOF && n == len(want) && bytes.Equal(got[:n], want) && closeErr == nil {
					return
				}
				last = fmt.Sprintf("read: n=%d want=%d err=%v equal=%t close=%v", n, len(want), readErr, bytes.Equal(got[:n], want), closeErr)
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("read %s did not become available within %s: %s", name, timeout, last)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func replaceStartedRollbackArg(args []string, name, value string) []string {
	result := append([]string(nil), args...)
	for i := 0; i+1 < len(result); i++ {
		if result[i] == name {
			result[i+1] = value
			return result
		}
	}
	panic("started-rollback argument not found: " + name)
}

func waitStartedRollbackHTTPHealth(t *testing.T, client *http.Client, endpoint string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last error
	for time.Now().Before(deadline) {
		response, err := client.Get(endpoint)
		if err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return
			}
			last = fmt.Errorf("HTTP %d", response.StatusCode)
		} else {
			last = err
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("post-closed endpoint %s did not become healthy within %s: %v", endpoint, timeout, last)
}

// startedRollbackProductRun is one running product ELF invocation whose
// stdout/stderr stay readable after an injected SIGKILL.
type startedRollbackProductRun struct {
	command *exec.Cmd
	stdout  bytes.Buffer
	stderr  bytes.Buffer
	done    chan struct{}
	waitErr error
}

func startStartedRollbackProductCommand(t *testing.T, binary, root string, args []string) *startedRollbackProductRun {
	t.Helper()
	command := exec.Command(binary, args...)
	command.Env = append(os.Environ(), "HOME="+filepath.Join(root, "home"), "GOMAXPROCS=2")
	run := &startedRollbackProductRun{command: command, done: make(chan struct{})}
	command.Stdout, command.Stderr = &run.stdout, &run.stderr
	if err := command.Start(); err != nil {
		t.Fatalf("started-rollback product start: %v", err)
	}
	go func() {
		run.waitErr = command.Wait()
		close(run.done)
	}()
	t.Cleanup(func() {
		select {
		case <-run.done:
			return
		default:
		}
		_ = run.command.Process.Kill()
		<-run.done
	})
	return run
}

// killStartedRollbackProductCommand injects a real SIGKILL and requires that
// the coordinator died from exactly that signal instead of finishing first.
func killStartedRollbackProductCommand(t *testing.T, run *startedRollbackProductRun, boundary string) {
	t.Helper()
	select {
	case <-run.done:
		t.Fatalf("%s: coordinator finished before the crash boundary: %v; stdout=%s stderr=%s", boundary, run.waitErr, run.stdout.String(), run.stderr.String())
	default:
	}
	if err := run.command.Process.Kill(); err != nil {
		t.Fatalf("%s: coordinator finished before the crash boundary: %v; stdout=%s stderr=%s", boundary, err, run.stdout.String(), run.stderr.String())
	}
	<-run.done
	waitErr := run.waitErr
	var exitErr *exec.ExitError
	if !errors.As(waitErr, &exitErr) {
		t.Fatalf("%s: coordinator did not exit through the injected SIGKILL: %v; stdout=%s stderr=%s", boundary, waitErr, run.stdout.String(), run.stderr.String())
	}
	status, ok := exitErr.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("%s: crash exit is not Signaled/SIGKILL: %v; stderr=%s", boundary, waitErr, run.stderr.String())
	}
}

// waitStartedRollbackNodeOrProductExit waits for a real target process to
// exit, but fails immediately with the coordinator's exact output if the
// product stage itself returned first. Without this cross-check a rejected
// target-stop RPC would only surface as a generic twenty-second timeout.
func waitStartedRollbackNodeOrProductExit(t *testing.T, node *metaFirstStartServingProcess, run *startedRollbackProductRun, timeout time.Duration, what string) {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case <-node.done:
			return
		case <-run.done:
			t.Fatalf("%s: product stage exited before the target stopped: %v; stdout=%s stderr=%s", what, run.waitErr, run.stdout.String(), run.stderr.String())
		case <-deadline:
			t.Fatalf("%s did not exit within %s; stdout=%s stderr=%s", what, timeout, run.stdout.String(), run.stderr.String())
		}
	}
}

// startedRollbackPartialStopTargets picks a non-leader member as the only
// target allowed to stop in the first window. The Authority endpoint must stay
// on the serving leader so the resumed coordinator still sees the live held
// operation instead of taking the offline path.
func startedRollbackPartialStopTargets(t *testing.T, client *http.Client,
	specs []metaFirstStartServingSpec, ids []string, leaderEndpoint string) (int, []int) {
	t.Helper()
	leader := -1
	for index := range specs {
		status, err := metaFirstStartServingStatus(client, specs[index].Advertise)
		if err != nil {
			t.Fatalf("partial-stop target %s status: %v", ids[index], err)
		}
		if status.Role != cm.Leader {
			continue
		}
		if leader >= 0 {
			t.Fatalf("partial-stop fixture observed two leaders: %s and %s", ids[leader], ids[index])
		}
		leader = index
	}
	if leader < 0 {
		t.Fatal("partial-stop fixture found no serving leader")
	}
	if specs[leader].Advertise != leaderEndpoint {
		t.Fatalf("started-rollback Authority endpoint %q is not the served leader %q", leaderEndpoint, specs[leader].Advertise)
	}
	victim := -1
	for index := range specs {
		if index != leader {
			victim = index
			break
		}
	}
	if victim < 0 {
		t.Fatal("partial-stop fixture requires a non-leader target")
	}
	held := make([]int, 0, len(specs)-1)
	for index := range specs {
		if index != victim {
			held = append(held, index)
		}
	}
	return victim, held
}

// startedRollbackHoldEndpoints accepts the authenticated target-stop dial and
// never forwards it, so a real target stays serving without any stop request.
// Closing it releases the killed coordinator's pending connections.
type startedRollbackHoldEndpoints struct {
	listener net.Listener
	address  string
	mu       sync.Mutex
	conns    []net.Conn
	closed   bool
}

func startStartedRollbackHoldEndpoints(t *testing.T) *startedRollbackHoldEndpoints {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hold := &startedRollbackHoldEndpoints{listener: listener, address: listener.Addr().String()}
	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			hold.mu.Lock()
			if hold.closed {
				hold.mu.Unlock()
				_ = conn.Close()
				continue
			}
			hold.conns = append(hold.conns, conn)
			hold.mu.Unlock()
		}
	}()
	t.Cleanup(hold.close)
	return hold
}

func (h *startedRollbackHoldEndpoints) close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	h.closed = true
	_ = h.listener.Close()
	for _, conn := range h.conns {
		_ = conn.Close()
	}
}

func waitStartedRollbackNodeExit(t *testing.T, node *metaFirstStartServingProcess, timeout time.Duration, what string) {
	t.Helper()
	select {
	case <-node.done:
	case <-time.After(timeout):
		t.Fatalf("%s did not exit within %s", what, timeout)
	}
}

func waitStartedRollbackRegularFile(t *testing.T, path string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		info, err := os.Lstat(path)
		if err == nil && info.Mode().IsRegular() {
			return
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("observe %s: %v", path, err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("durable file %s was not published within %s", path, timeout)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func startedRollbackFileSHA256(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func assertStartedRollbackCompletionDirectoriesEmpty(t *testing.T, ids []string, directories map[string]string) {
	t.Helper()
	for _, id := range ids {
		entries, err := os.ReadDir(directories[id])
		if err != nil {
			t.Fatalf("completion directory for %s: %v", id, err)
		}
		if len(entries) != 0 {
			t.Fatalf("completion evidence for %s exists before every target stopped: %v", id, entries)
		}
	}
}

func indexOfStartedRollbackMember(ids []string, id string) int {
	for i, candidate := range ids {
		if candidate == id {
			return i
		}
	}
	panic("started rollback member not found: " + id)
}

// metaStartedRollbackEffectiveTarget loads the exact effective target selected
// by the optional started-rollback plan. Without a plan this is the immutable
// three-member migrated target; with a plan it is the version-2 target
// re-derived from the byte-exact live membership plan.
func metaStartedRollbackEffectiveTarget(t *testing.T, rollout *metaInitializationTransitionRollout) (startedRollbackTargetBinding, error) {
	t.Helper()
	var binding startedRollbackTargetBinding
	source, err := cm.LoadHashiCorpTargetManifest(rollout.cfg.HashiCorpTargetManifestPath)
	if err != nil {
		return binding, err
	}
	binding.Target = source
	binding.Destinations = rollout.cfg.HashiCorpAuthorityDestinationDirectories
	binding.Quarantines = rollout.cfg.HashiCorpAuthorityQuarantineDirectories
	binding.States = rollout.cfg.HashiCorpTargetStateDirectories
	if rollout.cfg.HashiCorpStartedRollbackPlanPath == "" {
		return binding, nil
	}
	live, err := hashicorpraft.LoadMembershipPlanFile(rollout.cfg.HashiCorpMembershipPlanPath)
	if err != nil || live == nil {
		return binding, fmt.Errorf("load live membership plan: %v", err)
	}
	value, err := clusterruntime.LoadHashiCorpStartedRollbackPlan(rollout.cfg.HashiCorpStartedRollbackPlanPath, source, *live)
	if err != nil {
		return binding, err
	}
	binding.Target = value.Target
	binding.Plan = &value
	binding.Destinations = value.DestinationDirectories
	binding.Quarantines = value.QuarantineDirectories
	binding.States = value.StateDirectories
	return binding, nil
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
