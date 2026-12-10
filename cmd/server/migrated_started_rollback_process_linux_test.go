//go:build linux

package server

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

// runMetaMigratedStartedRollbackLifecycle derives the exact effective target
// from the immutable three-member migrated target and the live revision-1
// membership plan, then drives the real started-rollback product stages over
// the running AddVoter result. The plan artifact is the only place that widens
// the rollback member set; hashicorp-target.json on the three original roots
// stays byte-identical at three members.
//
// The scope is same-host loopback real product processes. The target stop is
// the real authenticated target-stop RPC (with two injected coordinator
// SIGKILL windows inside the full lifecycle), and the Data plane is the real
// RF3 process set. This is not cross-host, power-loss, operator/Kubernetes or
// formal performance evidence.
func newMetaMigratedStartedRollbackRollout(t *testing.T, root, sourceAuthorityDirectory, nativePath, imageDirectory, membershipPath, receiptPath string,
	manifest cm.AuthorityMigrationManifest, target cm.HashiCorpTargetManifest, roots, states, runtimeConfigPaths map[string]string,
	identity cluster.Config) *metaInitializationTransitionRollout {
	t.Helper()
	targetPath := filepath.Join(root, "rollout-target-manifest.json")
	if err := cm.PublishHashiCorpTargetManifest(targetPath, target); err != nil {
		t.Fatal(err)
	}
	quarantines := make(map[string]string, len(roots))
	for id := range roots {
		quarantines[id] = filepath.Join(root, "rollout-root-quarantine", id)
	}
	r := &metaInitializationTransitionRollout{roots: roots, states: states, productBinary: os.Getenv("CPFS_META_ROLLOUT_PRODUCT_BINARY")}
	if r.productBinary == "" {
		t.Fatal("four-member started rollback requires CPFS_META_ROLLOUT_PRODUCT_BINARY")
	}
	info, err := os.Stat(r.productBinary)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
		t.Fatalf("CPFS_META_ROLLOUT_PRODUCT_BINARY must be a regular executable product ELF: %v", err)
	}
	r.cfg = clusterruntime.MigrationRolloutConfig{
		AuthorityService: "meta", StatePath: filepath.Join(root, "rollout-state.json"),
		StartedRollbackRuntime:   true,
		AuthoritySourceDirectory: sourceAuthorityDirectory,
		NativeManifestPath:       nativePath, NativeDestinationDirectory: filepath.Join(root, "rollout-native-prepared"),
		NativeQuarantineDirectory:   filepath.Join(root, "rollout-native-quarantine"),
		MetaQuiesceEvidencePath:     filepath.Join(root, "rollout-meta-quiesce.json"),
		NativeDrainEvidencePath:     filepath.Join(root, "rollout-native-drain.json"),
		HashiCorpTargetManifestPath: targetPath, HashiCorpTargetInventoryPath: filepath.Join(root, "completed-inventory.json"),
		HashiCorpTargetRollbackInventoryPath:     filepath.Join(root, "completed-inventory.json.rollback"),
		HashiCorpConversionReceiptPath:           receiptPath,
		HashiCorpFirstStartRestoreBundlePath:     filepath.Join(root, "restore-bundle.json"),
		HashiCorpFirstStartSeedInventoryPath:     filepath.Join(root, "seed-inventory.json"),
		HashiCorpFirstStartServingHold:           true,
		HashiCorpFirstStartServingHistory:        true,
		HashiCorpTargetStateDirectories:          states,
		HashiCorpAuthorityDestinationDirectories: roots,
		HashiCorpAuthorityQuarantineDirectories:  quarantines,
		HashiCorpTargetRuntimeConfigPaths:        runtimeConfigPaths,
		HashiCorpTargetRuntimeConfigsRequired:    len(runtimeConfigPaths) != 0,
		HashiCorpSourceMembershipEvidencePath:    membershipPath,
		HashiCorpTargetQuarantineDirectory:       filepath.Join(root, "rollout-target-quarantine"),
		Destination:                              manifest.Destination,
		OperationTimeout:                         2 * time.Minute,
	}
	r.adminConfig = cluster.Config{Version: cluster.ProtocolVersion, Role: "admin", ClusterID: identity.ClusterID, Incarnation: identity.Incarnation,
		AuthEpoch: identity.AuthEpoch, MetaNodeID: identity.MetaNodeID, MetaServer: identity.MetaServer, Namespaces: identity.Namespaces,
		AccessKeyID: "admin-ak", SecretAccessKey: identity.Identities["admin-ak"].SecretAccessKey}
	return r
}

// startedRollbackStateFixture mirrors the exact JSON shape of the product's
// durable migration-rollout state so this process fixture can record the
// already completed migration. Every identity and digest is loaded from the
// real migration artifacts; the product revalidates all of them before use.
type startedRollbackStateFixture struct {
	HashiCorpInitializationTransition        *clusterruntime.MigrationHashiCorpInitializationTransitionState `json:"hashicorp_initialization_transition,omitempty"`
	AuthorityService                         string                                                          `json:"authority_service,omitempty"`
	Format                                   string                                                          `json:"format"`
	FormatVersion                            uint32                                                          `json:"format_version"`
	MigrationID                              string                                                          `json:"migration_id"`
	Phase                                    string                                                          `json:"phase"`
	AuthorityMigrationID                     string                                                          `json:"authority_migration_id"`
	NativeMigrationID                        string                                                          `json:"native_migration_id"`
	HashiCorpTargetID                        string                                                          `json:"hashicorp_target_id,omitempty"`
	HashiCorpTargetDigest                    string                                                          `json:"hashicorp_target_digest,omitempty"`
	HashiCorpSourceDigest                    string                                                          `json:"hashicorp_source_digest,omitempty"`
	HashiCorpSourceCaptureSHA256             string                                                          `json:"hashicorp_source_capture_sha256,omitempty"`
	HashiCorpPreStartPlanPath                string                                                          `json:"hashicorp_pre_start_plan_path,omitempty"`
	HashiCorpPreStartCheckpointPath          string                                                          `json:"hashicorp_pre_start_checkpoint_path,omitempty"`
	HashiCorpPreStartPlanSHA256              string                                                          `json:"hashicorp_pre_start_plan_sha256,omitempty"`
	HashiCorpMaterializationCheckpointPath   string                                                          `json:"hashicorp_materialization_checkpoint_path,omitempty"`
	HashiCorpMaterializationCheckpointSHA256 string                                                          `json:"hashicorp_materialization_checkpoint_sha256,omitempty"`
	HashiCorpTargetTransferStarted           bool                                                            `json:"hashicorp_target_transfer_started,omitempty"`
	HashiCorpConversionReceiptRequired       bool                                                            `json:"hashicorp_conversion_receipt_required,omitempty"`
	HashiCorpConversionReceiptSHA256         string                                                          `json:"hashicorp_conversion_receipt_sha256,omitempty"`
	HashiCorpFirstStartBundleSHA256          string                                                          `json:"hashicorp_first_start_bundle_sha256,omitempty"`
	HashiCorpFirstStartSeedSHA256            string                                                          `json:"hashicorp_first_start_seed_sha256,omitempty"`
	HashiCorpFirstStartServingHold           bool                                                            `json:"hashicorp_first_start_serving_hold,omitempty"`
	HashiCorpFirstStartServingHistory        bool                                                            `json:"hashicorp_first_start_serving_history,omitempty"`
	HashiCorpAuthorityDestinationSHA256      string                                                          `json:"hashicorp_authority_destination_sha256,omitempty"`
	HashiCorpAuthorityQuarantineSHA256       string                                                          `json:"hashicorp_authority_quarantine_sha256,omitempty"`
	HashiCorpTargetRuntimeConfigSHA256       string                                                          `json:"hashicorp_target_runtime_config_sha256,omitempty"`
	HashiCorpTargetRuntimeConfigsRequired    bool                                                            `json:"hashicorp_target_runtime_configs_required,omitempty"`
	StartAttempted                           bool                                                            `json:"start_attempted,omitempty"`
	RollbackOriginPhase                      string                                                          `json:"rollback_origin_phase,omitempty"`
	StartedRollbackIntent                    *clusterruntime.MigrationStartedRollbackIntent                  `json:"started_rollback_intent,omitempty"`
	Destination                              cm.MigrationEngine                                              `json:"destination"`
	Proof                                    clusterruntime.MigrationTargetProof                             `json:"proof,omitempty"`
	ProofSHA256                              string                                                          `json:"proof_sha256,omitempty"`
	UpdatedAt                                string                                                          `json:"updated_at"`
}

func writeMetaMigratedStartedRollbackState(t *testing.T, rollout *metaInitializationTransitionRollout,
	source cm.HashiCorpTargetManifest, fence cm.MigrationFence) {
	t.Helper()
	bundle, err := cm.LoadHashiCorpFirstStartRestoreBundle(rollout.cfg.HashiCorpFirstStartRestoreBundlePath)
	if err != nil {
		t.Fatalf("load real first-start restore bundle: %v", err)
	}
	bundleRaw, err := cm.MarshalHashiCorpFirstStartRestoreBundle(bundle)
	if err != nil {
		t.Fatal(err)
	}
	bundleSum := sha256.Sum256(bundleRaw)
	seed, err := cm.LoadHashiCorpAuthoritySeedInventory(rollout.cfg.HashiCorpFirstStartSeedInventoryPath, source)
	if err != nil {
		t.Fatalf("load real first-start seed inventory: %v", err)
	}
	seedSHA, err := cm.HashiCorpAuthoritySeedInventorySHA256(source, seed)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := cm.LoadAuthorityConversionReceipt(rollout.cfg.HashiCorpConversionReceiptPath)
	if err != nil {
		t.Fatalf("load real conversion receipt: %v", err)
	}
	receiptSHA, err := cm.AuthorityConversionReceiptSHA256(receipt)
	if err != nil {
		t.Fatal(err)
	}
	destinationSHA, err := metaMigratedStartedRollbackMapSHA256(rollout.cfg.HashiCorpAuthorityDestinationDirectories)
	if err != nil {
		t.Fatal(err)
	}
	quarantineSHA, err := metaMigratedStartedRollbackMapSHA256(rollout.cfg.HashiCorpAuthorityQuarantineDirectories)
	if err != nil {
		t.Fatal(err)
	}
	runtimeConfigSHA := ""
	if len(rollout.cfg.HashiCorpTargetRuntimeConfigPaths) != 0 {
		runtimeConfigSHA, err = metaMigratedStartedRollbackMapSHA256(rollout.cfg.HashiCorpTargetRuntimeConfigPaths)
		if err != nil {
			t.Fatal(err)
		}
	}
	formatVersion := uint32(7)
	if runtimeConfigSHA != "" {
		formatVersion = 12
	}
	state := startedRollbackStateFixture{
		AuthorityService: "meta", Format: "compactfs-migration-rollout", FormatVersion: formatVersion,
		MigrationID: fence.MigrationID, Phase: "target_confirming",
		AuthorityMigrationID: fence.AuthorityMigrationID, NativeMigrationID: fence.NativeMigrationID,
		HashiCorpTargetID: source.MigrationID, HashiCorpTargetDigest: source.TargetDigest,
		HashiCorpConversionReceiptRequired: true, HashiCorpConversionReceiptSHA256: receiptSHA,
		HashiCorpFirstStartBundleSHA256: hex.EncodeToString(bundleSum[:]), HashiCorpFirstStartSeedSHA256: seedSHA,
		HashiCorpFirstStartServingHold: true, HashiCorpFirstStartServingHistory: true,
		HashiCorpAuthorityDestinationSHA256: destinationSHA, HashiCorpAuthorityQuarantineSHA256: quarantineSHA,
		HashiCorpTargetRuntimeConfigSHA256: runtimeConfigSHA, HashiCorpTargetRuntimeConfigsRequired: rollout.cfg.HashiCorpTargetRuntimeConfigsRequired,
		StartAttempted: true, Destination: rollout.cfg.Destination, UpdatedAt: time.Now().UTC().Format(time.RFC3339),
	}
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(rollout.cfg.StatePath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func metaMigratedStartedRollbackMapSHA256(directories map[string]string) (string, error) {
	raw, err := json.Marshal(directories)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func runMetaMigratedStartedRollbackLifecycle(t *testing.T, root string, rollout *metaInitializationTransitionRollout,
	nodes []*metaFirstStartServingProcess, specs []metaFirstStartServingSpec,
	dataNodes []*metaFirstStartServingProcess, dataSpecs []metaFirstStartServingSpec,
	ids []string, roots map[string]string, identity cluster.Config, leader int, leaderStatus cm.Status,
	httpClient *http.Client, fence cm.MigrationFence, membershipPlanPath string) {
	t.Helper()
	if rollout == nil || rollout.productBinary == "" {
		t.Fatal("started rollback with plan-added members requires the product ELF lane")
	}
	if len(ids) <= 3 || len(nodes) != len(ids) || len(specs) != len(ids) || len(dataNodes) == 0 {
		t.Fatalf("plan-widened started rollback fixture mismatch: ids=%d nodes=%d specs=%d data=%d", len(ids), len(nodes), len(specs), len(dataNodes))
	}
	if leader < 0 || leader >= len(nodes) {
		t.Fatalf("started rollback leader index %d is invalid", leader)
	}
	source, err := cm.LoadHashiCorpTargetManifest(rollout.cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatalf("load immutable migrated target: %v", err)
	}
	if source.FormatVersion != 1 || len(source.Members) != 3 {
		t.Fatalf("plan-widened rollback must start from the immutable three-member target: %+v", source)
	}
	plan, err := hashicorpraft.LoadMembershipPlanFile(membershipPlanPath)
	if err != nil || plan == nil {
		t.Fatalf("load live membership plan: %v", err)
	}
	if plan.Revision != 1 || len(plan.Members) != len(ids) {
		t.Fatalf("plan-widened rollback requires a revision-1 live plan for all %d processes: %+v", len(ids), plan)
	}
	// The migrated process fixture performs the real first-start migration
	// outside the legacy Step/Start coordinator, so its rollout state file did
	// not exist. Materialize the exact durable state that the real migration
	// artifacts prove: immutable target identity, live fence identity,
	// conversion receipt, restore bundle and seed inventory. The product
	// validates every one of those digests again before the first started
	// rollback action; this is fixture bookkeeping for an already completed
	// real product migration, not a fabricated native/bootstrap state.
	writeMetaMigratedStartedRollbackState(t, rollout, source, fence)
	destinations := make(map[string]string, len(ids))
	quarantines := make(map[string]string, len(ids))
	states := make(map[string]string, len(ids))
	for _, id := range ids {
		destination := roots[id]
		if destination == "" {
			destination = filepath.Join(root, id, "authority")
		}
		destinations[id] = destination
		quarantines[id] = filepath.Join(root, "started-rollback-quarantine", id)
		states[id] = filepath.Join(destination, cm.HashiCorpStateDirectoryName)
	}
	planPath := filepath.Join(root, "started-rollback-plan.json")
	value, err := clusterruntime.BuildHashiCorpStartedRollbackPlan(source, *plan, destinations, quarantines, states, time.Now().UTC())
	if err != nil {
		t.Fatalf("derive plan-widened started-rollback plan: %v", err)
	}
	if value.Target.FormatVersion != 2 || len(value.Target.Members) != len(ids) || value.SourceTargetDigest != source.TargetDigest ||
		value.Target.MembershipPlanRevision != plan.Revision || value.Target.MembershipPlanDigest != plan.Digest {
		t.Fatalf("derived plan-widened rollback target lost its immutable/plan binding: %+v", value.Target)
	}
	if err := clusterruntime.PublishHashiCorpStartedRollbackPlan(planPath, value); err != nil {
		t.Fatalf("publish plan-widened started-rollback plan: %v", err)
	}
	planSHA, err := clusterruntime.HashiCorpStartedRollbackPlanSHA256(value)
	if err != nil {
		t.Fatal(err)
	}
	rollout.cfg.HashiCorpStartedRollbackPlanPath = planPath
	rollout.cfg.HashiCorpMembershipPlanPath = membershipPlanPath

	endpoints := make(map[string]string, len(ids))
	for i, id := range ids {
		endpoints[id] = specs[i].Advertise
	}
	// A successful Files write is the observable proof that the leader has
	// opened its namespace services and activated its owner-drain generation.
	// The prepare boundary intentionally begins the fence from that serving
	// generation, so synchronize on a real write/read instead of inferring
	// readiness from the Authority status alone. This file is pre-cut data
	// that the post-closed serving check can read back after rollback.
	addresses := make([]string, 0, len(ids))
	for _, id := range ids {
		addresses = append(addresses, strings.TrimPrefix(endpoints[id], "http://"))
	}
	clientIdentity := identity
	clientIdentity.AccessKeyID, clientIdentity.SecretAccessKey = "client", identity.Identities["client"].SecretAccessKey
	preCutClient := dialMetaFilesClient(t, t.Context(), addresses, httpClient, clientIdentity)
	preCutPayload := metaRestartPayload("started rollback pre-cut payload", 24<<10)
	writeMetaRestartFile(t, t.Context(), preCutClient, "started-rollback-pre-cut.bin", preCutPayload)
	// The client may route the first write through any serving endpoint; the
	// prepare uses the elected leader. Verify the leader itself answers a
	// Files read before beginning the owner barrier.
	readMetaRestartFile(t, t.Context(), preCutClient, "started-rollback-pre-cut.bin", preCutPayload)
	if err := preCutClient.Close(); err != nil {
		t.Fatalf("close plan-widened started-rollback pre-cut client: %v", err)
	}
	runMetaStartedRollbackOperatorSnapshot(t, root, httpClient, nodes, specs, rollout)
	runMetaStartedRollbackPrepareOwnerProduct(t, httpClient, root, rollout, ids[leader], specs[leader].Advertise, identity, value.Target, endpoints)
	runMetaStartedRollbackFullLifecycle(t, root, rollout, nodes, dataNodes, specs, dataSpecs, ids,
		destinations, states, value.Target, identity, ids[leader], specs[leader].Advertise, httpClient, metaFirstStartPostClosedReads(), false)

	fullLifecyclePath := filepath.Join(root, "started-rollback-full-lifecycle.json")
	fullLifecycleRaw, err := os.ReadFile(fullLifecyclePath)
	if err != nil {
		t.Fatalf("read retained plan-widened started-rollback record: %v", err)
	}
	evidence := struct {
		Version                     int             `json:"version"`
		Kind                        string          `json:"kind"`
		SameHostLoopback            bool            `json:"same_host_loopback"`
		CrossHost                   bool            `json:"cross_host"`
		PowerLoss                   bool            `json:"power_loss"`
		FormalPerformance           bool            `json:"formal_performance"`
		SourceTargetManifestMembers int             `json:"source_target_manifest_members"`
		SourceTargetDigest          string          `json:"source_target_digest"`
		EffectiveTargetFormat       uint32          `json:"effective_target_format_version"`
		EffectiveTargetMembers      []string        `json:"effective_target_members"`
		EffectiveTargetDigest       string          `json:"effective_target_digest"`
		MembershipPlanRevision      uint64          `json:"membership_plan_revision"`
		MembershipPlanDigest        string          `json:"membership_plan_digest"`
		StartedRollbackPlanSHA256   string          `json:"started_rollback_plan_sha256"`
		Leader                      string          `json:"leader"`
		LeaderTerm                  uint64          `json:"leader_term"`
		FullLifecycleRecord         json.RawMessage `json:"full_lifecycle_record"`
	}{1, "meta-migrated-hashicorp-plan-widened-started-rollback", true, false, false, false,
		len(source.Members), source.TargetDigest, value.Target.FormatVersion, value.MemberIDs(), value.Target.TargetDigest,
		plan.Revision, plan.Digest, planSHA, ids[leader], leaderStatus.Term, json.RawMessage(fullLifecycleRaw)}
	raw, err := json.MarshalIndent(evidence, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	evidencePath := filepath.Join(root, "migrated-addvoter-started-rollback-evidence.json")
	if err := os.WriteFile(evidencePath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Logf("plan-widened started rollback closed over effective members=%v leader=%s term=%d plan=%s target=%s evidence=%s; same-host loopback only, not cross-host/power-loss",
		value.MemberIDs(), ids[leader], leaderStatus.Term, plan.Digest, value.Target.TargetDigest, evidencePath)
}
