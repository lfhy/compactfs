package clusterruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfiles "github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raft"
)

func migrationRolloutHelperCommand() []string {
	return []string{os.Args[0], "-test.run=^TestMigrationRolloutCommandHelper$"}
}

func writeMigrationTestEvidence(env, kind string) string {
	path := os.Getenv(env)
	if path == "" {
		return ""
	}
	version, _ := strconv.ParseUint(os.Getenv("CPFS_MIGRATION_DESTINATION_VERSION"), 10, 32)
	destination := clusterauthority.MigrationEngine{Engine: clusterauthority.EngineID(os.Getenv("CPFS_MIGRATION_DESTINATION_ENGINE")), Version: uint32(version)}
	parseUint := func(name string) uint64 {
		value, _ := strconv.ParseUint(os.Getenv(name), 10, 64)
		return value
	}
	source := clusterauthority.MigrationCut{
		Engine: clusterauthority.EngineID(os.Getenv("CPFS_MIGRATION_TEST_SOURCE_ENGINE")), EngineVersion: uint32(parseUint("CPFS_MIGRATION_TEST_SOURCE_ENGINE_VERSION")),
		ClusterID: os.Getenv("CPFS_MIGRATION_TEST_SOURCE_CLUSTER_ID"), NodeID: os.Getenv("CPFS_MIGRATION_TEST_SOURCE_NODE_ID"),
		Incarnation: os.Getenv("CPFS_MIGRATION_TEST_SOURCE_INCARNATION"), Epoch: parseUint("CPFS_MIGRATION_TEST_SOURCE_EPOCH"),
		Last: parseUint("CPFS_MIGRATION_TEST_SOURCE_LAST"), Committed: parseUint("CPFS_MIGRATION_TEST_SOURCE_COMMITTED"),
		Applied: parseUint("CPFS_MIGRATION_TEST_SOURCE_APPLIED"), HeadHash: os.Getenv("CPFS_MIGRATION_TEST_SOURCE_HEAD_HASH"),
	}
	var raw []byte
	if kind == migrationEvidenceKindNative {
		record := MigrationDrainEvidence{
			Format: migrationDrainEvidenceFormat, FormatVersion: migrationDrainEvidenceVersion,
			Kind: kind, Phase: os.Getenv("CPFS_MIGRATION_PHASE"),
			MigrationID: os.Getenv("CPFS_MIGRATION_ID"), AuthorityMigrationID: os.Getenv("CPFS_MIGRATION_AUTHORITY_ID"),
			NativeMigrationID: os.Getenv("CPFS_MIGRATION_NATIVE_ID"), Destination: destination, Drained: true,
			Payload: json.RawMessage(`{"source":"test-helper","drained":true}`),
		}
		raw, _ = json.Marshal(record)
	} else {
		fence := &clusterauthority.MigrationFence{
			Format: "compactfs-authority-migration-fence", FormatVersion: 1,
			MigrationID: os.Getenv("CPFS_MIGRATION_ID"), AuthorityMigrationID: os.Getenv("CPFS_MIGRATION_AUTHORITY_ID"),
			NativeMigrationID: os.Getenv("CPFS_MIGRATION_NATIVE_ID"), Destination: destination, Source: source,
		}
		result := clusterauthority.MigrationAdminResult{
			Status: clusterauthority.Status{ClusterID: source.ClusterID, NodeID: source.NodeID, Incarnation: source.Incarnation, Epoch: source.Epoch},
			Fence:  fence, ProofVersion: clusterauthority.MigrationProofVersion, Quiesced: true,
			QuiesceEvidence: migrationTestQuiesceEvidence(kind, source), StableCut: source,
			DomainApplied: map[string]uint64{"auth": 0},
		}
		evidence := MigrationFenceEvidence{
			Format: migrationFenceEvidenceFormat, FormatVersion: migrationFenceEvidenceVersion,
			Kind: kind, Phase: migrationRolloutPhaseFence,
			MigrationID: os.Getenv("CPFS_MIGRATION_ID"), AuthorityMigrationID: os.Getenv("CPFS_MIGRATION_AUTHORITY_ID"),
			NativeMigrationID: os.Getenv("CPFS_MIGRATION_NATIVE_ID"), Destination: destination, Response: result,
		}
		raw, _ = json.Marshal(evidence)
	}
	if err := os.WriteFile(path, raw, 0600); err != nil {
		os.Exit(92)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func migrationTestQuiesceEvidence(kind string, source clusterauthority.MigrationCut) json.RawMessage {
	var proof any
	if kind == migrationEvidenceKindMeta {
		proof = clusterfiles.QuiesceProof{
			Version: clusterfiles.QuiesceProofVersion, ClusterID: source.ClusterID, NodeID: "meta",
			Namespaces: []clusterfiles.QuiesceNamespaceProof{{NamespaceID: "default", MetadataInstance: "test-instance"}},
		}
	} else {
		proof = clusterauth.QuiesceProof{
			Version: clusterauth.QuiesceProofVersion, ClusterID: source.ClusterID, NodeID: clusterauth.NodeID,
			Epoch: source.Epoch, Incarnation: source.Incarnation,
		}
	}
	raw, _ := json.Marshal(proof)
	return raw
}

func TestMigrationRolloutCommandHelper(t *testing.T) {
	if os.Getenv("CPFS_MIGRATION_TEST_HELPER") != "1" {
		return
	}
	phase := os.Getenv("CPFS_MIGRATION_PHASE")
	if logPath := os.Getenv("CPFS_MIGRATION_TEST_LOG"); logPath != "" {
		file, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
		if err != nil {
			os.Exit(91)
		}
		_, _ = file.WriteString(phase + "\n")
		_ = file.Close()
	}
	if os.Getenv("CPFS_MIGRATION_TEST_FAIL_PHASE") == phase {
		os.Exit(23)
	}
	if phase == migrationRolloutPhaseFence && os.Getenv("CPFS_MIGRATION_TEST_MISSING_FENCE_EVIDENCE") != "1" {
		writeMigrationTestEvidence("CPFS_MIGRATION_META_QUIESCE_EVIDENCE_PATH", migrationEvidenceKindMeta)
		writeMigrationTestEvidence("CPFS_MIGRATION_AUTH_QUIESCE_EVIDENCE_PATH", migrationEvidenceKindAuth)
	}
	if phase == migrationRolloutPhaseTarget {
		version, _ := strconv.ParseUint(os.Getenv("CPFS_MIGRATION_DESTINATION_VERSION"), 10, 32)
		accepted, _ := strconv.ParseUint(os.Getenv("CPFS_MIGRATION_TEST_ACCEPTED_WRITES"), 10, 64)
		evidence := MigrationEvidenceDigests{
			MetaQuiesce: writeMigrationTestEvidence("CPFS_MIGRATION_META_QUIESCE_EVIDENCE_PATH", migrationEvidenceKindMeta),
			AuthQuiesce: writeMigrationTestEvidence("CPFS_MIGRATION_AUTH_QUIESCE_EVIDENCE_PATH", migrationEvidenceKindAuth),
			NativeDrain: writeMigrationTestEvidence("CPFS_MIGRATION_NATIVE_DRAIN_EVIDENCE_PATH", migrationEvidenceKindNative),
		}
		if os.Getenv("CPFS_MIGRATION_TEST_MISSING_EVIDENCE") == "1" {
			evidence = MigrationEvidenceDigests{}
		}
		var targetDirectories map[string]string
		if rawDirectories := os.Getenv("CPFS_MIGRATION_HASHICORP_TARGET_STATE_DIRECTORIES_JSON"); rawDirectories != "" {
			if err := json.Unmarshal([]byte(rawDirectories), &targetDirectories); err != nil {
				os.Exit(93)
			}
			for _, directory := range targetDirectories {
				if os.Getenv("CPFS_MIGRATION_TEST_MUTATE_RAFT_BEFORE_PROOF") == "1" {
					if err := os.WriteFile(filepath.Join(directory, "raft.db"), []byte("opened-by-node-start"), 0600); err != nil {
						os.Exit(93)
					}
				}
				if os.Getenv("CPFS_MIGRATION_TEST_TAMPER_IDENTITY_BEFORE_PROOF") == "1" {
					if err := os.WriteFile(filepath.Join(directory, "engine-identity.json"), []byte("tampered-identity"), 0600); err != nil {
						os.Exit(93)
					}
				}
				if os.Getenv("CPFS_MIGRATION_TEST_TAMPER_BOOTSTRAP_BEFORE_PROOF") == "1" {
					if err := os.WriteFile(filepath.Join(directory, "bootstrap-state.json"), []byte("tampered-bootstrap"), 0600); err != nil {
						os.Exit(93)
					}
				}
				break
			}
		}
		targetReadback := ""
		if manifestPath := os.Getenv("CPFS_MIGRATION_HASHICORP_TARGET_MANIFEST_PATH"); manifestPath != "" {
			manifest, err := clusterauthority.LoadHashiCorpTargetManifest(manifestPath)
			if err != nil {
				os.Exit(93)
			}
			inventory, err := clusterauthority.InspectHashiCorpTargetState(manifest, targetDirectories, time.Now().UTC())
			if err != nil {
				os.Exit(93)
			}
			targetReadback, err = clusterauthority.HashiCorpTargetStateInventorySHA256(manifest, inventory)
			if err != nil {
				os.Exit(93)
			}
		}
		if os.Getenv("CPFS_MIGRATION_TEST_MISSING_TARGET_READBACK") == "1" {
			targetReadback = ""
		}
		proof := MigrationTargetProof{
			Format: migrationProofFormat, FormatVersion: migrationProofVersion,
			MigrationID:          os.Getenv("CPFS_MIGRATION_ID"),
			AuthorityMigrationID: os.Getenv("CPFS_MIGRATION_AUTHORITY_ID"),
			NativeMigrationID:    os.Getenv("CPFS_MIGRATION_NATIVE_ID"),
			Destination:          clusterauthority.MigrationEngine{Engine: clusterauthority.EngineID(os.Getenv("CPFS_MIGRATION_DESTINATION_ENGINE")), Version: uint32(version)},
			AcceptedWrites:       accepted, TargetIdentity: "test-target-identity",
			TargetStateInventorySHA256: targetReadback,
			Evidence:                   evidence,
		}
		raw, _ := json.Marshal(proof)
		_, _ = os.Stdout.Write(raw)
		if os.Getenv("CPFS_MIGRATION_TEST_TAMPER_TARGET_READBACK") == "1" {
			for _, directory := range targetDirectories {
				if err := os.WriteFile(filepath.Join(directory, "raft.db"), []byte("tampered-after-proof"), 0600); err != nil {
					os.Exit(93)
				}
				break
			}
		}
	}
	if phase == migrationRolloutPhaseRoll {
		version, _ := strconv.ParseUint(os.Getenv("CPFS_MIGRATION_DESTINATION_VERSION"), 10, 32)
		accepted, _ := strconv.ParseUint(os.Getenv("CPFS_MIGRATION_TEST_ROLLBACK_ACCEPTED_WRITES"), 10, 64)
		proofVersion := uint64(migrationRollbackProofVersionV2)
		if value := os.Getenv("CPFS_MIGRATION_TEST_ROLLBACK_PROOF_VERSION"); value != "" {
			proofVersion, _ = strconv.ParseUint(value, 10, 32)
		}
		proof := MigrationRollbackProof{
			Format: migrationRollbackProofFormat, FormatVersion: uint32(proofVersion),
			MigrationID:          os.Getenv("CPFS_MIGRATION_ID"),
			AuthorityMigrationID: os.Getenv("CPFS_MIGRATION_AUTHORITY_ID"),
			NativeMigrationID:    os.Getenv("CPFS_MIGRATION_NATIVE_ID"),
			Destination:          clusterauthority.MigrationEngine{Engine: clusterauthority.EngineID(os.Getenv("CPFS_MIGRATION_DESTINATION_ENGINE")), Version: uint32(version)},
			AcceptedWrites:       accepted, TargetServing: os.Getenv("CPFS_MIGRATION_TEST_ROLLBACK_SERVING") == "1", TargetIdentity: "test-target-identity",
			TargetStateInventorySHA256: os.Getenv("CPFS_MIGRATION_TEST_ROLLBACK_INVENTORY_SHA256"),
			Evidence: MigrationEvidenceDigests{
				MetaQuiesce: writeMigrationTestEvidence("CPFS_MIGRATION_META_QUIESCE_EVIDENCE_PATH", migrationEvidenceKindMeta),
				AuthQuiesce: writeMigrationTestEvidence("CPFS_MIGRATION_AUTH_QUIESCE_EVIDENCE_PATH", migrationEvidenceKindAuth),
				NativeDrain: writeMigrationTestEvidence("CPFS_MIGRATION_NATIVE_DRAIN_EVIDENCE_PATH", migrationEvidenceKindNative),
			},
		}
		raw, _ := json.Marshal(proof)
		_, _ = os.Stdout.Write(raw)
	}
	os.Exit(0)
}

func newMigrationRolloutFixture(t *testing.T) MigrationRolloutConfig {
	t.Helper()
	root := t.TempDir()
	authoritySource := filepath.Join(root, "authority-source")
	a, err := clusterauthority.Open(clusterauthority.Config{
		Directory: authoritySource, ClusterID: "rollout-cluster", NodeID: "meta-a", PeerNodeID: "meta-b",
		Incarnation: "rollout-incarnation", Epoch: 1, Role: clusterauthority.Follower,
		Engine: clusterauthority.EnginePairedAuthority, EngineVersion: clusterauthority.EngineVersionV1,
		Weighted: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	authorityManifest, err := clusterauthority.PlanAuthorityMigrationTo(authoritySource, clusterauthority.EngineHashiCorpRaft, time.Date(2026, 11, 25, 9, 10, 11, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	authorityDestination := filepath.Join(root, "authority-destination")
	if _, err := clusterauthority.ExecuteAuthorityMigration(authoritySource, authorityDestination, clusterauthority.EngineHashiCorpRaft); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CPFS_MIGRATION_TEST_SOURCE_ENGINE", string(authorityManifest.Source.Engine))
	t.Setenv("CPFS_MIGRATION_TEST_SOURCE_ENGINE_VERSION", strconv.FormatUint(uint64(authorityManifest.Source.EngineVersion), 10))
	t.Setenv("CPFS_MIGRATION_TEST_SOURCE_CLUSTER_ID", authorityManifest.Source.ClusterID)
	t.Setenv("CPFS_MIGRATION_TEST_SOURCE_NODE_ID", authorityManifest.Source.NodeID)
	t.Setenv("CPFS_MIGRATION_TEST_SOURCE_INCARNATION", authorityManifest.Source.Incarnation)
	t.Setenv("CPFS_MIGRATION_TEST_SOURCE_EPOCH", strconv.FormatUint(authorityManifest.Source.Epoch, 10))
	t.Setenv("CPFS_MIGRATION_TEST_SOURCE_LAST", strconv.FormatUint(authorityManifest.Source.Last, 10))
	t.Setenv("CPFS_MIGRATION_TEST_SOURCE_COMMITTED", strconv.FormatUint(authorityManifest.Source.Committed, 10))
	t.Setenv("CPFS_MIGRATION_TEST_SOURCE_APPLIED", strconv.FormatUint(authorityManifest.Source.Applied, 10))
	t.Setenv("CPFS_MIGRATION_TEST_SOURCE_HEAD_HASH", authorityManifest.Source.HeadHash)
	nativeSource := filepath.Join(root, "namespace.db")
	if err := os.WriteFile(nativeSource, []byte("namespace-state"), 0600); err != nil {
		t.Fatal(err)
	}
	nativeManifestPath := filepath.Join(root, "native-migration.json")
	if _, err := PlanNativeMigrationFromAuthority(nativeManifestPath, authoritySource, authorityManifest.Destination,
		[]NativeMigrationDomainSpec{{Name: "namespace", SourcePath: nativeSource, Target: "namespace.db", Applied: 0}},
		time.Date(2026, 11, 25, 9, 10, 12, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	nativeDestination := filepath.Join(root, "native-destination")
	if _, err := ExecuteNativeMigration(nativeManifestPath, nativeDestination); err != nil {
		t.Fatal(err)
	}
	targetManifestPath, targetInventoryPath, targetStateDirs := writeRolloutTargetState(t, root, authorityManifest)
	logPath := filepath.Join(root, "commands.log")
	t.Setenv("CPFS_MIGRATION_TEST_HELPER", "1")
	t.Setenv("CPFS_MIGRATION_TEST_LOG", logPath)
	t.Setenv("CPFS_MIGRATION_TEST_FAIL_PHASE", "")
	t.Setenv("CPFS_MIGRATION_TEST_ACCEPTED_WRITES", "0")
	t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_ACCEPTED_WRITES", "0")
	t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_SERVING", "0")
	metaEvidencePath := filepath.Join(root, "meta-quiesce-evidence")
	authEvidencePath := filepath.Join(root, "auth-quiesce-evidence")
	nativeEvidencePath := filepath.Join(root, "native-drain-evidence")
	return MigrationRolloutConfig{
		StatePath:                filepath.Join(root, "rollout.json"),
		AuthoritySourceDirectory: authoritySource, AuthorityDestinationDirectory: authorityDestination,
		NativeManifestPath: nativeManifestPath, NativeDestinationDirectory: nativeDestination,
		AuthorityQuarantineDirectory: filepath.Join(root, "authority-quarantine"),
		NativeQuarantineDirectory:    filepath.Join(root, "native-quarantine"),
		MetaQuiesceEvidencePath:      metaEvidencePath,
		AuthQuiesceEvidencePath:      authEvidencePath,
		NativeDrainEvidencePath:      nativeEvidencePath,
		HashiCorpTargetManifestPath:  targetManifestPath, HashiCorpTargetInventoryPath: targetInventoryPath,
		HashiCorpTargetStateDirectories:    targetStateDirs,
		HashiCorpTargetQuarantineDirectory: filepath.Join(root, "hashicorp-target-quarantine"),
		Destination:                        authorityManifest.Destination,
		StopCommand:                        migrationRolloutHelperCommand(), FenceCommand: migrationRolloutHelperCommand(),
		StartCommand: migrationRolloutHelperCommand(), ConfirmCommand: migrationRolloutHelperCommand(),
		RollbackCommand: migrationRolloutHelperCommand(), OperationTimeout: time.Minute,
	}
}

func writeRolloutTargetState(t *testing.T, root string, authorityManifest clusterauthority.AuthorityMigrationManifest) (string, string, map[string]string) {
	t.Helper()
	members := []clusterauthority.HashiCorpTargetMember{
		{NodeID: "target-a", Address: "127.0.0.1:17410", PeerNodeID: "raft:a", Incarnation: "inc-a", Epoch: authorityManifest.Source.Epoch, CertificateFingerprint: strings.Repeat("a", 64)},
		{NodeID: "target-b", Address: "127.0.0.1:17411", PeerNodeID: "raft:b", Incarnation: "inc-b", Epoch: authorityManifest.Source.Epoch, CertificateFingerprint: strings.Repeat("b", 64)},
		{NodeID: "target-c", Address: "127.0.0.1:17412", PeerNodeID: "raft:c", Incarnation: "inc-c", Epoch: authorityManifest.Source.Epoch, CertificateFingerprint: strings.Repeat("c", 64)},
	}
	target, err := clusterauthority.NewHashiCorpTargetManifest(authorityManifest, authorityManifest.Source.ClusterID, "rollout-target", 1, authorityManifest.Source.Epoch, members, time.Date(2026, 11, 25, 9, 10, 13, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	manifestPath := filepath.Join(root, "hashicorp-target.json")
	if err := clusterauthority.PublishHashiCorpTargetManifest(manifestPath, target); err != nil {
		t.Fatal(err)
	}
	stateRoot := filepath.Join(root, "hashicorp-state")
	directories := make(map[string]string, len(target.Members))
	staticMembers := make([]hashicorpraft.Member, 0, len(target.Members))
	for _, member := range target.Members {
		staticMembers = append(staticMembers, hashicorpraft.Member{ID: member.NodeID, Address: member.Address})
	}
	for _, member := range target.Members {
		directory := filepath.Join(stateRoot, member.NodeID)
		if err := os.MkdirAll(directory, 0700); err != nil {
			t.Fatal(err)
		}
		identity, err := hashicorpraft.EnsureIdentity(directory, hashicorpraft.IdentitySpec{
			ClusterID: target.ClusterID, NodeID: member.NodeID, PeerNodeID: member.PeerNodeID,
			Incarnation: member.Incarnation, Epoch: target.Epoch, GroupID: target.GroupID,
			Generation: target.Generation, Members: staticMembers,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(directory, "snapshots"), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(directory, "raft.db"), []byte("durable-raft-store"), 0600); err != nil {
			t.Fatal(err)
		}
		marker := struct {
			Engine              string `json:"engine"`
			FormatVersion       uint32 `json:"format_version"`
			ClusterID           string `json:"cluster_id"`
			NodeID              string `json:"node_id"`
			PeerNodeID          string `json:"peer_node_id,omitempty"`
			Incarnation         string `json:"incarnation,omitempty"`
			Epoch               uint64 `json:"epoch,omitempty"`
			GroupID             string `json:"group_id,omitempty"`
			Generation          uint64 `json:"generation,omitempty"`
			ConfigurationSHA256 string `json:"configuration_sha256,omitempty"`
			State               string `json:"state"`
		}{identity.Engine, identity.FormatVersion, identity.ClusterID, identity.NodeID, identity.PeerNodeID, identity.Incarnation, identity.Epoch, identity.GroupID, identity.Generation, identity.ConfigurationSHA256, "complete"}
		raw, err := json.Marshal(marker)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(directory, "bootstrap-state.json"), raw, 0600); err != nil {
			t.Fatal(err)
		}
		directories[member.NodeID] = directory
	}
	inventory, err := clusterauthority.InspectHashiCorpTargetState(target, directories, time.Date(2026, 11, 25, 9, 10, 14, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	inventoryPath := filepath.Join(root, "hashicorp-inventory.json")
	raw, err := json.Marshal(inventory)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(inventoryPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return manifestPath, inventoryPath, directories
}

func TestMigrationRolloutMaterializesHashiCorpTargetManifestForStart(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	authorityManifest, err := clusterauthority.LoadAuthorityMigrationManifest(cfg.AuthorityDestinationDirectory)
	if err != nil {
		t.Fatal(err)
	}
	target, err := clusterauthority.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	state := migrationRolloutState{
		AuthorityMigrationID:  authorityManifest.MigrationID,
		HashiCorpTargetID:     target.MigrationID,
		HashiCorpTargetDigest: target.TargetDigest,
		Destination:           cfg.Destination,
	}
	if err := r.materializeHashiCorpTargetManifest(state); err != nil {
		t.Fatal(err)
	}
	destinationPath := clusterauthority.HashiCorpTargetManifestPath(cfg.AuthorityDestinationDirectory)
	got, err := clusterauthority.LoadHashiCorpTargetManifest(destinationPath)
	if err != nil {
		t.Fatalf("load destination target manifest: %v", err)
	}
	if got.MigrationID != target.MigrationID || got.TargetDigest != target.TargetDigest ||
		len(got.Members) != len(target.Members) || got.Members[0].PeerNodeID != target.Members[0].PeerNodeID {
		t.Fatalf("destination target manifest=%+v, want source identity=%+v", got, target)
	}
	if err := r.materializeHashiCorpTargetManifest(state); err != nil {
		t.Fatalf("idempotent target manifest publication: %v", err)
	}
}

func TestMigrationRolloutRequiresWeightedSourceMembershipBeforeCutover(t *testing.T) {
	r := &MigrationRollout{cfg: MigrationRolloutConfig{
		Destination:              clusterauthority.MigrationEngine{Engine: clusterauthority.EngineHashiCorpRaft, Version: clusterauthority.EngineVersionV1},
		AuthoritySourceDirectory: t.TempDir(),
	}}
	manifest := clusterauthority.AuthorityMigrationManifest{
		Source: clusterauthority.MigrationCut{Engine: clusterauthority.EngineWeightedRaft, EngineVersion: clusterauthority.EngineVersionV1},
	}
	if err := r.validateHashiCorpSourceMembership(manifest); err == nil {
		t.Fatal("weighted-to-HashiCorp rollout accepted without source membership evidence")
	}
}

func TestMigrationRolloutAllowsPairedSourceWithoutWeightedMembership(t *testing.T) {
	r := &MigrationRollout{cfg: MigrationRolloutConfig{
		Destination: clusterauthority.MigrationEngine{Engine: clusterauthority.EngineHashiCorpRaft, Version: clusterauthority.EngineVersionV1},
	}}
	manifest := clusterauthority.AuthorityMigrationManifest{
		Source: clusterauthority.MigrationCut{Engine: clusterauthority.EnginePairedAuthority, EngineVersion: clusterauthority.EngineVersionV1},
	}
	if err := r.validateHashiCorpSourceMembership(manifest); err != nil {
		t.Fatalf("paired source unexpectedly required weighted membership: %v", err)
	}
}

// newWeightedMigrationRolloutFixture builds the complete offline bundle from
// a real single-node weighted Authority. The source Raft WAL, migration fence,
// membership sidecar, Authority destination and native destination are all
// produced through their public APIs; the fixture does not fabricate a source
// cut or bypass the durable membership checks.
func newWeightedMigrationRolloutFixture(t *testing.T) (MigrationRolloutConfig, string, string) {
	t.Helper()
	root := t.TempDir()
	var namespaceApplied atomic.Uint64
	authoritySource := filepath.Join(root, "authority-source")
	a, err := clusterauthority.Open(clusterauthority.Config{
		Directory: authoritySource, ClusterID: "weighted-rollout-cluster", NodeID: "meta-a", PeerNodeID: "raft:weighted-rollout",
		Incarnation: "weighted-rollout-incarnation", Epoch: 1, Role: clusterauthority.Leader,
		Engine: clusterauthority.EngineWeightedRaft, EngineVersion: clusterauthority.EngineVersionV1, Weighted: true,
		ReplicationTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Register("namespace", func(_ context.Context, sequence uint64, _ []byte) error { namespaceApplied.Store(sequence); return nil }); err != nil {
		a.Close()
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("namespace", func(context.Context) (uint64, error) { return namespaceApplied.Load(), nil }); err != nil {
		a.Close()
		t.Fatal(err)
	}
	if err := a.RegisterSnapshotParticipant("namespace", clusterauthority.SnapshotParticipant{
		Capture: func(context.Context, clusterauthority.SnapshotDomain) ([]byte, error) {
			return []byte(`{"fixture":"namespace"}`), nil
		},
		Restore: func(context.Context, clusterauthority.SnapshotDomain) error { return nil },
	}); err != nil {
		a.Close()
		t.Fatal(err)
	}
	raftConfig := raft.Config{
		Directory: filepath.Join(authoritySource, "raft"), ClusterID: "weighted-rollout-cluster", NodeID: "meta-a",
		Members:         []raft.Member{{ID: "meta-a", Weight: 1, Priority: 100}},
		ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond,
	}
	if err := raft.Initialize(raftConfig); err != nil {
		a.Close()
		t.Fatal(err)
	}
	if err := a.StartWeightedRaft(context.Background(), raftConfig, func(context.Context, clusterauthority.Status) error { return nil }); err != nil {
		a.Close()
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !a.Status().Active && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !a.Status().Active {
		a.Close()
		t.Fatalf("weighted source did not become active: %+v", a.Status())
	}
	if _, err := a.Transact(context.Background(), "namespace", func(context.Context, uint64) ([]byte, error) { return []byte(`{"seed":true}`), nil }); err != nil {
		a.Close()
		t.Fatalf("seed weighted source: %v", err)
	}
	// The planner intentionally opens the Authority bbolt file read-only and
	// therefore must run after the live writer has closed. Reopen the weighted
	// runtime afterwards to capture the same cut and install the durable fence
	// through the real quorum/fencing API.
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	authorityManifest, err := clusterauthority.PlanAuthorityMigrationTo(authoritySource, clusterauthority.EngineHashiCorpRaft, time.Date(2026, 11, 29, 14, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("plan weighted migration: %v", err)
	}
	// The helper subprocess receives rollout IDs and destination details from
	// MigrationRollout, while its source-cut fields come from the inherited
	// test environment. Keep those fields bound to the real weighted manifest
	// so fence evidence exercises the same source identity checks as production.
	t.Setenv("CPFS_MIGRATION_TEST_SOURCE_ENGINE", string(authorityManifest.Source.Engine))
	t.Setenv("CPFS_MIGRATION_TEST_SOURCE_ENGINE_VERSION", strconv.FormatUint(uint64(authorityManifest.Source.EngineVersion), 10))
	t.Setenv("CPFS_MIGRATION_TEST_SOURCE_CLUSTER_ID", authorityManifest.Source.ClusterID)
	t.Setenv("CPFS_MIGRATION_TEST_SOURCE_NODE_ID", authorityManifest.Source.NodeID)
	t.Setenv("CPFS_MIGRATION_TEST_SOURCE_INCARNATION", authorityManifest.Source.Incarnation)
	t.Setenv("CPFS_MIGRATION_TEST_SOURCE_EPOCH", strconv.FormatUint(authorityManifest.Source.Epoch, 10))
	t.Setenv("CPFS_MIGRATION_TEST_SOURCE_LAST", strconv.FormatUint(authorityManifest.Source.Last, 10))
	t.Setenv("CPFS_MIGRATION_TEST_SOURCE_COMMITTED", strconv.FormatUint(authorityManifest.Source.Committed, 10))
	t.Setenv("CPFS_MIGRATION_TEST_SOURCE_APPLIED", strconv.FormatUint(authorityManifest.Source.Applied, 10))
	t.Setenv("CPFS_MIGRATION_TEST_SOURCE_HEAD_HASH", authorityManifest.Source.HeadHash)
	nativeSource := filepath.Join(root, "namespace.db")
	if err := os.WriteFile(nativeSource, []byte("weighted-rollout-namespace"), 0600); err != nil {
		t.Fatal(err)
	}
	nativeManifestPath := filepath.Join(root, "native-migration.json")
	if _, err := PlanNativeMigrationFromAuthority(nativeManifestPath, authoritySource, authorityManifest.Destination,
		[]NativeMigrationDomainSpec{{Name: "namespace", SourcePath: nativeSource, Target: "namespace.db", Applied: 0}},
		time.Date(2026, 11, 29, 14, 0, 2, 0, time.UTC)); err != nil {
		t.Fatalf("plan native migration: %v", err)
	}
	nativeManifest, err := readNativeMigrationManifest(nativeManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	a, err = clusterauthority.Open(clusterauthority.Config{
		Directory: authoritySource, ClusterID: "weighted-rollout-cluster", NodeID: "meta-a", PeerNodeID: "raft:weighted-rollout",
		Incarnation: "weighted-rollout-incarnation", Epoch: 1, Role: clusterauthority.Leader,
		Engine: clusterauthority.EngineWeightedRaft, EngineVersion: clusterauthority.EngineVersionV1, Weighted: true,
		ReplicationTimeout: time.Second,
	})
	if err != nil {
		t.Fatalf("reopen weighted source: %v", err)
	}
	if err := a.Register("namespace", func(_ context.Context, sequence uint64, _ []byte) error { namespaceApplied.Store(sequence); return nil }); err != nil {
		a.Close()
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("namespace", func(context.Context) (uint64, error) { return namespaceApplied.Load(), nil }); err != nil {
		a.Close()
		t.Fatal(err)
	}
	if err := a.RegisterSnapshotParticipant("namespace", clusterauthority.SnapshotParticipant{
		Capture: func(context.Context, clusterauthority.SnapshotDomain) ([]byte, error) {
			return []byte(`{"fixture":"namespace"}`), nil
		},
		Restore: func(context.Context, clusterauthority.SnapshotDomain) error { return nil },
	}); err != nil {
		a.Close()
		t.Fatal(err)
	}
	if err := a.StartWeightedRaft(context.Background(), raftConfig, func(context.Context, clusterauthority.Status) error { return nil }); err != nil {
		a.Close()
		t.Fatal(err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for !a.Status().Active && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !a.Status().Active {
		a.Close()
		t.Fatalf("reopened weighted source did not become active: %+v", a.Status())
	}
	deadline = time.Now().Add(5 * time.Second)
	for {
		status := a.Status()
		if status.Active && status.Ready && status.Activation > 0 && status.LeaderID == status.NodeID && status.Last > 0 && status.Last == status.Committed && status.Committed == status.Applied {
			break
		}
		if time.Now().After(deadline) {
			a.Close()
			t.Fatalf("reopened weighted source did not reach stable live cut: %+v", status)
		}
		time.Sleep(10 * time.Millisecond)
	}
	fenceID := strings.Repeat("a", 32)
	captureRequest := clusterauthority.MigrationSourceCaptureRequest{
		Version: clusterauthority.MigrationSourceCaptureVersion, AuthorityService: "meta", SourceFenceID: fenceID,
		Destination: clusterauthority.MigrationEngine{Engine: clusterauthority.EngineHashiCorpRaft, Version: clusterauthority.EngineVersionV1},
		CreatedAt:   authorityManifest.CreatedAt, MaxImageBytes: clusterauthority.SourceCaptureMaxImageBytes,
	}
	quiesce := func(ctx context.Context, callback func() error) (json.RawMessage, error) {
		if err := callback(); err != nil {
			return nil, err
		}
		return json.RawMessage(`{}`), nil
	}
	var capture clusterauthority.MigrationSourceCapture
	captureDeadline := time.Now().Add(5 * time.Second)
	for {
		capture, err = a.CaptureMigrationSource(context.Background(), captureRequest, quiesce)
		if !errors.Is(err, clusterauthority.ErrNotReady) || time.Now().After(captureDeadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		a.Close()
		t.Fatalf("capture weighted source: %v", err)
	}
	evidence := capture.Membership
	sourceMembershipPath := filepath.Join(root, "weighted-source-membership.json")
	if err := clusterauthority.PublishWeightedSourceMembershipEvidence(sourceMembershipPath, authorityManifest, evidence); err != nil {
		a.Close()
		t.Fatalf("publish weighted membership: %v", err)
	}
	capturePath := filepath.Join(root, "weighted-source-capture.json")
	captureRaw, err := clusterauthority.MarshalMigrationSourceCapture(capture)
	if err != nil {
		a.Close()
		t.Fatalf("marshal weighted source capture: %v", err)
	}
	if err := os.WriteFile(capturePath, captureRaw, 0600); err != nil {
		a.Close()
		t.Fatalf("publish weighted source capture: %v", err)
	}
	fence := clusterauthority.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: fenceID, AuthorityMigrationID: authorityManifest.MigrationID, NativeMigrationID: nativeManifest.MigrationID,
		Destination: authorityManifest.Destination,
		Source:      authorityManifest.Source,
	}
	if err := a.InstallMigrationFence(context.Background(), fence); err != nil {
		a.Close()
		t.Fatalf("install weighted source fence: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	authorityDestination := filepath.Join(root, "authority-destination")
	if _, err := clusterauthority.ExecuteAuthorityMigration(authoritySource, authorityDestination, clusterauthority.EngineHashiCorpRaft); err != nil {
		t.Fatalf("execute Authority migration: %v", err)
	}
	nativeDestination := filepath.Join(root, "native-destination")
	if _, err := ExecuteNativeMigration(nativeManifestPath, nativeDestination); err != nil {
		t.Fatalf("execute native migration: %v", err)
	}
	targetManifestPath, targetInventoryPath, targetStateDirs := writeRolloutTargetState(t, root, authorityManifest)
	logPath := filepath.Join(root, "commands.log")
	t.Setenv("CPFS_MIGRATION_TEST_HELPER", "1")
	t.Setenv("CPFS_MIGRATION_TEST_LOG", logPath)
	return MigrationRolloutConfig{
		StatePath: filepath.Join(root, "rollout.json"), AuthoritySourceDirectory: authoritySource,
		AuthorityDestinationDirectory: authorityDestination, NativeManifestPath: nativeManifestPath, NativeDestinationDirectory: nativeDestination,
		AuthorityQuarantineDirectory: filepath.Join(root, "authority-quarantine"), NativeQuarantineDirectory: filepath.Join(root, "native-quarantine"),
		MetaQuiesceEvidencePath: filepath.Join(root, "meta-quiesce-evidence"), AuthQuiesceEvidencePath: filepath.Join(root, "auth-quiesce-evidence"),
		NativeDrainEvidencePath: filepath.Join(root, "native-drain-evidence"), HashiCorpTargetManifestPath: targetManifestPath,
		HashiCorpTargetInventoryPath: targetInventoryPath, HashiCorpTargetStateDirectories: targetStateDirs,
		HashiCorpSourceMembershipEvidencePath: sourceMembershipPath, HashiCorpTargetQuarantineDirectory: filepath.Join(root, "hashicorp-target-quarantine"),
		Destination: authorityManifest.Destination, StopCommand: migrationRolloutHelperCommand(), FenceCommand: migrationRolloutHelperCommand(),
		StartCommand: migrationRolloutHelperCommand(), ConfirmCommand: migrationRolloutHelperCommand(), RollbackCommand: migrationRolloutHelperCommand(), OperationTimeout: time.Minute,
	}, sourceMembershipPath, capturePath
}

func TestMigrationRolloutSourceCaptureBridgeBindsState(t *testing.T) {
	cfg, _, capturePath := newWeightedMigrationRolloutFixture(t)
	cfg.HashiCorpSourceCapturePath = capturePath
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	done, err := r.Step(t.Context())
	if err != nil || done {
		t.Fatalf("source capture rollout did not enter prepared phase: done=%t err=%v", done, err)
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("source capture state missing: exists=%t err=%v", exists, err)
	}
	if state.FormatVersion != migrationRolloutSourceCaptureVersion || state.HashiCorpSourceCaptureSHA256 == "" {
		t.Fatalf("source capture state is not v9-bound: %+v", state)
	}
	capture, err := clusterauthority.LoadMigrationSourceCapture(capturePath)
	if err != nil {
		t.Fatal(err)
	}
	if state.HashiCorpSourceCaptureSHA256 != capture.SHA256 || state.MigrationID != capture.SourceFenceID {
		t.Fatalf("source capture state identity mismatch: state=%+v capture=%+v", state, capture)
	}
	if _, exists, err := r.Status(); err != nil || !exists {
		t.Fatalf("bound source capture status failed: exists=%t err=%v", exists, err)
	}
	if err := os.WriteFile(capturePath, []byte(`{"format":"tampered"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.Status(); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("tampered source capture was accepted: %v", err)
	}
}

func TestMigrationRolloutWeightedSourceMembershipGatesFirstStep(t *testing.T) {
	t.Run("missing", func(t *testing.T) {
		cfg, membershipPath, _ := newWeightedMigrationRolloutFixture(t)
		cfg.HashiCorpSourceMembershipEvidencePath = membershipPath + ".missing"
		r, err := NewMigrationRollout(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRollout) {
			t.Fatalf("missing membership was accepted: %v", err)
		}
		if _, err := os.Stat(cfg.StatePath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("missing membership created rollout state: %v", err)
		}
		if raw, readErr := os.ReadFile(os.Getenv("CPFS_MIGRATION_TEST_LOG")); readErr == nil && len(raw) != 0 {
			t.Fatalf("external helper ran before membership gate: %q", raw)
		}
	})

	t.Run("tampered", func(t *testing.T) {
		cfg, membershipPath, _ := newWeightedMigrationRolloutFixture(t)
		if err := os.WriteFile(membershipPath, []byte(`{"format":"compactfs-weighted-source-membership"}`), 0600); err != nil {
			t.Fatal(err)
		}
		r, err := NewMigrationRollout(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRollout) {
			t.Fatalf("tampered membership was accepted: %v", err)
		}
		if _, err := os.Stat(cfg.StatePath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("tampered membership created rollout state: %v", err)
		}
		if raw, readErr := os.ReadFile(os.Getenv("CPFS_MIGRATION_TEST_LOG")); readErr == nil && len(raw) != 0 {
			t.Fatalf("external helper ran before membership gate: %q", raw)
		}
	})

	t.Run("valid", func(t *testing.T) {
		cfg, membershipPath, _ := newWeightedMigrationRolloutFixture(t)
		r, err := NewMigrationRollout(cfg)
		if err != nil {
			t.Fatal(err)
		}
		done, err := r.Step(t.Context())
		if err != nil || done {
			t.Fatalf("valid membership did not enter prepared phase: done=%t err=%v", done, err)
		}
		state, exists, err := readMigrationRolloutState(cfg.StatePath)
		if err != nil || !exists || state.Phase != migrationRolloutPhaseReady {
			t.Fatalf("valid membership state=%+v exists=%t err=%v", state, exists, err)
		}
		authorityManifest, err := clusterauthority.LoadAuthorityMigrationManifest(cfg.AuthoritySourceDirectory)
		if err != nil {
			t.Fatal(err)
		}
		membership, err := clusterauthority.LoadWeightedSourceMembershipEvidence(membershipPath, authorityManifest)
		if err != nil || state.MigrationID != membership.SourceFenceID {
			t.Fatalf("legacy weighted rollout did not reuse source fence ID: state=%q membership=%q err=%v", state.MigrationID, membership.SourceFenceID, err)
		}
		if raw, readErr := os.ReadFile(os.Getenv("CPFS_MIGRATION_TEST_LOG")); readErr == nil && len(raw) != 0 {
			t.Fatalf("external helper ran during initial prepared step: %q", raw)
		}
	})

	t.Run("tampered-before-stop", func(t *testing.T) {
		cfg, membershipPath, _ := newWeightedMigrationRolloutFixture(t)
		r, err := NewMigrationRollout(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if done, err := r.Step(t.Context()); err != nil || done {
			t.Fatalf("initial valid step: done=%t err=%v", done, err)
		}
		if err := os.WriteFile(membershipPath, []byte(`{"format":"compactfs-weighted-source-membership"}`), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRollout) {
			t.Fatalf("tampered membership was accepted before Stop: %v", err)
		}
		state, exists, err := readMigrationRolloutState(cfg.StatePath)
		if err != nil || !exists || state.Phase != migrationRolloutPhaseReady {
			t.Fatalf("tampered membership changed prepared state: state=%+v exists=%t err=%v", state, exists, err)
		}
		if raw, readErr := os.ReadFile(os.Getenv("CPFS_MIGRATION_TEST_LOG")); readErr == nil && len(raw) != 0 {
			t.Fatalf("Stop helper ran after membership tamper: %q", raw)
		}
	})
}

func TestMigrationRolloutCurrentSourceFenceRejectsClearedWeightedFence(t *testing.T) {
	cfg, membershipPath, _ := newWeightedMigrationRolloutFixture(t)
	authorityManifest, err := clusterauthority.LoadAuthorityMigrationManifest(cfg.AuthoritySourceDirectory)
	if err != nil {
		t.Fatal(err)
	}
	membership, err := clusterauthority.LoadWeightedSourceMembershipEvidence(membershipPath, authorityManifest)
	if err != nil {
		t.Fatal(err)
	}
	native, err := readNativeMigrationManifest(cfg.NativeManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	state := migrationRolloutState{MigrationID: membership.SourceFenceID, AuthorityMigrationID: authorityManifest.MigrationID, NativeMigrationID: native.MigrationID, Destination: cfg.Destination}
	r := &MigrationRollout{cfg: cfg}
	if err := r.validateCurrentSourceFence(state, authorityManifest.Source); err != nil {
		t.Fatalf("installed weighted fence was not observed: %v", err)
	}
	a, err := clusterauthority.Open(clusterauthority.Config{
		Directory: cfg.AuthoritySourceDirectory, ClusterID: authorityManifest.Source.ClusterID, NodeID: authorityManifest.Source.NodeID,
		PeerNodeID: "raft:weighted-rollout", Incarnation: authorityManifest.Source.Incarnation, Epoch: authorityManifest.Source.Epoch,
		Role: clusterauthority.Leader, Engine: clusterauthority.EngineWeightedRaft, EngineVersion: clusterauthority.EngineVersionV1,
		Weighted: true, ReplicationTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	var namespaceApplied atomic.Uint64
	if err := a.Register("namespace", func(_ context.Context, sequence uint64, _ []byte) error { namespaceApplied.Store(sequence); return nil }); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("namespace", func(context.Context) (uint64, error) { return namespaceApplied.Load(), nil }); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterSnapshotParticipant("namespace", clusterauthority.SnapshotParticipant{Capture: func(context.Context, clusterauthority.SnapshotDomain) ([]byte, error) {
		return []byte(`{"fixture":"namespace"}`), nil
	}, Restore: func(context.Context, clusterauthority.SnapshotDomain) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	raftConfig := raft.Config{Directory: filepath.Join(cfg.AuthoritySourceDirectory, "raft"), ClusterID: authorityManifest.Source.ClusterID, NodeID: authorityManifest.Source.NodeID, Members: []raft.Member{{ID: authorityManifest.Source.NodeID, Weight: 1, Priority: 100}}, ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
	if err := a.StartWeightedRaft(t.Context(), raftConfig, func(context.Context, clusterauthority.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		status := a.Status()
		if status.Role == clusterauthority.Leader {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if a.Status().Role != clusterauthority.Leader {
		t.Fatalf("weighted source did not regain leadership: %+v", a.Status())
	}
	if namespaceApplied.Load() == 0 {
		namespaceApplied.Store(a.Status().Applied)
	}
	if err := a.ClearMigrationFence(t.Context(), state.MigrationID); err != nil {
		t.Fatalf("clear weighted source fence: %v", err)
	}
	if err := r.validateCurrentSourceFence(state, authorityManifest.Source); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("cleared source fence accepted: %v", err)
	}
}

func TestMigrationRolloutTargetRechecksClearedWeightedFenceBeforeProof(t *testing.T) {
	cfg, membershipPath, _ := newWeightedMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || state.Phase != migrationRolloutPhaseTarget || !state.StartAttempted {
		t.Fatalf("rollout did not reach target confirmation: exists=%t state=%+v err=%v", exists, state, err)
	}
	authorityManifest, err := clusterauthority.LoadAuthorityMigrationManifest(cfg.AuthoritySourceDirectory)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clusterauthority.LoadWeightedSourceMembershipEvidence(membershipPath, authorityManifest); err != nil {
		t.Fatal(err)
	}
	a, err := clusterauthority.Open(clusterauthority.Config{
		Directory: cfg.AuthoritySourceDirectory, ClusterID: authorityManifest.Source.ClusterID, NodeID: authorityManifest.Source.NodeID,
		PeerNodeID: "raft:weighted-rollout", Incarnation: authorityManifest.Source.Incarnation, Epoch: authorityManifest.Source.Epoch,
		Role: clusterauthority.Leader, Engine: clusterauthority.EngineWeightedRaft, EngineVersion: clusterauthority.EngineVersionV1,
		Weighted: true, ReplicationTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	var namespaceApplied atomic.Uint64
	if err := a.Register("namespace", func(_ context.Context, sequence uint64, _ []byte) error { namespaceApplied.Store(sequence); return nil }); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("namespace", func(context.Context) (uint64, error) { return namespaceApplied.Load(), nil }); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterSnapshotParticipant("namespace", clusterauthority.SnapshotParticipant{Capture: func(context.Context, clusterauthority.SnapshotDomain) ([]byte, error) {
		return []byte(`{"fixture":"namespace"}`), nil
	}, Restore: func(context.Context, clusterauthority.SnapshotDomain) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	raftConfig := raft.Config{Directory: filepath.Join(cfg.AuthoritySourceDirectory, "raft"), ClusterID: authorityManifest.Source.ClusterID, NodeID: authorityManifest.Source.NodeID, Members: []raft.Member{{ID: authorityManifest.Source.NodeID, Weight: 1, Priority: 100}}, ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
	if err := a.StartWeightedRaft(t.Context(), raftConfig, func(context.Context, clusterauthority.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && a.Status().Role != clusterauthority.Leader {
		time.Sleep(10 * time.Millisecond)
	}
	if a.Status().Role != clusterauthority.Leader {
		t.Fatalf("weighted source did not regain leadership: %+v", a.Status())
	}
	if namespaceApplied.Load() == 0 {
		namespaceApplied.Store(a.Status().Applied)
	}
	if err := a.ClearMigrationFence(t.Context(), state.MigrationID); err != nil {
		t.Fatalf("clear weighted source fence: %v", err)
	}
	// Release the bbolt writer before Step reloads the source manifest and
	// consensus-owned fence. The close is part of the test setup, not a
	// production synchronization primitive; the durable clear remains visible
	// after the runtime exits.
	if err := a.Close(); err != nil {
		t.Fatalf("close weighted source after fence clear: %v", err)
	}
	logPath := os.Getenv("CPFS_MIGRATION_TEST_LOG")
	beforeLog, err := os.ReadFile(logPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	before, err := os.ReadFile(cfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("cleared source fence reached target proof: %v", err)
	}
	after, err := os.ReadFile(cfg.StatePath)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("fence refusal changed target state: %v", err)
	}
	afterLog, err := os.ReadFile(logPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if !bytes.Equal(beforeLog, afterLog) {
		t.Fatalf("Confirm command ran after source fence clear: before=%q after=%q", beforeLog, afterLog)
	}
}

func TestMigrationRolloutRejectsConflictingHashiCorpTargetManifest(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	authorityManifest, err := clusterauthority.LoadAuthorityMigrationManifest(cfg.AuthorityDestinationDirectory)
	if err != nil {
		t.Fatal(err)
	}
	target, err := clusterauthority.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	conflict, err := clusterauthority.NewHashiCorpTargetManifest(authorityManifest, target.ClusterID,
		"conflicting-group", target.Generation, target.Epoch, target.Members, time.Date(2026, 11, 25, 9, 10, 15, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	destinationPath := clusterauthority.HashiCorpTargetManifestPath(cfg.AuthorityDestinationDirectory)
	if err := clusterauthority.PublishHashiCorpTargetManifest(destinationPath, conflict); err != nil {
		t.Fatal(err)
	}
	state := migrationRolloutState{
		AuthorityMigrationID:  authorityManifest.MigrationID,
		HashiCorpTargetID:     target.MigrationID,
		HashiCorpTargetDigest: target.TargetDigest,
		Destination:           cfg.Destination,
	}
	if err := r.materializeHashiCorpTargetManifest(state); !errors.Is(err, clusterauthority.ErrMigrationMismatch) {
		t.Fatalf("conflicting destination target manifest accepted: %v", err)
	}
}

func TestMigrationRolloutRejectsTamperedHashiCorpManifestDuringRollback(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	authorityManifest, err := clusterauthority.LoadAuthorityMigrationManifest(cfg.AuthorityDestinationDirectory)
	if err != nil {
		t.Fatal(err)
	}
	target, err := clusterauthority.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	tampered, err := clusterauthority.NewHashiCorpTargetManifest(authorityManifest, target.ClusterID,
		"tampered-group", target.Generation, target.Epoch, target.Members, time.Date(2026, 11, 25, 9, 10, 16, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := clusterauthority.PublishHashiCorpTargetManifest(
		clusterauthority.HashiCorpTargetManifestPath(cfg.AuthorityDestinationDirectory), tampered); err != nil {
		t.Fatal(err)
	}
	state := migrationRolloutState{
		AuthorityMigrationID:  authorityManifest.MigrationID,
		HashiCorpTargetID:     target.MigrationID,
		HashiCorpTargetDigest: target.TargetDigest,
		Destination:           cfg.Destination,
	}
	if err := r.quarantineAuthorityDestination(state); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("tampered target manifest accepted during rollback: %v", err)
	}
	if _, err := os.Stat(cfg.AuthorityDestinationDirectory); err != nil {
		t.Fatalf("rollback moved tampered destination after rejection: %v", err)
	}
}

func TestHashiCorpRolloutPreflightRejectsChangedMemberState(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	directory := cfg.HashiCorpTargetStateDirectories["target-a"]
	if err := os.WriteFile(filepath.Join(directory, "raft.db"), []byte("changed-after-inventory"), 0600); err != nil {
		t.Fatal(err)
	}
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.validateBundle(); !errors.Is(err, clusterauthority.ErrMigrationMismatch) {
		t.Fatalf("changed HashiCorp member state accepted: %v", err)
	}
}

func TestHashiCorpRolloutBindsTargetIdentityAcrossResume(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || state.HashiCorpTargetID == "" || state.HashiCorpTargetDigest == "" {
		t.Fatalf("target identity was not persisted: exists=%t state=%+v err=%v", exists, state, err)
	}
	state.HashiCorpTargetDigest = strings.Repeat("0", 64)
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("changed target identity accepted: %v", err)
	}
}

func TestMigrationRolloutRollbackRejectsChangedTargetIdentityBeforeQuarantine(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if done, err := r.Step(t.Context()); err != nil || done {
		t.Fatalf("prepare rollout done=%t err=%v", done, err)
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("read prepared state exists=%t err=%v", exists, err)
	}
	state.HashiCorpTargetID = "replacement-target"
	state.HashiCorpTargetDigest = strings.Repeat("a", sha256.Size*2)
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	if err := r.Rollback(t.Context()); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("rollback accepted changed target identity: %v", err)
	}
	if _, err := os.Stat(cfg.HashiCorpTargetStateDirectories["target-a"]); err != nil {
		t.Fatalf("rollback moved target state before rejecting identity: %v", err)
	}
	if _, err := os.Stat(cfg.HashiCorpTargetQuarantineDirectory); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rollback created target quarantine before rejecting identity: %v", err)
	}
}

func TestMigrationRolloutRejectsConversionReceiptForNonHashiCorpDestination(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	cfg.Destination = clusterauthority.MigrationEngine{Engine: clusterauthority.EnginePairedAuthority, Version: clusterauthority.EngineVersionV1}
	cfg.HashiCorpConversionReceiptPath = filepath.Join(filepath.Dir(cfg.StatePath), "receipt.json")
	if _, err := NewMigrationRollout(cfg); !errors.Is(err, ErrMigrationRollout) {
		t.Fatalf("conversion receipt accepted for paired destination: %v", err)
	}
}

func TestMigrationRolloutExternalCommandPreflightRequiresFirstStartEvidence(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	root := filepath.Dir(cfg.StatePath)
	cfg.HashiCorpConversionReceiptPath = filepath.Join(root, "preflight-receipt.json")
	cfg.HashiCorpFirstStartRestoreBundlePath = filepath.Join(root, "preflight-bundle.json")
	cfg.HashiCorpFirstStartSeedInventoryPath = filepath.Join(root, "preflight-seed.json")
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := clusterauthority.LoadAuthorityMigrationManifest(cfg.AuthorityDestinationDirectory)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.validateExternalCommandPreflight(manifest); !errors.Is(err, ErrMigrationRollout) {
		t.Fatalf("missing first-start evidence authorized an external command: %v", err)
	}
}

func TestMigrationRolloutFirstStartRequiresBundleAndSeedTogether(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	cfg.HashiCorpConversionReceiptPath = filepath.Join(filepath.Dir(cfg.StatePath), "receipt.json")
	cfg.HashiCorpFirstStartRestoreBundlePath = filepath.Join(filepath.Dir(cfg.StatePath), "first-start-bundle.json")
	if _, err := NewMigrationRollout(cfg); !errors.Is(err, ErrMigrationRollout) {
		t.Fatalf("first-start rollout accepted without seed inventory: %v", err)
	}
	cfg.HashiCorpFirstStartSeedInventoryPath = filepath.Join(filepath.Dir(cfg.StatePath), "seed-inventory.json")
	if _, err := NewMigrationRollout(cfg); err != nil {
		t.Fatalf("valid first-start path configuration rejected: %v", err)
	}
}

func TestMigrationRolloutFirstStartMaterializesOnlyTargetManifest(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	root := filepath.Dir(cfg.StatePath)
	cfg.HashiCorpConversionReceiptPath = filepath.Join(root, "receipt.json")
	cfg.HashiCorpFirstStartRestoreBundlePath = filepath.Join(root, "first-start-bundle.json")
	cfg.HashiCorpFirstStartSeedInventoryPath = filepath.Join(root, "seed-inventory.json")
	target, err := clusterauthority.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	authorityManifest, err := clusterauthority.LoadAuthorityMigrationManifest(cfg.AuthorityDestinationDirectory)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(authorityManifest)
	if err != nil {
		t.Fatal(err)
	}
	destinations := make(map[string]string, len(target.Members))
	quarantines := make(map[string]string, len(target.Members))
	for index, member := range target.Members {
		directory := filepath.Join(root, "authority-runtimes", member.NodeID)
		if index == 0 {
			directory = cfg.AuthorityDestinationDirectory
		}
		if err := os.MkdirAll(directory, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(directory, "authority-migration.json"), raw, 0600); err != nil {
			t.Fatal(err)
		}
		destinations[member.NodeID] = directory
		quarantines[member.NodeID] = filepath.Join(root, "authority-quarantine-"+member.NodeID)
		if index == 0 {
			quarantines[member.NodeID] = cfg.AuthorityQuarantineDirectory
		}
	}
	cfg.HashiCorpAuthorityDestinationDirectories = destinations
	cfg.HashiCorpAuthorityQuarantineDirectories = quarantines
	r := &MigrationRollout{cfg: cfg}
	state := migrationRolloutState{MigrationID: authorityManifest.MigrationID, AuthorityMigrationID: authorityManifest.MigrationID, HashiCorpTargetID: target.MigrationID, HashiCorpTargetDigest: target.TargetDigest, HashiCorpFirstStartBundleSHA256: strings.Repeat("a", 64), HashiCorpFirstStartSeedSHA256: strings.Repeat("b", 64), Destination: cfg.Destination, UpdatedAt: time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC).Format(time.RFC3339)}
	if err := r.materializeHashiCorpTargetManifest(state); err != nil {
		t.Fatal(err)
	}
	// A coordinator retry after a crash must reproduce the exact hold bytes;
	// a fresh wall-clock timestamp would turn an already published marker into
	// a fork.
	if err := r.materializeHashiCorpTargetManifest(state); err != nil {
		t.Fatalf("idempotent first-start materialization failed: %v", err)
	}
	firstHoldPath := clusterauthority.HashiCorpFirstStartActivationHoldPath(destinations[target.Members[0].NodeID])
	firstHold, err := os.ReadFile(firstHoldPath)
	if err != nil {
		t.Fatal(err)
	}
	// A real coordinator retry follows a durable state write, so UpdatedAt has
	// advanced. The retry must reuse the published hold bytes rather than mint
	// a new CreatedAt, and it must complete a partially published hold set.
	missing := target.Members[len(target.Members)-1].NodeID
	missingHoldPath := clusterauthority.HashiCorpFirstStartActivationHoldPath(destinations[missing])
	if err := os.Remove(missingHoldPath); err != nil {
		t.Fatal(err)
	}
	retry := state
	retry.UpdatedAt = time.Date(2026, 11, 30, 12, 0, 1, 0, time.UTC).Format(time.RFC3339)
	if err := r.materializeHashiCorpTargetManifest(retry); err != nil {
		t.Fatalf("retry after state timestamp advance: %v", err)
	}
	republished, err := os.ReadFile(missingHoldPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(firstHold, republished) {
		t.Fatalf("retry minted different hold bytes: first=%s retried=%s", firstHold, republished)
	}
	drifted := retry
	drifted.HashiCorpFirstStartBundleSHA256 = strings.Repeat("c", 64)
	if err := r.materializeHashiCorpTargetManifest(drifted); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("drifted first-start hold accepted: %v", err)
	}
	for _, member := range target.Members {
		directory := destinations[member.NodeID]
		if _, err := clusterauthority.LoadHashiCorpTargetManifest(clusterauthority.HashiCorpTargetManifestPath(directory)); err != nil {
			t.Fatalf("target manifest missing for %s: %v", member.NodeID, err)
		}
		if _, err := os.Stat(clusterauthority.HashiCorpFirstStartActivationHoldPath(directory)); err != nil {
			t.Fatalf("first-start activation hold missing for %s: %v", member.NodeID, err)
		}
		if _, err := os.Stat(clusterauthority.AuthorityConversionReceiptPath(directory)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("first-start materialization published conversion evidence for %s: %v", member.NodeID, err)
		}
	}
}

func TestMigrationRolloutFirstStartAcceptsFreshAuthorityRootsWithoutDatabase(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	root := filepath.Dir(cfg.StatePath)
	cfg.HashiCorpFirstStartRestoreBundlePath = filepath.Join(root, "first-start-bundle.json")
	cfg.HashiCorpFirstStartSeedInventoryPath = filepath.Join(root, "seed-inventory.json")
	target, err := clusterauthority.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	destinations := make(map[string]string, len(target.Members))
	for _, member := range target.Members {
		destinations[member.NodeID] = filepath.Join(root, "fresh-authority", member.NodeID)
	}
	if err := clusterauthority.PrepareHashiCorpAuthorityRootSet(cfg.AuthoritySourceDirectory, target, destinations, filepath.Join(root, "fresh-authority-quarantine")); err != nil {
		t.Fatal(err)
	}
	cfg.HashiCorpAuthorityDestinationDirectories = destinations
	if err := os.RemoveAll(cfg.AuthorityDestinationDirectory); err != nil {
		t.Fatal(err)
	}
	r := &MigrationRollout{cfg: cfg}
	bundle, err := r.validateBundleWithoutTarget()
	if err != nil {
		t.Fatalf("fresh first-start bundle rejected without prepared authority.db: %v", err)
	}
	if bundle.Authority.MigrationID == "" || bundle.Native.MigrationID == "" {
		t.Fatalf("fresh first-start bundle returned incomplete identity: %+v", bundle)
	}
}

func TestMigrationRolloutFirstStartRollsBackFreshAuthorityRoots(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	root := filepath.Dir(cfg.StatePath)
	cfg.HashiCorpConversionReceiptPath = filepath.Join(root, "receipt.json")
	cfg.HashiCorpFirstStartRestoreBundlePath = filepath.Join(root, "first-start-bundle.json")
	cfg.HashiCorpFirstStartSeedInventoryPath = filepath.Join(root, "seed-inventory.json")
	target, err := clusterauthority.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	destinations := make(map[string]string, len(target.Members))
	quarantines := make(map[string]string, len(target.Members))
	for _, member := range target.Members {
		destinations[member.NodeID] = filepath.Join(root, "fresh-authority", member.NodeID)
		quarantines[member.NodeID] = filepath.Join(root, "fresh-authority-quarantine", member.NodeID)
	}
	if err := clusterauthority.PrepareHashiCorpAuthorityRootSet(cfg.AuthoritySourceDirectory, target, destinations, filepath.Join(root, "staging-quarantine")); err != nil {
		t.Fatal(err)
	}
	cfg.HashiCorpAuthorityDestinationDirectories = destinations
	cfg.HashiCorpAuthorityQuarantineDirectories = quarantines
	if err := os.RemoveAll(cfg.AuthorityDestinationDirectory); err != nil {
		t.Fatal(err)
	}
	authorityManifest, err := clusterauthority.LoadAuthorityMigrationManifest(cfg.AuthoritySourceDirectory)
	if err != nil {
		t.Fatal(err)
	}
	state := migrationRolloutState{AuthorityMigrationID: authorityManifest.MigrationID, HashiCorpTargetID: target.MigrationID, HashiCorpTargetDigest: target.TargetDigest, Destination: cfg.Destination}
	r := &MigrationRollout{cfg: cfg}
	if _, err := r.rollbackAuthorityManifest(state); err != nil {
		t.Fatalf("fresh rollback manifest preflight rejected: %v", err)
	}
	if err := r.quarantineAuthorityDestination(state); err != nil {
		t.Fatalf("fresh rollback quarantine failed: %v", err)
	}
	if _, err := r.rollbackAuthorityManifest(state); err != nil {
		t.Fatalf("fresh rollback retry manifest preflight rejected: %v", err)
	}
	for _, member := range target.Members {
		if _, err := os.Lstat(destinations[member.NodeID]); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("fresh destination %s remains: %v", member.NodeID, err)
		}
		if _, err := os.Lstat(quarantines[member.NodeID]); err != nil {
			t.Fatalf("fresh quarantine %s missing: %v", member.NodeID, err)
		}
	}
}

func TestMigrationRolloutFirstStartHoldSetFailsClosedOnDrift(t *testing.T) {
	root := t.TempDir()
	destinations := map[string]string{"target-a": filepath.Join(root, "target-a"), "target-b": filepath.Join(root, "target-b")}
	hold := clusterauthority.HashiCorpFirstStartActivationHold{
		Format:               "compactfs-hashicorp-first-start-activation-hold",
		FormatVersion:        1,
		RolloutMigrationID:   strings.Repeat("a", 32),
		AuthorityMigrationID: strings.Repeat("b", 32),
		TargetMigrationID:    strings.Repeat("c", 32),
		TargetDigest:         strings.Repeat("d", 64),
		BundleSHA256:         strings.Repeat("e", 64),
		SeedInventorySHA256:  strings.Repeat("f", 64),
		CreatedAt:            "2026-12-01T00:00:00Z",
	}
	for _, directory := range destinations {
		if err := os.MkdirAll(directory, 0700); err != nil {
			t.Fatal(err)
		}
		if err := clusterauthority.PublishHashiCorpFirstStartActivationHold(directory, hold); err != nil {
			t.Fatal(err)
		}
	}
	authorityManifest := clusterauthority.AuthorityMigrationManifest{MigrationID: hold.AuthorityMigrationID}
	target := clusterauthority.HashiCorpTargetManifest{MigrationID: hold.TargetMigrationID, TargetDigest: hold.TargetDigest}
	state := migrationRolloutState{
		MigrationID: hold.RolloutMigrationID, AuthorityMigrationID: hold.AuthorityMigrationID,
		HashiCorpTargetID: hold.TargetMigrationID, HashiCorpTargetDigest: hold.TargetDigest,
		HashiCorpFirstStartBundleSHA256: hold.BundleSHA256, HashiCorpFirstStartSeedSHA256: hold.SeedInventorySHA256,
		UpdatedAt: "2026-12-01T00:00:05Z",
	}
	r := &MigrationRollout{}
	got, found, err := r.loadHashiCorpFirstStartHoldSet(destinations, state, authorityManifest, target)
	if err != nil || !found || got.CreatedAt != hold.CreatedAt {
		t.Fatalf("load common hold: found=%t hold=%+v err=%v", found, got, err)
	}
	drifted := hold
	drifted.CreatedAt = "2026-12-01T00:00:01Z"
	if err := os.Remove(clusterauthority.HashiCorpFirstStartActivationHoldPath(destinations["target-b"])); err != nil {
		t.Fatal(err)
	}
	if err := clusterauthority.PublishHashiCorpFirstStartActivationHold(destinations["target-b"], drifted); err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.loadHashiCorpFirstStartHoldSet(destinations, state, authorityManifest, target); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("per-member hold drift accepted: %v", err)
	}
}

func TestMigrationRolloutFirstStartFailsBeforeStateWhenBundleMissing(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	root := filepath.Dir(cfg.StatePath)
	cfg.HashiCorpConversionReceiptPath = filepath.Join(root, "missing-receipt.json")
	cfg.HashiCorpFirstStartRestoreBundlePath = filepath.Join(root, "missing-first-start-bundle.json")
	cfg.HashiCorpFirstStartSeedInventoryPath = filepath.Join(root, "missing-seed-inventory.json")
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err == nil {
		t.Fatal("first-start rollout advanced without conversion evidence")
	}
	if _, statErr := os.Stat(cfg.StatePath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("first-start preflight wrote rollout state: %v", statErr)
	}
}

func TestMigrationRolloutRequiresPerMemberAuthorityDestinationsForReceipt(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	cfg.HashiCorpConversionReceiptPath = filepath.Join(filepath.Dir(cfg.StatePath), "receipt.json")
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRollout) {
		t.Fatalf("multi-member receipt rollout accepted without runtime map: %v", err)
	}
}

func TestMigrationRolloutValidatesPerMemberAuthorityDestinations(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	target, err := clusterauthority.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(filepath.Dir(cfg.StatePath), "authority-runtimes")
	destinations := make(map[string]string, len(target.Members))
	for _, member := range target.Members {
		destinations[member.NodeID] = filepath.Join(root, member.NodeID)
	}
	r := &MigrationRollout{cfg: cfg}
	r.cfg.HashiCorpAuthorityDestinationDirectories = destinations
	resolved, err := r.hashiCorpAuthorityDestinationDirectories(target)
	if err != nil || len(resolved) != len(destinations) {
		t.Fatalf("valid runtime map rejected: resolved=%v err=%v", resolved, err)
	}
	delete(destinations, target.Members[0].NodeID)
	if _, err := r.hashiCorpAuthorityDestinationDirectories(target); !errors.Is(err, ErrMigrationRollout) {
		t.Fatalf("missing runtime member accepted: %v", err)
	}
	destinations[target.Members[0].NodeID] = destinations[target.Members[1].NodeID]
	if _, err := r.hashiCorpAuthorityDestinationDirectories(target); !errors.Is(err, ErrMigrationRollout) {
		t.Fatalf("aliased runtime directories accepted: %v", err)
	}
	destinations[target.Members[0].NodeID] = filepath.Join(root, target.Members[0].NodeID)
	destinations["unknown"] = filepath.Join(root, "unknown")
	if _, err := r.hashiCorpAuthorityDestinationDirectories(target); !errors.Is(err, ErrMigrationRollout) {
		t.Fatalf("unknown runtime member accepted: %v", err)
	}
	delete(destinations, "unknown")
	// Parent/child roots are as unsafe as exact aliases: moving the parent
	// during per-member rollback would also move the child runtime.
	destinations[target.Members[0].NodeID] = root
	destinations[target.Members[1].NodeID] = filepath.Join(root, "nested")
	if _, err := r.hashiCorpAuthorityDestinationDirectories(target); !errors.Is(err, ErrMigrationRollout) || !strings.Contains(err.Error(), "overlap") {
		t.Fatalf("overlapping runtime directories accepted: %v", err)
	}
	destinations[target.Members[0].NodeID] = filepath.Join(root, target.Members[0].NodeID)
	destinations[target.Members[1].NodeID] = filepath.Join(root, target.Members[1].NodeID)
	r.cfg.HashiCorpAuthorityDestinationDirectories = destinations
	r.cfg.HashiCorpAuthorityQuarantineDirectories = map[string]string{
		target.Members[0].NodeID: filepath.Join(root, "quarantine", target.Members[0].NodeID),
		target.Members[1].NodeID: filepath.Join(root, "quarantine", target.Members[1].NodeID),
		target.Members[2].NodeID: filepath.Join(root, "quarantine", target.Members[2].NodeID),
	}
	quarantines := r.cfg.HashiCorpAuthorityQuarantineDirectories
	quarantines[target.Members[1].NodeID] = filepath.Join(root, "quarantine")
	if _, err := r.hashiCorpAuthorityQuarantineDirectories(target, destinations); !errors.Is(err, ErrMigrationRollout) || !strings.Contains(err.Error(), "overlap") {
		t.Fatalf("overlapping quarantine directories accepted: %v", err)
	}
	quarantines[target.Members[1].NodeID] = filepath.Join(root, "quarantine", target.Members[1].NodeID)
	quarantines[target.Members[0].NodeID] = destinations[target.Members[1].NodeID]
	if _, err := r.hashiCorpAuthorityQuarantineDirectories(target, destinations); !errors.Is(err, ErrMigrationRollout) || !strings.Contains(err.Error(), "overlaps destination") {
		t.Fatalf("quarantine/destination overlap accepted: %v", err)
	}
}

func TestMigrationRolloutPreflightsRuntimeManifestsBeforePromotion(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	target, err := clusterauthority.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	authorityManifest, err := clusterauthority.LoadAuthorityMigrationManifest(cfg.AuthorityDestinationDirectory)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(authorityManifest)
	if err != nil {
		t.Fatal(err)
	}
	destinations := make(map[string]string, len(target.Members))
	quarantines := make(map[string]string, len(target.Members))
	for index, member := range target.Members {
		directory := filepath.Join(filepath.Dir(cfg.StatePath), "runtime", member.NodeID)
		if index == 0 {
			directory = cfg.AuthorityDestinationDirectory
		}
		if err := os.MkdirAll(directory, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(directory, "authority-migration.json"), raw, 0600); err != nil {
			t.Fatal(err)
		}
		destinations[member.NodeID] = directory
		quarantines[member.NodeID] = filepath.Join(filepath.Dir(cfg.StatePath), "quarantine", member.NodeID)
		if index == 0 {
			quarantines[member.NodeID] = cfg.AuthorityQuarantineDirectory
		}
	}
	r := &MigrationRollout{cfg: cfg}
	r.cfg.HashiCorpAuthorityDestinationDirectories = destinations
	r.cfg.HashiCorpAuthorityQuarantineDirectories = quarantines
	if err := r.validateHashiCorpAuthorityDestinationManifests(authorityManifest, target); err != nil {
		t.Fatalf("matching runtime manifests rejected: %v", err)
	}
	if err := os.Remove(filepath.Join(destinations[target.Members[0].NodeID], "authority-migration.json")); err != nil {
		t.Fatal(err)
	}
	if err := r.validateHashiCorpAuthorityDestinationManifests(authorityManifest, target); !errors.Is(err, ErrMigrationRollout) {
		t.Fatalf("missing runtime manifest accepted: %v", err)
	}
}

func TestMigrationRolloutBindsReceiptToNativeManifest(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	manifest, err := readNativeMigrationManifest(cfg.NativeManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	domains := make([]clusterauthority.AuthorityConversionDomain, 0, len(manifest.Domains))
	for _, domain := range manifest.Domains {
		domains = append(domains, clusterauthority.AuthorityConversionDomain{Domain: domain.Name, Applied: domain.Applied, Bytes: domain.Size, Mode: domain.Mode, SHA256: domain.SHA256})
	}
	receipt := clusterauthority.AuthorityConversionReceipt{NativeManifestDigest: hex.EncodeToString(sum[:]), NativeDomains: domains}
	r := &MigrationRollout{cfg: cfg}
	if err := r.validateHashiCorpReceiptNativeManifest(receipt); err != nil {
		t.Fatalf("matching native manifest rejected: %v", err)
	}
	receipt.NativeManifestDigest = strings.Repeat("0", sha256.Size*2)
	if err := r.validateHashiCorpReceiptNativeManifest(receipt); !errors.Is(err, ErrMigrationRollout) {
		t.Fatalf("native manifest drift accepted: %v", err)
	}
}

func TestMigrationRolloutRejectsOmittedConversionReceiptAfterDurableBinding(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("initial state exists=%t err=%v", exists, err)
	}
	state.HashiCorpConversionReceiptRequired = true
	state.HashiCorpConversionReceiptSHA256 = strings.Repeat("a", sha256.Size*2)
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("omitted conversion receipt accepted on resume: %v", err)
	}
}

func TestMigrationRolloutRejectsMissingBoundConversionReceiptOnResume(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("initial state exists=%t err=%v", exists, err)
	}
	r.cfg.HashiCorpConversionReceiptPath = filepath.Join(filepath.Dir(cfg.StatePath), "missing-receipt.json")
	state.HashiCorpConversionReceiptRequired = true
	state.HashiCorpConversionReceiptSHA256 = strings.Repeat("b", sha256.Size*2)
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("missing bound conversion receipt accepted on resume: %v", err)
	}
}

func TestMigrationRolloutMigratesLegacyStateVersionOnWrite(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || state.FormatVersion != migrationRolloutVersion {
		t.Fatalf("initial state version=%d exists=%t err=%v", state.FormatVersion, exists, err)
	}
	state.FormatVersion = migrationRolloutLegacyVersion
	state.HashiCorpTargetTransferStarted = false
	state.RollbackOriginPhase = ""
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfg.StatePath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	legacy, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || legacy.FormatVersion != migrationRolloutLegacyVersion {
		t.Fatalf("legacy state read version=%d exists=%t err=%v", legacy.FormatVersion, exists, err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	migrated, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || migrated.FormatVersion != migrationRolloutVersion {
		t.Fatalf("migrated state version=%d exists=%t err=%v", migrated.FormatVersion, exists, err)
	}
}

func TestMigrationRolloutMigratesVersion2StateOnWrite(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("initial state exists=%t err=%v", exists, err)
	}
	state.FormatVersion = migrationRolloutVersionV2
	state.StartAttempted = false
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfg.StatePath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	legacy, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || legacy.FormatVersion != migrationRolloutVersionV2 {
		t.Fatalf("version-2 state read version=%d exists=%t err=%v", legacy.FormatVersion, exists, err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	migrated, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || migrated.FormatVersion != migrationRolloutVersion {
		t.Fatalf("version-2 state was not upgraded: version=%d exists=%t err=%v", migrated.FormatVersion, exists, err)
	}
}

func TestMigrationRolloutInfersStartAttemptForLegacyTargetState(t *testing.T) {
	for _, version := range []uint32{migrationRolloutLegacyVersion, migrationRolloutVersionV2} {
		t.Run(strconv.FormatUint(uint64(version), 10), func(t *testing.T) {
			cfg := newMigrationRolloutFixture(t)
			r, err := NewMigrationRollout(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := r.Step(t.Context()); err != nil {
				t.Fatal(err)
			}
			state, exists, err := readMigrationRolloutState(cfg.StatePath)
			if err != nil || !exists {
				t.Fatalf("initial state exists=%t err=%v", exists, err)
			}
			state.FormatVersion = version
			state.Phase = migrationRolloutPhaseTarget
			state.StartAttempted = false
			raw, err := json.Marshal(state)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(cfg.StatePath, raw, 0600); err != nil {
				t.Fatal(err)
			}
			legacy, exists, err := readMigrationRolloutState(cfg.StatePath)
			if err != nil || !exists || !legacy.StartAttempted || legacy.FormatVersion != version {
				t.Fatalf("legacy target normalization exists=%t state=%+v err=%v", exists, legacy, err)
			}
			if err := writeMigrationRolloutState(cfg.StatePath, legacy); err != nil {
				t.Fatal(err)
			}
			migrated, exists, err := readMigrationRolloutState(cfg.StatePath)
			if err != nil || !exists || migrated.FormatVersion != migrationRolloutVersion || !migrated.StartAttempted {
				t.Fatalf("legacy target was not upgraded with marker: exists=%t state=%+v err=%v", exists, migrated, err)
			}
		})
	}
}

func TestMigrationRolloutRejectsImpossibleStartAttemptMarker(t *testing.T) {
	cases := []struct {
		name   string
		phase  string
		marker bool
	}{
		{name: "prepared-with-marker", phase: migrationRolloutPhaseReady, marker: true},
		{name: "stopping-with-marker", phase: migrationRolloutPhaseStop, marker: true},
		{name: "fencing-with-marker", phase: migrationRolloutPhaseFence, marker: true},
		{name: "target-without-marker", phase: migrationRolloutPhaseTarget, marker: false},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			cfg := newMigrationRolloutFixture(t)
			r, err := NewMigrationRollout(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := r.Step(t.Context()); err != nil {
				t.Fatal(err)
			}
			state, exists, err := readMigrationRolloutState(cfg.StatePath)
			if err != nil || !exists {
				t.Fatalf("initial state exists=%t err=%v", exists, err)
			}
			state.Phase = test.phase
			state.StartAttempted = test.marker
			state.Proof = MigrationTargetProof{}
			state.ProofSHA256 = ""
			raw, err := json.Marshal(state)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(cfg.StatePath, raw, 0600); err != nil {
				t.Fatal(err)
			}
			if _, _, err := readMigrationRolloutState(cfg.StatePath); !errors.Is(err, ErrMigrationRolloutState) {
				t.Fatalf("impossible %s marker accepted: %v", test.phase, err)
			}
		})
	}
}

func TestMigrationRolloutRejectsServingStateWithoutStartAttemptMarker(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	if done, err := r.Step(t.Context()); err != nil || !done {
		t.Fatalf("target confirmation done=%t err=%v", done, err)
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || state.Phase != migrationRolloutPhaseServe {
		t.Fatalf("serving state exists=%t state=%+v err=%v", exists, state, err)
	}
	state.StartAttempted = false
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfg.StatePath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readMigrationRolloutState(cfg.StatePath); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("serving state without start marker accepted: %v", err)
	}
}

func TestMigrationRolloutRejectsLegacyRollbackWithoutOrigin(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	state, _, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	state.FormatVersion = migrationRolloutLegacyVersion
	state.Phase = migrationRolloutPhaseRoll
	state.RollbackOriginPhase = ""
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfg.StatePath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readMigrationRolloutState(cfg.StatePath); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("legacy rollback without origin accepted: %v", err)
	}
}

func TestMigrationRolloutPersistsPhasesAndProof(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		done, err := r.Step(t.Context())
		if err != nil || done {
			t.Fatalf("step %d done=%t err=%v", i, done, err)
		}
	}
	done, err := r.Step(t.Context())
	if err != nil || !done {
		t.Fatalf("target step done=%t err=%v", done, err)
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("state exists=%t err=%v", exists, err)
	}
	if state.Phase != migrationRolloutPhaseServe || state.Proof.AcceptedWrites != 0 || state.ProofSHA256 == "" {
		t.Fatalf("unexpected serving state=%+v", state)
	}
	status, statusExists, err := r.Status()
	if err != nil || !statusExists || status.Phase != migrationRolloutPhaseServe || status.MigrationID != state.MigrationID {
		t.Fatalf("unexpected rollout status exists=%t status=%+v err=%v", statusExists, status, err)
	}
	log, err := os.ReadFile(filepath.Join(filepath.Dir(cfg.StatePath), "commands.log"))
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(string(log)); got != strings.Join([]string{migrationRolloutPhaseStop, migrationRolloutPhaseFence, migrationRolloutPhaseStart, migrationRolloutPhaseTarget}, "\n") {
		t.Fatalf("command phases=%q", got)
	}
	resumed, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if done, err := resumed.Step(t.Context()); err != nil || !done {
		t.Fatalf("serving resume done=%t err=%v", done, err)
	}
}

func TestMigrationRolloutRequiresHashiCorpTargetReadback(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	t.Setenv("CPFS_MIGRATION_TEST_MISSING_TARGET_READBACK", "1")
	if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("missing HashiCorp target readback accepted: %v", err)
	}
	state, _, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || state.Phase != migrationRolloutPhaseTarget {
		t.Fatalf("missing readback advanced rollout: phase=%q err=%v", state.Phase, err)
	}
}

func TestMigrationRolloutFirstStartActivationReadbackRejectsDrift(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r := &MigrationRollout{cfg: cfg}
	authority, err := clusterauthority.LoadAuthorityMigrationManifest(cfg.AuthorityDestinationDirectory)
	if err != nil {
		t.Fatal(err)
	}
	target, err := clusterauthority.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	state := migrationRolloutState{
		AuthorityMigrationID:  authority.MigrationID,
		HashiCorpTargetID:     target.MigrationID,
		HashiCorpTargetDigest: target.TargetDigest,
		Destination:           cfg.Destination,
	}
	_, digest, err := r.inspectHashiCorpTargetReadback(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.validateHashiCorpTargetReadback(state, digest); err != nil {
		t.Fatalf("unchanged first-start readback rejected: %v", err)
	}
	for _, directory := range cfg.HashiCorpTargetStateDirectories {
		path := filepath.Join(directory, "raft.db")
		if err := os.WriteFile(path, []byte("drifted-after-completion"), 0600); err != nil {
			t.Fatal(err)
		}
		break
	}
	if err := r.validateHashiCorpTargetReadback(state, digest); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("post-completion target drift accepted: %v", err)
	}
}

func TestMigrationRolloutRejectsHashiCorpTargetReadbackTamper(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	t.Setenv("CPFS_MIGRATION_TEST_TAMPER_TARGET_READBACK", "1")
	if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("tampered HashiCorp target readback accepted: %v", err)
	}
	state, _, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || state.Phase != migrationRolloutPhaseTarget {
		t.Fatalf("tampered readback advanced rollout: phase=%q err=%v", state.Phase, err)
	}
}

func TestMigrationRolloutAcceptsOpenedRaftStoreReadback(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	t.Setenv("CPFS_MIGRATION_TEST_MUTATE_RAFT_BEFORE_PROOF", "1")
	if done, err := r.Step(t.Context()); err != nil || !done {
		t.Fatalf("opened raft store readback rejected: done=%t err=%v", done, err)
	}
}

func TestMigrationRolloutRejectsTargetIdentityOrBootstrapTamper(t *testing.T) {
	for _, test := range []struct {
		name string
		env  string
	}{
		{name: "identity", env: "CPFS_MIGRATION_TEST_TAMPER_IDENTITY_BEFORE_PROOF"},
		{name: "bootstrap", env: "CPFS_MIGRATION_TEST_TAMPER_BOOTSTRAP_BEFORE_PROOF"},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := newMigrationRolloutFixture(t)
			r, err := NewMigrationRollout(cfg)
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 4; i++ {
				if _, err := r.Step(t.Context()); err != nil {
					t.Fatalf("step %d: %v", i, err)
				}
			}
			t.Setenv(test.env, "1")
			if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRolloutProof) {
				t.Fatalf("%s tamper accepted: %v", test.name, err)
			}
			state, _, err := readMigrationRolloutState(cfg.StatePath)
			if err != nil || state.Phase != migrationRolloutPhaseTarget {
				t.Fatalf("%s tamper advanced rollout: phase=%q err=%v", test.name, state.Phase, err)
			}
		})
	}
}

func TestMigrationTargetProofV2RemainsValidForNonHashiCorp(t *testing.T) {
	state := migrationRolloutState{MigrationID: "migration", AuthorityMigrationID: "authority", NativeMigrationID: "native",
		Destination: clusterauthority.MigrationEngine{Engine: clusterauthority.EnginePairedAuthority, Version: 1}}
	proof := MigrationTargetProof{Format: migrationProofFormat, FormatVersion: migrationProofVersionV2,
		MigrationID: state.MigrationID, AuthorityMigrationID: state.AuthorityMigrationID, NativeMigrationID: state.NativeMigrationID,
		Destination: state.Destination, TargetIdentity: "target", Evidence: MigrationEvidenceDigests{
			MetaQuiesce: strings.Repeat("a", 64), AuthQuiesce: strings.Repeat("b", 64), NativeDrain: strings.Repeat("c", 64),
		}}
	if err := validateMigrationTargetProof(proof, state); err != nil {
		t.Fatalf("non-HashiCorp v2 proof rejected: %v", err)
	}
}

func TestNewMigrationRolloutRejectsStateEvidenceAlias(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	cfg.StatePath = filepath.Join(filepath.Dir(cfg.MetaQuiesceEvidencePath), ".", filepath.Base(cfg.MetaQuiesceEvidencePath))
	if _, err := NewMigrationRollout(cfg); !errors.Is(err, ErrMigrationRollout) || !strings.Contains(err.Error(), "aliases") {
		t.Fatalf("state/evidence alias err=%v, want ErrMigrationRollout alias rejection", err)
	}
}

func TestMigrationRolloutRetriesPersistedIntentAndRejectsBadProof(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CPFS_MIGRATION_TEST_FAIL_PHASE", migrationRolloutPhaseFence)
	if _, err := r.Step(t.Context()); err == nil {
		t.Fatal("fence failure was accepted")
	}
	state, _, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || state.Phase != migrationRolloutPhaseFence {
		t.Fatalf("intent not persisted phase=%q err=%v", state.Phase, err)
	}
	t.Setenv("CPFS_MIGRATION_TEST_FAIL_PHASE", "")
	r, err = NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CPFS_MIGRATION_TEST_ACCEPTED_WRITES", "1")
	if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("bad proof err=%v", err)
	}
	state, _, err = readMigrationRolloutState(cfg.StatePath)
	if err != nil || state.Phase != migrationRolloutPhaseTarget {
		t.Fatalf("bad proof advanced phase=%q err=%v", state.Phase, err)
	}
	t.Setenv("CPFS_MIGRATION_TEST_ACCEPTED_WRITES", "0")
	t.Setenv("CPFS_MIGRATION_TEST_MISSING_EVIDENCE", "1")
	if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("missing evidence proof err=%v", err)
	}
	t.Setenv("CPFS_MIGRATION_TEST_MISSING_EVIDENCE", "")
	if done, err := r.Step(t.Context()); err != nil || !done {
		t.Fatalf("corrected proof done=%t err=%v", done, err)
	}
}

func TestMigrationRolloutRequiresFenceEvidenceBeforeStart(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CPFS_MIGRATION_TEST_MISSING_FENCE_EVIDENCE", "1")
	if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("exit-zero fence without service evidence was accepted: %v", err)
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || state.Phase != migrationRolloutPhaseFence {
		t.Fatalf("fence phase advanced without evidence: exists=%t phase=%q err=%v", exists, state.Phase, err)
	}
	log, err := os.ReadFile(filepath.Join(filepath.Dir(cfg.StatePath), "commands.log"))
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(string(log)); got != strings.Join([]string{migrationRolloutPhaseStop, migrationRolloutPhaseFence}, "\n") {
		t.Fatalf("start ran after missing fence evidence: %q", got)
	}
	t.Setenv("CPFS_MIGRATION_TEST_MISSING_FENCE_EVIDENCE", "")
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	state, _, err = readMigrationRolloutState(cfg.StatePath)
	if err != nil || state.Phase != migrationRolloutPhaseStart {
		t.Fatalf("valid fence evidence did not advance to starting: phase=%q err=%v", state.Phase, err)
	}
}

func TestMigrationRolloutRevalidatesFenceEvidenceOnStartingResume(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || state.Phase != migrationRolloutPhaseStart {
		t.Fatalf("starting intent was not persisted: exists=%t state=%+v err=%v", exists, state, err)
	}
	if err := os.WriteFile(cfg.MetaQuiesceEvidencePath, []byte("{}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("tampered fence evidence allowed start: %v", err)
	}
	state, exists, err = readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || state.Phase != migrationRolloutPhaseStart {
		t.Fatalf("tampered evidence changed starting intent: exists=%t state=%+v err=%v", exists, state, err)
	}
	log, err := os.ReadFile(filepath.Join(filepath.Dir(cfg.StatePath), "commands.log"))
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(string(log)); got != strings.Join([]string{migrationRolloutPhaseStop, migrationRolloutPhaseFence}, "\n") {
		t.Fatalf("target start ran after evidence tamper: %q", got)
	}
}

func TestMigrationRolloutRejectsExecutableReplacementBeforeCommand(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	root := filepath.Dir(cfg.StatePath)
	commandLink := filepath.Join(root, "stop-command")
	if err := os.Symlink(os.Args[0], commandLink); err != nil {
		t.Fatal(err)
	}
	cfg.StopCommand = []string{commandLink, "-test.run=^TestMigrationRolloutCommandHelper$"}
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(commandLink); err != nil {
		t.Fatal(err)
	}
	shell, err := exec.LookPath("sh")
	if err != nil {
		t.Skipf("shell unavailable: %v", err)
	}
	if err := os.Symlink(shell, commandLink); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRollout) {
		t.Fatalf("replacement executable was accepted: %v", err)
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || state.Phase != migrationRolloutPhaseStop {
		t.Fatalf("replacement advanced rollout phase: exists=%t phase=%q err=%v", exists, state.Phase, err)
	}
}

func TestMigrationRolloutResumesStoppingIntent(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("state exists=%t err=%v", exists, err)
	}
	state.Phase = migrationRolloutPhaseStop
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	if done, err := r.Step(t.Context()); err != nil || done {
		t.Fatalf("stopping resume done=%t err=%v", done, err)
	}
	state, _, err = readMigrationRolloutState(cfg.StatePath)
	if err != nil || state.Phase != migrationRolloutPhaseFence {
		t.Fatalf("stopping resume phase=%q err=%v", state.Phase, err)
	}
}

func TestMigrationRolloutRejectsChangedHashiCorpSourceOnStoppingResume(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	sourceInventory := cfg.HashiCorpTargetInventoryPath
	sourceDirs := cfg.HashiCorpTargetStateDirectories
	destinationRoot := filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-stopping-destination")
	destinationDirs := make(map[string]string, len(sourceDirs))
	for node := range sourceDirs {
		destinationDirs[node] = filepath.Join(destinationRoot, node)
	}
	cfg.HashiCorpTargetSourceInventoryPath = sourceInventory
	cfg.HashiCorpTargetSourceStateDirectories = sourceDirs
	cfg.HashiCorpTargetStateDirectories = destinationDirs
	cfg.HashiCorpTargetInventoryPath = filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-stopping-inventory.json")
	cfg.HashiCorpTargetQuarantineDirectory = filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-stopping-quarantine")
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("state exists=%t err=%v", exists, err)
	}
	state.Phase = migrationRolloutPhaseStop
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	logBefore, err := os.ReadFile(os.Getenv("CPFS_MIGRATION_TEST_LOG"))
	if err != nil {
		t.Fatal(err)
	}
	var sourceDir string
	for _, directory := range sourceDirs {
		sourceDir = directory
		break
	}
	if sourceDir == "" {
		t.Fatal("source state directories are empty")
	}
	if err := os.WriteFile(filepath.Join(sourceDir, "raft.db"), []byte("changed-during-stopping-resume"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRollout) {
		t.Fatalf("changed source state was accepted on stopping resume: %v", err)
	}
	state, exists, err = readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || state.Phase != migrationRolloutPhaseStop {
		t.Fatalf("stopping intent changed after source rejection: exists=%t phase=%q err=%v", exists, state.Phase, err)
	}
	logAfter, err := os.ReadFile(os.Getenv("CPFS_MIGRATION_TEST_LOG"))
	if err != nil {
		t.Fatal(err)
	}
	if string(logAfter) != string(logBefore) {
		t.Fatalf("stop command ran after stopping-resume preflight: before=%q after=%q", logBefore, logAfter)
	}
}

func TestMigrationRolloutRejectsChangedHashiCorpSourceOnFenceResume(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	sourceInventory := cfg.HashiCorpTargetInventoryPath
	sourceDirs := cfg.HashiCorpTargetStateDirectories
	destinationRoot := filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-fence-destination")
	destinationDirs := make(map[string]string, len(sourceDirs))
	for node := range sourceDirs {
		destinationDirs[node] = filepath.Join(destinationRoot, node)
	}
	cfg.HashiCorpTargetSourceInventoryPath = sourceInventory
	cfg.HashiCorpTargetSourceStateDirectories = sourceDirs
	cfg.HashiCorpTargetStateDirectories = destinationDirs
	cfg.HashiCorpTargetInventoryPath = filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-fence-inventory.json")
	cfg.HashiCorpTargetQuarantineDirectory = filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-fence-quarantine")
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || state.Phase != migrationRolloutPhaseFence {
		t.Fatalf("fence intent exists=%t phase=%q err=%v", exists, state.Phase, err)
	}
	logBefore, err := os.ReadFile(os.Getenv("CPFS_MIGRATION_TEST_LOG"))
	if err != nil {
		t.Fatal(err)
	}
	var sourceDir string
	for _, directory := range sourceDirs {
		sourceDir = directory
		break
	}
	if sourceDir == "" {
		t.Fatal("source state directories are empty")
	}
	if err := os.WriteFile(filepath.Join(sourceDir, "raft.db"), []byte("changed-during-fence-resume"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRollout) {
		t.Fatalf("changed source state was accepted on fence resume: %v", err)
	}
	state, exists, err = readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || state.Phase != migrationRolloutPhaseFence {
		t.Fatalf("fencing intent changed after source rejection: exists=%t phase=%q err=%v", exists, state.Phase, err)
	}
	logAfter, err := os.ReadFile(os.Getenv("CPFS_MIGRATION_TEST_LOG"))
	if err != nil {
		t.Fatal(err)
	}
	if string(logAfter) != string(logBefore) {
		t.Fatalf("fence command ran after fencing-resume preflight: before=%q after=%q", logBefore, logAfter)
	}
}

func TestMigrationRolloutStepResumesRollbackIntent(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("state exists=%t err=%v", exists, err)
	}
	// Simulate a process crash after rollback_in_progress was persisted but
	// before the rollback command/quarantine sequence completed.
	state.RollbackOriginPhase = migrationRolloutPhaseTarget
	state.Phase = migrationRolloutPhaseRoll
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	resumed, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	done, err := resumed.Step(t.Context())
	if err != nil || !done {
		t.Fatalf("rollback resume done=%t err=%v", done, err)
	}
	state, _, err = readMigrationRolloutState(cfg.StatePath)
	if err != nil || state.Phase != migrationRolloutPhaseClosed {
		t.Fatalf("rollback resume phase=%q err=%v", state.Phase, err)
	}
	if _, err := os.Stat(cfg.AuthorityQuarantineDirectory); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(cfg.NativeQuarantineDirectory); err != nil {
		t.Fatal(err)
	}
	log, err := os.ReadFile(filepath.Join(filepath.Dir(cfg.StatePath), "commands.log"))
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(string(log)); got != strings.Join([]string{migrationRolloutPhaseStop, migrationRolloutPhaseFence, migrationRolloutPhaseStart, migrationRolloutPhaseRoll}, "\n") {
		t.Fatalf("command phases=%q", got)
	}
}

func TestMigrationRolloutStepResumesAfterAuthorityQuarantine(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("state exists=%t err=%v", exists, err)
	}
	state.RollbackOriginPhase = migrationRolloutPhaseTarget
	state.Phase = migrationRolloutPhaseRoll
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	// Simulate a crash after the rollback proof was accepted and the Authority
	// destination was renamed into quarantine, but before the native quarantine
	// and the final rolled_back state. The prepared destination is now absent.
	if _, err := clusterauthority.RollbackAuthorityMigration(cfg.AuthorityDestinationDirectory, cfg.AuthorityQuarantineDirectory); err != nil {
		t.Fatalf("simulate partial rollback: %v", err)
	}
	if _, err := os.Lstat(cfg.AuthorityDestinationDirectory); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Authority destination still present after simulated quarantine: %v", err)
	}
	resumed, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	done, err := resumed.Step(t.Context())
	if err != nil || !done {
		t.Fatalf("partial rollback resume done=%t err=%v", done, err)
	}
	state, _, err = readMigrationRolloutState(cfg.StatePath)
	if err != nil || state.Phase != migrationRolloutPhaseClosed {
		t.Fatalf("partial rollback resume phase=%q err=%v", state.Phase, err)
	}
	if _, err := os.Stat(cfg.NativeQuarantineDirectory); err != nil {
		t.Fatalf("native quarantine after resume: %v", err)
	}
}

func TestMigrationRolloutStepResumesAfterBothQuarantines(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("state exists=%t err=%v", exists, err)
	}
	state.RollbackOriginPhase = migrationRolloutPhaseTarget
	state.Phase = migrationRolloutPhaseRoll
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	// Simulate a crash after both destination renames succeeded but before the
	// final rolled_back write. A resume must verify both quarantine manifests
	// instead of inventing work or rejecting the missing destinations.
	if _, err := clusterauthority.RollbackAuthorityMigration(cfg.AuthorityDestinationDirectory, cfg.AuthorityQuarantineDirectory); err != nil {
		t.Fatal(err)
	}
	if _, err := RollbackNativeMigration(cfg.NativeDestinationDirectory, cfg.NativeQuarantineDirectory); err != nil {
		t.Fatal(err)
	}
	resumed, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	done, err := resumed.Step(t.Context())
	if err != nil || !done {
		t.Fatalf("completed-quarantine resume done=%t err=%v", done, err)
	}
	if state, _, err = readMigrationRolloutState(cfg.StatePath); err != nil || state.Phase != migrationRolloutPhaseClosed {
		t.Fatalf("completed-quarantine resume phase=%q err=%v", state.Phase, err)
	}
}

func TestMigrationRolloutResumeRejectsAbsentDestinationsWithoutQuarantine(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("state exists=%t err=%v", exists, err)
	}
	state.RollbackOriginPhase = migrationRolloutPhaseTarget
	state.Phase = migrationRolloutPhaseRoll
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	// Losing the prepared destination without a corresponding quarantine is not
	// evidence that it was rolled back. Both the Authority and the native
	// destination checks must refuse to invent completion.
	if err := os.RemoveAll(cfg.AuthorityDestinationDirectory); err != nil {
		t.Fatal(err)
	}
	if err := r.quarantineAuthorityDestination(state); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("absent Authority destination without quarantine err=%v", err)
	}
	if err := os.RemoveAll(cfg.NativeDestinationDirectory); err != nil {
		t.Fatal(err)
	}
	if err := r.quarantineNativeDestination(state); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("absent native destination without quarantine err=%v", err)
	}
}

func TestMigrationRolloutRejectsQuarantineFromAnotherMigration(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("state exists=%t err=%v", exists, err)
	}
	// Move both destinations aside, then hand the coordinator a quarantine
	// whose manifest belongs to a different migration. Matching directory
	// names alone must not authorize completion.
	if _, err := clusterauthority.RollbackAuthorityMigration(cfg.AuthorityDestinationDirectory, cfg.AuthorityQuarantineDirectory); err != nil {
		t.Fatal(err)
	}
	manifest, err := clusterauthority.LoadAuthorityMigrationManifest(cfg.AuthorityQuarantineDirectory)
	if err != nil {
		t.Fatal(err)
	}
	manifest.MigrationID = "another-migration"
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cfg.AuthorityQuarantineDirectory, "authority-migration.json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	if err := r.quarantineAuthorityDestination(state); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("foreign Authority quarantine err=%v", err)
	}
}

// A crash after RollbackAuthorityMigration's rename but before the terminal
// rollout state must be resumable, but only when the quarantined destination
// still carries the published migration stamp. The same directory shape with
// plain source bytes is not rollback evidence.
func TestMigrationRolloutResumeRejectsQuarantineWithoutMigrationStamp(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("state exists=%t err=%v", exists, err)
	}
	state.RollbackOriginPhase = migrationRolloutPhaseTarget
	state.Phase = migrationRolloutPhaseRoll
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	if _, err := clusterauthority.RollbackAuthorityMigration(cfg.AuthorityDestinationDirectory, cfg.AuthorityQuarantineDirectory); err != nil {
		t.Fatal(err)
	}
	// Replace the quarantined database with the source copy. Its published
	// manifest and cut are identical but it was never stamped for the target
	// engine, so it cannot prove that the prepared destination was preserved.
	sourceDB := filepath.Join(cfg.AuthoritySourceDirectory, "authority.db")
	quarantineDB := filepath.Join(cfg.AuthorityQuarantineDirectory, "authority.db")
	raw, err := os.ReadFile(sourceDB)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(quarantineDB, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if err := r.quarantineAuthorityDestination(state); err == nil {
		t.Fatal("unstamped quarantined Authority destination was accepted")
	}
	if _, err := r.Step(t.Context()); err == nil {
		t.Fatal("rollout advanced with an unstamped quarantined destination")
	}
	if got, _, err := readMigrationRolloutState(cfg.StatePath); err != nil || got.Phase != migrationRolloutPhaseRoll {
		t.Fatalf("failed resume phase=%q err=%v", got.Phase, err)
	}
}

// RollbackNativeMigration renames the verified destination before rewriting
// the manifest phase. A crash in that window leaves a complete destination at
// the quarantine path with a committed (target_installed) manifest. Resume
// must verify the bytes and finish the interrupted phase transition.
func TestMigrationRolloutResumeCompletesNativePhaseAfterQuarantineRename(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("state exists=%t err=%v", exists, err)
	}
	state.RollbackOriginPhase = migrationRolloutPhaseTarget
	state.Phase = migrationRolloutPhaseRoll
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(cfg.NativeDestinationDirectory, cfg.NativeQuarantineDirectory); err != nil {
		t.Fatal(err)
	}
	manifest, err := readNativeMigrationManifest(filepath.Join(cfg.NativeQuarantineDirectory, nativeMigrationFile))
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Phase != nativeMigrationPhaseDone {
		t.Fatalf("simulated window phase=%q", manifest.Phase)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatalf("native rename-window resume: %v", err)
	}
	manifest, err = readNativeMigrationManifest(filepath.Join(cfg.NativeQuarantineDirectory, nativeMigrationFile))
	if err != nil || manifest.Phase != nativeMigrationPhaseRoll {
		t.Fatalf("native quarantine phase=%q err=%v", manifest.Phase, err)
	}
	if got, _, err := readMigrationRolloutState(cfg.StatePath); err != nil || got.Phase != migrationRolloutPhaseClosed {
		t.Fatalf("resume phase=%q err=%v", got.Phase, err)
	}
}

// A complete quarantine of a different, otherwise valid migration must not
// stand in for this rollout's destination.
func TestMigrationRolloutRejectsValidQuarantineFromAnotherMigration(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("state exists=%t err=%v", exists, err)
	}
	state.RollbackOriginPhase = migrationRolloutPhaseTarget
	state.Phase = migrationRolloutPhaseRoll
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	foreignSource := filepath.Join(t.TempDir(), "foreign-source")
	a, err := clusterauthority.Open(clusterauthority.Config{
		Directory: foreignSource, ClusterID: "foreign-cluster", NodeID: "meta-z", PeerNodeID: "meta-y",
		Incarnation: "foreign-incarnation", Epoch: 1, Role: clusterauthority.Follower,
		Engine: clusterauthority.EnginePairedAuthority, EngineVersion: clusterauthority.EngineVersionV1,
		Weighted: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	manifest, err := clusterauthority.PlanAuthorityMigrationTo(foreignSource, clusterauthority.EngineHashiCorpRaft, time.Date(2026, 11, 25, 9, 10, 11, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if manifest.MigrationID == state.AuthorityMigrationID {
		t.Fatal("fixture migrations unexpectedly share an identity")
	}
	if _, err := clusterauthority.ExecuteAuthorityMigration(foreignSource, cfg.AuthorityQuarantineDirectory, clusterauthority.EngineHashiCorpRaft); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(cfg.AuthorityDestinationDirectory); err != nil {
		t.Fatal(err)
	}
	if err := r.quarantineAuthorityDestination(state); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("foreign valid quarantine err=%v", err)
	}
}

// A quarantined native destination whose bytes no longer match its manifest
// must not be reported as rolled back.
func TestMigrationRolloutResumeRejectsTamperedNativeQuarantine(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("state exists=%t err=%v", exists, err)
	}
	state.RollbackOriginPhase = migrationRolloutPhaseTarget
	state.Phase = migrationRolloutPhaseRoll
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	if _, err := clusterauthority.RollbackAuthorityMigration(cfg.AuthorityDestinationDirectory, cfg.AuthorityQuarantineDirectory); err != nil {
		t.Fatal(err)
	}
	if _, err := RollbackNativeMigration(cfg.NativeDestinationDirectory, cfg.NativeQuarantineDirectory); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cfg.NativeQuarantineDirectory, "namespace.db"), []byte("tampered"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := r.quarantineNativeDestination(state); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("tampered native quarantine err=%v", err)
	}
}

func TestMigrationRolloutTransfersHashiCorpTargetBeforeStartAndRollsBack(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	sourceInventory := cfg.HashiCorpTargetInventoryPath
	sourceDirs := cfg.HashiCorpTargetStateDirectories
	destinationRoot := filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-destination")
	destinationDirs := make(map[string]string, len(sourceDirs))
	for node := range sourceDirs {
		destinationDirs[node] = filepath.Join(destinationRoot, node)
	}
	cfg.HashiCorpTargetSourceInventoryPath = sourceInventory
	cfg.HashiCorpTargetSourceStateDirectories = sourceDirs
	cfg.HashiCorpTargetStateDirectories = destinationDirs
	cfg.HashiCorpTargetInventoryPath = filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-destination-inventory.json")
	cfg.HashiCorpTargetQuarantineDirectory = filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-quarantine-transfer")
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("CPFS_MIGRATION_TEST_FAIL_PHASE", migrationRolloutPhaseStart)
	for i := 0; i < 3; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	if _, err := r.Step(t.Context()); err == nil {
		t.Fatal("start failure was accepted")
	}
	state, exists, stateErr := readMigrationRolloutState(cfg.StatePath)
	if stateErr != nil || !exists || state.Phase != migrationRolloutPhaseStart {
		t.Fatalf("start intent was not retained: exists=%t state=%+v err=%v", exists, state, stateErr)
	}
	t.Setenv("CPFS_MIGRATION_TEST_FAIL_PHASE", "")
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	for node, destination := range destinationDirs {
		if _, err := os.Stat(destination); err != nil {
			t.Fatalf("destination member %s was not materialized: %v", node, err)
		}
	}
	if _, err := os.Stat(cfg.HashiCorpTargetInventoryPath); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(clusterauthority.HashiCorpTargetManifestPath(cfg.AuthorityDestinationDirectory)); err != nil {
		t.Fatalf("destination target manifest was not materialized: %v", err)
	}
	if err := r.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	quarantinedManifest, err := clusterauthority.LoadHashiCorpTargetManifest(
		clusterauthority.HashiCorpTargetManifestPath(cfg.AuthorityQuarantineDirectory))
	if err != nil {
		t.Fatalf("target manifest did not move with Authority quarantine: %v", err)
	}
	sourceManifest, err := clusterauthority.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil || quarantinedManifest.TargetDigest != sourceManifest.TargetDigest || quarantinedManifest.MigrationID != sourceManifest.MigrationID {
		t.Fatalf("quarantined target manifest=%+v source=%+v err=%v", quarantinedManifest, sourceManifest, err)
	}
	for node, destination := range destinationDirs {
		if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("destination member %s remained after rollback: %v", node, err)
		}
	}
	entries, err := os.ReadDir(cfg.HashiCorpTargetQuarantineDirectory)
	if err != nil || len(entries) != len(destinationDirs) {
		t.Fatalf("target quarantine entries=%d err=%v", len(entries), err)
	}
}

func TestMigrationRolloutDoesNotRepeatStartAfterAttemptMarker(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	t.Setenv("CPFS_MIGRATION_TEST_FAIL_PHASE", migrationRolloutPhaseStart)
	if _, err := r.Step(t.Context()); err == nil {
		t.Fatal("start failure was accepted")
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || state.Phase != migrationRolloutPhaseStart || !state.StartAttempted {
		t.Fatalf("start marker was not durable: exists=%t state=%+v err=%v", exists, state, err)
	}
	t.Setenv("CPFS_MIGRATION_TEST_FAIL_PHASE", "")
	if done, err := r.Step(t.Context()); err != nil || done {
		t.Fatalf("ambiguous start resume done=%t err=%v", done, err)
	}
	state, exists, err = readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || state.Phase != migrationRolloutPhaseTarget || !state.StartAttempted {
		t.Fatalf("ambiguous start did not move to target confirmation: exists=%t state=%+v err=%v", exists, state, err)
	}
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(cfg.StatePath), "commands.log"))
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(strings.TrimSpace(string(raw)), migrationRolloutPhaseStart); got != 1 {
		t.Fatalf("StartCommand was repeated after durable marker: count=%d log=%q", got, raw)
	}
}

func TestMigrationRolloutRejectsChangedHashiCorpSourceBeforeStop(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	sourceInventory := cfg.HashiCorpTargetInventoryPath
	sourceDirs := cfg.HashiCorpTargetStateDirectories
	destinationRoot := filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-preflight-destination")
	destinationDirs := make(map[string]string, len(sourceDirs))
	for node := range sourceDirs {
		destinationDirs[node] = filepath.Join(destinationRoot, node)
	}
	cfg.HashiCorpTargetSourceInventoryPath = sourceInventory
	cfg.HashiCorpTargetSourceStateDirectories = sourceDirs
	cfg.HashiCorpTargetStateDirectories = destinationDirs
	cfg.HashiCorpTargetInventoryPath = filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-preflight-inventory.json")
	cfg.HashiCorpTargetQuarantineDirectory = filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-preflight-quarantine")
	if err := os.WriteFile(filepath.Join(sourceDirs["target-a"], "raft.db"), []byte("changed-before-stop"), 0600); err != nil {
		t.Fatal(err)
	}
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRollout) {
		t.Fatalf("changed source state was not rejected before stop: %v", err)
	}
	if _, err := os.Stat(cfg.StatePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rollout state was written after preflight rejection: %v", err)
	}
	if _, err := os.Stat(os.Getenv("CPFS_MIGRATION_TEST_LOG")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stop command ran after preflight rejection: %v", err)
	}
}

func TestMigrationRolloutRollbackBeforeHashiCorpTransferIsNoop(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	sourceInventory := cfg.HashiCorpTargetInventoryPath
	sourceDirs := cfg.HashiCorpTargetStateDirectories
	destinationRoot := filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-empty-destination")
	destinationDirs := make(map[string]string, len(sourceDirs))
	for node := range sourceDirs {
		destinationDirs[node] = filepath.Join(destinationRoot, node)
	}
	cfg.HashiCorpTargetSourceInventoryPath = sourceInventory
	cfg.HashiCorpTargetSourceStateDirectories = sourceDirs
	cfg.HashiCorpTargetStateDirectories = destinationDirs
	cfg.HashiCorpTargetInventoryPath = filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-empty-destination-inventory.json")
	cfg.HashiCorpTargetQuarantineDirectory = filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-empty-quarantine")
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if done, err := r.Step(t.Context()); err != nil || done {
		t.Fatalf("initialize rollout done=%t err=%v", done, err)
	}
	if err := r.Rollback(t.Context()); err != nil {
		t.Fatalf("rollback before transfer: %v", err)
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || state.Phase != migrationRolloutPhaseClosed {
		t.Fatalf("rollback state=%+v exists=%t err=%v", state, exists, err)
	}
	if _, err := os.Stat(cfg.HashiCorpTargetInventoryPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("empty rollback unexpectedly published target inventory: %v", err)
	}
	if _, err := os.Stat(cfg.HashiCorpTargetQuarantineDirectory); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("empty rollback unexpectedly created target quarantine: %v", err)
	}
}

func TestMigrationRolloutRollbackRejectsMemberWithoutHashiCorpInventory(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	cfg.HashiCorpTargetInventoryPath = filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-missing-inventory.json")
	directory := cfg.HashiCorpTargetStateDirectories["target-a"]
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	if err := (&MigrationRollout{cfg: cfg}).rollbackHashiCorpTargetState(MigrationRollbackProof{}); !errors.Is(err, clusterauthority.ErrMigrationMismatch) {
		t.Fatalf("member without inventory accepted: %v", err)
	}
}

func TestMigrationRolloutRollbackQuarantinesFirstStartSeedBeforeCompletion(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	target, err := clusterauthority.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	completed, err := clusterauthority.LoadHashiCorpTargetStateInventory(cfg.HashiCorpTargetInventoryPath, target)
	if err != nil {
		t.Fatal(err)
	}
	seedMembers := append([]clusterauthority.HashiCorpTargetStateRecord(nil), completed.Members...)
	for i := range seedMembers {
		directory := cfg.HashiCorpTargetStateDirectories[seedMembers[i].NodeID]
		markerPath := filepath.Join(directory, "bootstrap-state.json")
		raw, err := os.ReadFile(markerPath)
		if err != nil {
			t.Fatal(err)
		}
		initializing := strings.Replace(string(raw), `"state":"complete"`, `"state":"initializing"`, 1)
		if initializing == string(raw) {
			t.Fatalf("member %q bootstrap marker did not contain complete state", seedMembers[i].NodeID)
		}
		if err := os.WriteFile(markerPath, []byte(initializing), 0600); err != nil {
			t.Fatal(err)
		}
		bootstrapSum := sha256.Sum256([]byte(initializing))
		seedMembers[i].BootstrapSHA256 = hex.EncodeToString(bootstrapSum[:])
		stateHash := sha256.New()
		for _, digest := range []string{seedMembers[i].IdentitySHA256, seedMembers[i].RaftStoreSHA256, seedMembers[i].BootstrapSHA256, seedMembers[i].SnapshotsSHA256} {
			_, _ = stateHash.Write([]byte(digest))
		}
		seedMembers[i].StateSHA256 = hex.EncodeToString(stateHash.Sum(nil))
	}
	seedPath := filepath.Join(filepath.Dir(cfg.StatePath), "first-start-seed-inventory.json")
	seed := clusterauthority.HashiCorpAuthoritySeedInventory{
		Format: "compactfs-hashicorp-authority-seed", FormatVersion: 1,
		MigrationID: target.MigrationID, TargetDigest: target.TargetDigest,
		Members: seedMembers, CreatedAt: completed.CreatedAt,
	}
	if err := clusterauthority.PublishHashiCorpAuthoritySeedInventory(seedPath, target, seed); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(cfg.HashiCorpTargetInventoryPath); err != nil {
		t.Fatal(err)
	}
	cfg.HashiCorpConversionReceiptPath = filepath.Join(filepath.Dir(cfg.StatePath), "conversion-receipt.json")
	cfg.HashiCorpFirstStartRestoreBundlePath = filepath.Join(filepath.Dir(cfg.StatePath), "first-start-bundle.json")
	cfg.HashiCorpFirstStartSeedInventoryPath = seedPath
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.rollbackHashiCorpTargetStateForState(migrationRolloutState{}, MigrationRollbackProof{}); err != nil {
		t.Fatalf("first-start seed rollback: %v", err)
	}
	for _, member := range target.Members {
		if _, err := os.Lstat(cfg.HashiCorpTargetStateDirectories[member.NodeID]); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("seed destination %q remains: %v", member.NodeID, err)
		}
	}
	if err := r.rollbackHashiCorpTargetStateForState(migrationRolloutState{}, MigrationRollbackProof{}); err != nil {
		t.Fatalf("idempotent first-start seed rollback: %v", err)
	}
	tampered := filepath.Join(cfg.HashiCorpTargetQuarantineDirectory, hashicorpStateNodeSuffixForTest(target.Members[0].NodeID))
	if err := os.WriteFile(filepath.Join(tampered, "raft.db"), []byte("tampered-seed"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := r.rollbackHashiCorpTargetStateForState(migrationRolloutState{}, MigrationRollbackProof{}); !errors.Is(err, clusterauthority.ErrMigrationMismatch) {
		t.Fatalf("tampered first-start seed quarantine accepted: %v", err)
	}
}

func TestMigrationRolloutPublicRollbackQuarantinesFirstStartSeed(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	root := filepath.Dir(cfg.StatePath)
	authorityManifest, err := clusterauthority.LoadAuthorityMigrationManifest(cfg.AuthorityDestinationDirectory)
	if err != nil {
		t.Fatal(err)
	}
	target, err := clusterauthority.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	completed, err := clusterauthority.LoadHashiCorpTargetStateInventory(cfg.HashiCorpTargetInventoryPath, target)
	if err != nil {
		t.Fatal(err)
	}

	// Turn the fixture's complete member records into a real initializing seed
	// inventory while retaining the files that the public rollback validator
	// will inspect and quarantine.
	seedMembers := append([]clusterauthority.HashiCorpTargetStateRecord(nil), completed.Members...)
	for i := range seedMembers {
		directory := cfg.HashiCorpTargetStateDirectories[seedMembers[i].NodeID]
		markerPath := filepath.Join(directory, "bootstrap-state.json")
		raw, readErr := os.ReadFile(markerPath)
		if readErr != nil {
			t.Fatal(readErr)
		}
		initializing := strings.Replace(string(raw), `"state":"complete"`, `"state":"initializing"`, 1)
		if initializing == string(raw) {
			t.Fatalf("member %q bootstrap marker was not complete", seedMembers[i].NodeID)
		}
		if writeErr := os.WriteFile(markerPath, []byte(initializing), 0600); writeErr != nil {
			t.Fatal(writeErr)
		}
		bootstrapSum := sha256.Sum256([]byte(initializing))
		seedMembers[i].BootstrapSHA256 = hex.EncodeToString(bootstrapSum[:])
		stateHash := sha256.New()
		for _, digest := range []string{seedMembers[i].IdentitySHA256, seedMembers[i].RaftStoreSHA256, seedMembers[i].BootstrapSHA256, seedMembers[i].SnapshotsSHA256} {
			_, _ = stateHash.Write([]byte(digest))
		}
		seedMembers[i].StateSHA256 = hex.EncodeToString(stateHash.Sum(nil))
	}
	seed := clusterauthority.HashiCorpAuthoritySeedInventory{
		Format: "compactfs-hashicorp-authority-seed", FormatVersion: 1,
		MigrationID: target.MigrationID, TargetDigest: target.TargetDigest,
		Members: seedMembers, CreatedAt: completed.CreatedAt,
	}
	seedPath := filepath.Join(root, "first-start-seed.json")
	if err := clusterauthority.PublishHashiCorpAuthoritySeedInventory(seedPath, target, seed); err != nil {
		t.Fatal(err)
	}

	nativeManifest, err := readNativeMigrationManifest(cfg.NativeManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	nativeRaw, err := json.Marshal(nativeManifest)
	if err != nil {
		t.Fatal(err)
	}
	nativeSum := sha256.Sum256(nativeRaw)
	domains := make([]clusterauthority.AuthorityConversionDomain, 0, len(nativeManifest.Domains))
	for _, domain := range nativeManifest.Domains {
		domains = append(domains, clusterauthority.AuthorityConversionDomain{
			Domain: domain.Name, Applied: domain.Applied, Bytes: domain.Size, Mode: domain.Mode, SHA256: domain.SHA256,
		})
	}
	receipt := clusterauthority.AuthorityConversionReceipt{
		Format:                 "compactfs-hashicorp-authority-conversion",
		FormatVersion:          1,
		MigrationID:            strings.Repeat("a", 32),
		AuthorityMigrationID:   authorityManifest.MigrationID,
		NativeMigrationID:      nativeManifest.MigrationID,
		SourceCutDigest:        authorityManifest.SourceDigest,
		SourceFenceID:          strings.Repeat("b", 32),
		SourceFenceDigest:      strings.Repeat("c", 64),
		SourceMembershipDigest: strings.Repeat("d", 64),
		SourceConfigHash:       strings.Repeat("e", 32),
		ImageSHA256:            strings.Repeat("f", 64),
		ImageBytes:             1,
		JournalEntries:         1,
		JournalHeadHash:        strings.Repeat("1", 64),
		NativeManifestDigest:   hex.EncodeToString(nativeSum[:]),
		NativeDomains:          domains,
		TargetDigest:           target.TargetDigest,
		TargetGroupID:          target.GroupID,
		TargetGeneration:       target.Generation,
		TargetEpoch:            target.Epoch,
		TargetMembers:          target.Members,
		FreshAppliedIndex:      1,
		FreshAppliedTerm:       1,
		Phase:                  "prepared",
		CreatedAt:              "2026-12-01T01:02:03Z",
	}
	receiptPath := filepath.Join(root, "first-start-receipt.json")
	if err := clusterauthority.PublishAuthorityConversionReceipt(receiptPath, receipt); err != nil {
		t.Fatal(err)
	}

	sidecars := make(map[string]clusterauthority.HashiCorpFirstStartRestore, len(target.Members))
	for _, member := range target.Members {
		sidecar, buildErr := clusterauthority.BuildHashiCorpFirstStartRestore(authorityManifest, target, receipt, seed, member.NodeID, time.Date(2026, 12, 1, 1, 2, 4, 0, time.UTC))
		if buildErr != nil {
			t.Fatal(buildErr)
		}
		sidecars[member.NodeID] = sidecar
		if err := clusterauthority.PublishHashiCorpFirstStartRestore(clusterauthority.HashiCorpFirstStartRestorePath(cfg.HashiCorpTargetStateDirectories[member.NodeID]), sidecar); err != nil {
			t.Fatal(err)
		}
	}
	bundle, err := clusterauthority.BuildHashiCorpFirstStartRestoreBundle(authorityManifest, target, receipt, seed, sidecars, time.Date(2026, 12, 1, 1, 2, 5, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	bundlePath := filepath.Join(root, "first-start-bundle.json")
	if err := clusterauthority.PublishHashiCorpFirstStartRestoreBundle(bundlePath, bundle); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(cfg.HashiCorpTargetInventoryPath); err != nil {
		t.Fatal(err)
	}

	cfg.HashiCorpConversionReceiptPath = receiptPath
	cfg.HashiCorpFirstStartRestoreBundlePath = bundlePath
	cfg.HashiCorpFirstStartSeedInventoryPath = seedPath
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	bundleRaw, err := clusterauthority.MarshalHashiCorpFirstStartRestoreBundle(bundle)
	if err != nil {
		t.Fatal(err)
	}
	bundleSum := sha256.Sum256(bundleRaw)
	seedDigest, err := clusterauthority.HashiCorpAuthoritySeedInventorySHA256(target, seed)
	if err != nil {
		t.Fatal(err)
	}
	receiptDigest, err := hashicorpConversionReceiptDigest(receipt)
	if err != nil {
		t.Fatal(err)
	}
	emptyMapDigest, err := hashicorpAuthorityDestinationDirectoriesDigest(nil)
	if err != nil {
		t.Fatal(err)
	}
	state := migrationRolloutState{
		Format: migrationRolloutFormat, FormatVersion: migrationRolloutVersion,
		MigrationID: strings.Repeat("9", 32), Phase: migrationRolloutPhaseReady,
		AuthorityMigrationID: authorityManifest.MigrationID, NativeMigrationID: nativeManifest.MigrationID,
		HashiCorpTargetID: target.MigrationID, HashiCorpTargetDigest: target.TargetDigest,
		HashiCorpConversionReceiptRequired: true, HashiCorpConversionReceiptSHA256: receiptDigest,
		HashiCorpFirstStartBundleSHA256: hex.EncodeToString(bundleSum[:]), HashiCorpFirstStartSeedSHA256: seedDigest,
		HashiCorpAuthorityDestinationSHA256: emptyMapDigest, HashiCorpAuthorityQuarantineSHA256: emptyMapDigest,
		Destination: cfg.Destination, UpdatedAt: "2026-12-01T01:02:06Z",
	}
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	if err := r.Rollback(t.Context()); err != nil {
		t.Fatalf("public first-start rollback: %v", err)
	}
	closed, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || closed.Phase != migrationRolloutPhaseClosed {
		t.Fatalf("rollback state=%+v exists=%t err=%v", closed, exists, err)
	}
	for _, member := range target.Members {
		if _, err := os.Lstat(cfg.HashiCorpTargetStateDirectories[member.NodeID]); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("seed destination %q remains after public rollback: %v", member.NodeID, err)
		}
		if _, err := os.Lstat(filepath.Join(cfg.HashiCorpTargetQuarantineDirectory, hashicorpStateNodeSuffixForTest(member.NodeID))); err != nil {
			t.Fatalf("seed member %q was not moved to quarantine: %v", member.NodeID, err)
		}
	}
}

func hashicorpStateNodeSuffixForTest(nodeID string) string {
	sum := sha256.Sum256([]byte(nodeID))
	return hex.EncodeToString(sum[:])
}

func TestMigrationRolloutRollbackRejectsAllMissingHashiCorpTargetAfterTransferIntent(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	cfg.HashiCorpTargetSourceInventoryPath = cfg.HashiCorpTargetInventoryPath
	cfg.HashiCorpTargetSourceStateDirectories = cfg.HashiCorpTargetStateDirectories
	cfg.HashiCorpTargetStateDirectories = map[string]string{
		"target-a": filepath.Join(filepath.Dir(cfg.StatePath), "empty-transfer", "target-a"),
		"target-b": filepath.Join(filepath.Dir(cfg.StatePath), "empty-transfer", "target-b"),
		"target-c": filepath.Join(filepath.Dir(cfg.StatePath), "empty-transfer", "target-c"),
	}
	cfg.HashiCorpTargetInventoryPath = filepath.Join(filepath.Dir(cfg.StatePath), "empty-transfer", "inventory.json")
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	state := migrationRolloutState{
		MigrationID: "rollout", RollbackOriginPhase: migrationRolloutPhaseStart,
		HashiCorpTargetTransferStarted: true,
	}
	if err := r.rollbackHashiCorpTargetStateForState(state, MigrationRollbackProof{}); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("all-missing target after transfer intent accepted: %v", err)
	}
}

func TestMigrationRolloutRollbackRejectsAllMissingPreMaterializedHashiCorpTarget(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	for _, directory := range cfg.HashiCorpTargetStateDirectories {
		if err := os.RemoveAll(directory); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Remove(cfg.HashiCorpTargetInventoryPath); err != nil {
		t.Fatal(err)
	}
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	state := migrationRolloutState{
		MigrationID: "rollout", RollbackOriginPhase: migrationRolloutPhaseReady,
	}
	if err := r.rollbackHashiCorpTargetStateForState(state, MigrationRollbackProof{}); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("all-missing pre-materialized target accepted: %v", err)
	}
}

func TestMigrationRolloutRollbackBindsPostStartHashiCorpInventory(t *testing.T) {
	for _, test := range []struct {
		name         string
		withDigest   bool
		wantRollback bool
	}{
		{name: "missing digest rejects changed state"},
		{name: "matching digest quarantines changed state", withDigest: true, wantRollback: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := newMigrationRolloutFixture(t)
			sourceInventory := cfg.HashiCorpTargetInventoryPath
			sourceDirs := cfg.HashiCorpTargetStateDirectories
			destinationRoot := filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-post-start")
			destinationDirs := make(map[string]string, len(sourceDirs))
			for node := range sourceDirs {
				destinationDirs[node] = filepath.Join(destinationRoot, node)
			}
			cfg.HashiCorpTargetSourceInventoryPath = sourceInventory
			cfg.HashiCorpTargetSourceStateDirectories = sourceDirs
			cfg.HashiCorpTargetStateDirectories = destinationDirs
			cfg.HashiCorpTargetInventoryPath = filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-post-start-inventory.json")
			cfg.HashiCorpTargetQuarantineDirectory = filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-post-start-quarantine")
			r, err := NewMigrationRollout(cfg)
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 4; i++ {
				if _, err := r.Step(t.Context()); err != nil {
					t.Fatalf("step %d: %v", i, err)
				}
			}
			if err := os.WriteFile(filepath.Join(destinationDirs["target-a"], "raft.db"), []byte("changed-after-target-start"), 0600); err != nil {
				t.Fatal(err)
			}
			if test.withDigest {
				t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_PROOF_VERSION", strconv.FormatUint(uint64(migrationRollbackProofVersion), 10))
				target, err := clusterauthority.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
				if err != nil {
					t.Fatal(err)
				}
				original, err := clusterauthority.LoadHashiCorpTargetStateInventory(cfg.HashiCorpTargetInventoryPath, target)
				if err != nil {
					t.Fatal(err)
				}
				created, err := time.Parse(time.RFC3339, original.CreatedAt)
				if err != nil {
					t.Fatal(err)
				}
				current, err := clusterauthority.InspectHashiCorpTargetState(target, destinationDirs, created)
				if err != nil {
					t.Fatal(err)
				}
				digest, err := clusterauthority.HashiCorpTargetStateInventorySHA256(target, current)
				if err != nil {
					t.Fatal(err)
				}
				t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_INVENTORY_SHA256", digest)
			} else {
				t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_PROOF_VERSION", strconv.FormatUint(uint64(migrationRollbackProofVersionV2), 10))
				t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_INVENTORY_SHA256", "")
			}
			err = r.Rollback(t.Context())
			if test.wantRollback {
				if err != nil {
					t.Fatal(err)
				}
				if _, err := os.Stat(cfg.HashiCorpTargetInventoryPath + ".rollback"); err != nil {
					t.Fatalf("post-run inventory missing: %v", err)
				}
				return
			}
			if !errors.Is(err, ErrMigrationRolloutProof) {
				t.Fatalf("changed target without digest err=%v", err)
			}
		})
	}
}

func TestMigrationRolloutWaitsForFirstStartActivationCompletion(t *testing.T) {
	root := t.TempDir()
	destinations := map[string]string{"target-a": filepath.Join(root, "target-a"), "target-b": filepath.Join(root, "target-b")}
	hold := clusterauthority.HashiCorpFirstStartActivationHold{
		Format:               "compactfs-hashicorp-first-start-activation-hold",
		FormatVersion:        1,
		RolloutMigrationID:   strings.Repeat("a", 32),
		AuthorityMigrationID: strings.Repeat("b", 32),
		TargetMigrationID:    strings.Repeat("c", 32),
		TargetDigest:         strings.Repeat("d", 64),
		BundleSHA256:         strings.Repeat("e", 64),
		SeedInventorySHA256:  strings.Repeat("f", 64),
		CreatedAt:            "2026-12-01T00:00:00Z",
	}
	for nodeID, directory := range destinations {
		if err := os.MkdirAll(directory, 0700); err != nil {
			t.Fatal(err)
		}
		if err := clusterauthority.PublishHashiCorpFirstStartActivationHold(directory, hold); err != nil {
			t.Fatalf("publish hold %s: %v", nodeID, err)
		}
		if err := clusterauthority.PublishHashiCorpFirstStartActivationRelease(directory, hold, strings.Repeat("1", 64), time.Date(2026, 12, 1, 0, 0, 1, 0, time.UTC)); err != nil {
			t.Fatalf("publish release %s: %v", nodeID, err)
		}
	}
	r := &MigrationRollout{}
	go func() {
		time.Sleep(75 * time.Millisecond)
		_ = clusterauthority.PublishHashiCorpFirstStartActivationComplete(destinations["target-a"], 2, time.Date(2026, 12, 1, 0, 0, 2, 0, time.UTC))
	}()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := r.waitHashiCorpFirstStartActivation(ctx, destinations); err != nil {
		t.Fatalf("completion markers did not unblock rollout: %v", err)
	}
}

func TestMigrationRolloutFirstStartCompletionTimeoutFailsClosed(t *testing.T) {
	directory := t.TempDir()
	hold := clusterauthority.HashiCorpFirstStartActivationHold{
		Format:               "compactfs-hashicorp-first-start-activation-hold",
		FormatVersion:        1,
		RolloutMigrationID:   strings.Repeat("a", 32),
		AuthorityMigrationID: strings.Repeat("b", 32),
		TargetMigrationID:    strings.Repeat("c", 32),
		TargetDigest:         strings.Repeat("d", 64),
		BundleSHA256:         strings.Repeat("e", 64),
		SeedInventorySHA256:  strings.Repeat("f", 64),
		CreatedAt:            "2026-12-01T00:00:00Z",
	}
	if err := clusterauthority.PublishHashiCorpFirstStartActivationHold(directory, hold); err != nil {
		t.Fatal(err)
	}
	if err := clusterauthority.PublishHashiCorpFirstStartActivationRelease(directory, hold, strings.Repeat("1", 64), time.Date(2026, 12, 1, 0, 0, 1, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
	defer cancel()
	err := (&MigrationRollout{}).waitHashiCorpFirstStartActivation(ctx, map[string]string{"target-a": directory})
	if !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("missing completion marker error=%v, want ErrMigrationRolloutProof", err)
	}
}

func TestMigrationRolloutFirstStartCompletionDriftFailsClosed(t *testing.T) {
	root := t.TempDir()
	directory := filepath.Join(root, "target-a")
	driftedDirectory := filepath.Join(root, "target-b")
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(driftedDirectory, 0700); err != nil {
		t.Fatal(err)
	}
	hold := clusterauthority.HashiCorpFirstStartActivationHold{
		Format:               "compactfs-hashicorp-first-start-activation-hold",
		FormatVersion:        1,
		RolloutMigrationID:   strings.Repeat("a", 32),
		AuthorityMigrationID: strings.Repeat("b", 32),
		TargetMigrationID:    strings.Repeat("c", 32),
		TargetDigest:         strings.Repeat("d", 64),
		BundleSHA256:         strings.Repeat("e", 64),
		SeedInventorySHA256:  strings.Repeat("f", 64),
		CreatedAt:            "2026-12-01T00:00:00Z",
	}
	if err := clusterauthority.PublishHashiCorpFirstStartActivationHold(directory, hold); err != nil {
		t.Fatal(err)
	}
	if err := clusterauthority.PublishHashiCorpFirstStartActivationRelease(directory, hold, strings.Repeat("1", 64), time.Date(2026, 12, 1, 0, 0, 1, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	if err := clusterauthority.PublishHashiCorpFirstStartActivationComplete(directory, 2, time.Date(2026, 12, 1, 0, 0, 2, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	if err := clusterauthority.PublishHashiCorpFirstStartActivationHold(driftedDirectory, hold); err != nil {
		t.Fatal(err)
	}
	if err := clusterauthority.PublishHashiCorpFirstStartActivationRelease(driftedDirectory, hold, strings.Repeat("1", 64), time.Date(2026, 12, 1, 0, 0, 1, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clusterauthority.HashiCorpFirstStartActivationCompletePath(driftedDirectory), []byte(`{"format":"tampered"}`), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	err := (&MigrationRollout{}).waitHashiCorpFirstStartActivation(ctx, map[string]string{"target-a": directory, "target-b": driftedDirectory})
	if !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("drifted completion marker error=%v, want ErrMigrationRolloutProof", err)
	}
}

func TestMigrationRolloutRejectsChangedHashiCorpSourceInventoryOnResume(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	sourceInventory := cfg.HashiCorpTargetInventoryPath
	sourceDirs := cfg.HashiCorpTargetStateDirectories
	destinationRoot := filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-destination")
	destinationDirs := make(map[string]string, len(sourceDirs))
	for node := range sourceDirs {
		destinationDirs[node] = filepath.Join(destinationRoot, node)
	}
	cfg.HashiCorpTargetSourceInventoryPath = sourceInventory
	cfg.HashiCorpTargetSourceStateDirectories = sourceDirs
	cfg.HashiCorpTargetStateDirectories = destinationDirs
	cfg.HashiCorpTargetInventoryPath = filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-destination-inventory.json")
	cfg.HashiCorpTargetQuarantineDirectory = filepath.Join(filepath.Dir(cfg.StatePath), "hashicorp-target-quarantine-source-digest")
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || state.HashiCorpSourceDigest == "" {
		t.Fatalf("source digest was not persisted: exists=%t state=%+v err=%v", exists, state, err)
	}
	canonicalRaw, err := os.ReadFile(sourceInventory)
	if err != nil {
		t.Fatal(err)
	}
	var canonicalInventory clusterauthority.HashiCorpTargetStateInventory
	if err := json.Unmarshal(canonicalRaw, &canonicalInventory); err != nil {
		t.Fatal(err)
	}
	canonicalInventoryRaw, err := json.Marshal(canonicalInventory)
	if err != nil {
		t.Fatal(err)
	}
	wantSourceDigest := sha256.Sum256(canonicalInventoryRaw)
	if state.HashiCorpSourceDigest != hex.EncodeToString(wantSourceDigest[:]) {
		t.Fatalf("source digest=%s want canonical inventory digest=%s", state.HashiCorpSourceDigest, hex.EncodeToString(wantSourceDigest[:]))
	}
	raw, err := os.ReadFile(sourceInventory)
	if err != nil {
		t.Fatal(err)
	}
	var inventory clusterauthority.HashiCorpTargetStateInventory
	if err := json.Unmarshal(raw, &inventory); err != nil {
		t.Fatal(err)
	}
	inventory.CreatedAt = "2026-11-25T19:20:21Z"
	tampered, err := json.Marshal(inventory)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sourceInventory, tampered, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("changed source inventory accepted: %v", err)
	}
	if err := os.WriteFile(sourceInventory, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatalf("restored source inventory did not resume: %v", err)
	}
}

func TestMigrationRolloutRejectsRemovedHashiCorpSourceTransferOnResume(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	cfg.HashiCorpTargetSourceInventoryPath = cfg.HashiCorpTargetInventoryPath
	cfg.HashiCorpTargetSourceStateDirectories = cfg.HashiCorpTargetStateDirectories
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || state.HashiCorpSourceDigest == "" {
		t.Fatalf("source transfer intent was not persisted: exists=%t state=%+v err=%v", exists, state, err)
	}
	cfg.HashiCorpTargetSourceInventoryPath = ""
	cfg.HashiCorpTargetSourceStateDirectories = nil
	resumed, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := resumed.Step(t.Context()); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("removed source transfer was accepted on resume: %v", err)
	}
}

func TestMigrationRolloutRollbackBeforeServingOnly(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	state, _, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || state.Phase != migrationRolloutPhaseClosed {
		t.Fatalf("rollback state=%q err=%v", state.Phase, err)
	}
	if _, err := os.Stat(cfg.AuthorityQuarantineDirectory); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(cfg.NativeQuarantineDirectory); err != nil {
		t.Fatal(err)
	}

	cfg = newMigrationRolloutFixture(t)
	r, err = NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Rollback(t.Context()); !errors.Is(err, ErrMigrationRollout) {
		t.Fatalf("serving rollback err=%v", err)
	}
}

func TestMigrationRolloutRejectsRollbackProofWithServingTarget(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_SERVING", "1")
	if err := r.Rollback(t.Context()); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("serving rollback proof err=%v", err)
	}
	state, _, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || state.Phase != migrationRolloutPhaseRoll {
		t.Fatalf("rollback intent phase=%q err=%v", state.Phase, err)
	}
	if _, err := os.Stat(cfg.AuthorityDestinationDirectory); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_SERVING", "0")
	if err := r.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestMigrationRolloutRejectsTamperedServingProof(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err := r.Step(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("state exists=%t err=%v", exists, err)
	}
	state.Proof.TargetIdentity = "tampered-target"
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfg.StatePath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("tampered proof err=%v", err)
	}
}

func TestMigrationEvidenceDigestsRequireCanonicalSHA256(t *testing.T) {
	valid := MigrationEvidenceDigests{
		MetaQuiesce: strings.Repeat("a", 64),
		AuthQuiesce: strings.Repeat("b", 64),
		NativeDrain: strings.Repeat("c", 64),
	}
	if err := validateMigrationEvidenceDigests(valid); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name  string
		value string
	}{
		{name: "short", value: "a"},
		{name: "uppercase", value: strings.Repeat("B", 64)},
		{name: "nonhex", value: strings.Repeat("g", 64)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			candidate := valid
			switch test.name {
			case "short":
				candidate.MetaQuiesce = test.value
			case "uppercase":
				candidate.AuthQuiesce = test.value
			case "nonhex":
				candidate.NativeDrain = test.value
			}
			if err := validateMigrationEvidenceDigests(candidate); !errors.Is(err, ErrMigrationRolloutProof) {
				t.Fatalf("digest validation err=%v", err)
			}
		})
	}
}

func TestMigrationRolloutCommandEnvironmentOverridesInheritedIdentity(t *testing.T) {
	t.Setenv("CPFS_MIGRATION_ID", "stale-migration")
	t.Setenv("CPFS_MIGRATION_PHASE", "stale-phase")
	cfg := MigrationRolloutConfig{
		MetaQuiesceEvidencePath:              filepath.Join(t.TempDir(), "meta"),
		AuthQuiesceEvidencePath:              filepath.Join(t.TempDir(), "auth"),
		NativeDrainEvidencePath:              filepath.Join(t.TempDir(), "native"),
		HashiCorpTargetRollbackInventoryPath: filepath.Join(t.TempDir(), "rollback"),
	}
	r := &MigrationRollout{cfg: cfg}
	state := migrationRolloutState{
		MigrationID: "11111111111111111111111111111111", Phase: migrationRolloutPhaseTarget,
		AuthorityMigrationID: "22222222222222222222222222222222", NativeMigrationID: "33333333333333333333333333333333",
		Destination: clusterauthority.MigrationEngine{Engine: clusterauthority.EngineHashiCorpRaft, Version: 1},
	}
	counts := make(map[string]int)
	values := make(map[string]string)
	for _, entry := range r.migrationRolloutCommandEnvironment(state) {
		key, value, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		counts[key]++
		values[key] = value
	}
	for key, want := range map[string]string{
		"CPFS_MIGRATION_ID":           state.MigrationID,
		"CPFS_MIGRATION_PHASE":        state.Phase,
		"CPFS_MIGRATION_AUTHORITY_ID": state.AuthorityMigrationID,
		"CPFS_MIGRATION_NATIVE_ID":    state.NativeMigrationID,
	} {
		if counts[key] != 1 || values[key] != want {
			t.Fatalf("environment %s count=%d value=%q want exactly one %q", key, counts[key], values[key], want)
		}
	}
}

func TestMigrationEvidenceFilesMustMatchProofDigests(t *testing.T) {
	root := t.TempDir()
	paths := []string{filepath.Join(root, "meta"), filepath.Join(root, "auth"), filepath.Join(root, "native")}
	source := clusterauthority.MigrationCut{Engine: "weighted-raft", EngineVersion: 1, ClusterID: "cluster", NodeID: "meta-a", Incarnation: "inc", Epoch: 1}
	destination := clusterauthority.MigrationEngine{Engine: clusterauthority.EngineHashiCorpRaft, Version: 1}
	state := migrationRolloutState{
		MigrationID: "11111111111111111111111111111111", AuthorityMigrationID: "22222222222222222222222222222222",
		NativeMigrationID: "33333333333333333333333333333333", Destination: destination,
	}
	fence := clusterauthority.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: state.MigrationID, AuthorityMigrationID: state.AuthorityMigrationID,
		NativeMigrationID: state.NativeMigrationID, Destination: destination, Source: source,
	}
	response := clusterauthority.MigrationAdminResult{
		Status: clusterauthority.Status{ClusterID: source.ClusterID, NodeID: source.NodeID, Incarnation: source.Incarnation, Epoch: source.Epoch},
		Fence:  &fence, ProofVersion: clusterauthority.MigrationProofVersion, Quiesced: true,
		QuiesceEvidence: migrationTestQuiesceEvidence(migrationEvidenceKindMeta, source), StableCut: source,
		DomainApplied: map[string]uint64{"auth": 0},
	}
	authResponse := response
	authResponse.QuiesceEvidence = migrationTestQuiesceEvidence(migrationEvidenceKindAuth, source)
	meta, _ := json.Marshal(MigrationFenceEvidence{
		Format: migrationFenceEvidenceFormat, FormatVersion: migrationFenceEvidenceVersion, Kind: migrationEvidenceKindMeta,
		Phase: migrationRolloutPhaseFence, MigrationID: state.MigrationID, AuthorityMigrationID: state.AuthorityMigrationID,
		NativeMigrationID: state.NativeMigrationID, Destination: destination, Response: response,
	})
	auth, _ := json.Marshal(MigrationFenceEvidence{
		Format: migrationFenceEvidenceFormat, FormatVersion: migrationFenceEvidenceVersion, Kind: migrationEvidenceKindAuth,
		Phase: migrationRolloutPhaseFence, MigrationID: state.MigrationID, AuthorityMigrationID: state.AuthorityMigrationID,
		NativeMigrationID: state.NativeMigrationID, Destination: destination, Response: authResponse,
	})
	native, _ := json.Marshal(MigrationDrainEvidence{
		Format: migrationDrainEvidenceFormat, FormatVersion: migrationDrainEvidenceVersion,
		Kind: migrationEvidenceKindNative, Phase: migrationRolloutPhaseTarget,
		MigrationID: state.MigrationID, AuthorityMigrationID: state.AuthorityMigrationID,
		NativeMigrationID: state.NativeMigrationID, Destination: destination, Drained: true,
		Payload: json.RawMessage(`{"drained":true}`),
	})
	contents := [][]byte{meta, auth, native}
	for i, path := range paths {
		if err := os.WriteFile(path, contents[i], 0600); err != nil {
			t.Fatal(err)
		}
	}
	digest := func(raw []byte) string {
		sum := sha256.Sum256(raw)
		return hex.EncodeToString(sum[:])
	}
	r := &MigrationRollout{cfg: MigrationRolloutConfig{MetaQuiesceEvidencePath: paths[0], AuthQuiesceEvidencePath: paths[1], NativeDrainEvidencePath: paths[2]}}
	valid := MigrationEvidenceDigests{MetaQuiesce: digest(contents[0]), AuthQuiesce: digest(contents[1]), NativeDrain: digest(contents[2])}
	if err := r.validateEvidenceFiles(state, migrationRolloutPhaseTarget, source, valid); err != nil {
		t.Fatalf("valid evidence rejected: %v", err)
	}
	if err := os.WriteFile(paths[1], []byte("tampered auth evidence"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := r.validateEvidenceFiles(state, migrationRolloutPhaseTarget, source, valid); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("tampered evidence accepted: %v", err)
	}
	wrongSource := source
	wrongSource.Epoch++
	wrongFence := fence
	wrongFence.Source = wrongSource
	wrongSourceEvidence, _ := json.Marshal(MigrationFenceEvidence{
		Format: migrationFenceEvidenceFormat, FormatVersion: migrationFenceEvidenceVersion, Kind: migrationEvidenceKindMeta,
		Phase: migrationRolloutPhaseFence, MigrationID: state.MigrationID, AuthorityMigrationID: state.AuthorityMigrationID,
		NativeMigrationID: state.NativeMigrationID, Destination: destination,
		Response: clusterauthority.MigrationAdminResult{Status: response.Status, Fence: &wrongFence, ProofVersion: clusterauthority.MigrationProofVersion, Quiesced: true, QuiesceEvidence: response.QuiesceEvidence, StableCut: wrongSource},
	})
	if err := os.WriteFile(paths[0], wrongSourceEvidence, 0600); err != nil {
		t.Fatal(err)
	}
	wrongSourceProof := valid
	wrongSourceProof.MetaQuiesce = digest(wrongSourceEvidence)
	if err := r.validateEvidenceFiles(state, migrationRolloutPhaseTarget, source, wrongSourceProof); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("wrong source cut accepted: %v", err)
	}
	if err := os.WriteFile(paths[0], meta, 0600); err != nil {
		t.Fatal(err)
	}
	arbitrary := []byte("native evidence from a different rollout")
	if err := os.WriteFile(paths[2], arbitrary, 0600); err != nil {
		t.Fatal(err)
	}
	arbitraryProof := valid
	arbitraryProof.NativeDrain = digest(arbitrary)
	if err := r.validateEvidenceFiles(state, migrationRolloutPhaseTarget, source, arbitraryProof); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("arbitrary native evidence accepted: %v", err)
	}
	wrong := MigrationDrainEvidence{
		Format: migrationDrainEvidenceFormat, FormatVersion: migrationDrainEvidenceVersion,
		Kind: migrationEvidenceKindNative, Phase: migrationRolloutPhaseTarget,
		MigrationID: "99999999999999999999999999999999", AuthorityMigrationID: state.AuthorityMigrationID,
		NativeMigrationID: state.NativeMigrationID, Destination: destination, Drained: true,
		Payload: json.RawMessage(`{"drained":true}`),
	}
	wrongRaw, _ := json.Marshal(wrong)
	if err := os.WriteFile(paths[2], wrongRaw, 0600); err != nil {
		t.Fatal(err)
	}
	wrongProof := valid
	wrongProof.NativeDrain = digest(wrongRaw)
	if err := r.validateEvidenceFiles(state, migrationRolloutPhaseTarget, source, wrongProof); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("wrong migration evidence accepted: %v", err)
	}
	if err := os.WriteFile(paths[2], native, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(paths[1], meta, 0600); err != nil {
		t.Fatal(err)
	}
	swappedProof := valid
	swappedProof.NativeDrain = digest(native)
	swappedProof.AuthQuiesce = digest(meta)
	if err := r.validateEvidenceFiles(state, migrationRolloutPhaseTarget, source, swappedProof); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("swapped Meta/Auth evidence accepted: %v", err)
	}
}

func TestMigrationQuiesceEvidenceRejectsOpaqueAndStaleProofs(t *testing.T) {
	source := clusterauthority.MigrationCut{Engine: "weighted-raft", EngineVersion: 1, ClusterID: "cluster", NodeID: "meta-a", Incarnation: "inc", Epoch: 1}
	validMeta := migrationTestQuiesceEvidence(migrationEvidenceKindMeta, source)
	if err := validateMigrationQuiesceEvidence(validMeta, source, migrationEvidenceKindMeta); err != nil {
		t.Fatalf("valid Meta proof rejected: %v", err)
	}
	validAuth := migrationTestQuiesceEvidence(migrationEvidenceKindAuth, source)
	if err := validateMigrationQuiesceEvidence(validAuth, source, migrationEvidenceKindAuth); err != nil {
		t.Fatalf("valid Auth proof rejected: %v", err)
	}
	for name, raw := range map[string][]byte{
		"opaque": []byte(`{"quiesced":true}`),
		"stale cluster": func() []byte {
			proof := clusterfiles.QuiesceProof{Version: clusterfiles.QuiesceProofVersion, ClusterID: "old-cluster", NodeID: source.NodeID, Namespaces: []clusterfiles.QuiesceNamespaceProof{{NamespaceID: "default", MetadataInstance: "instance"}}}
			encoded, _ := json.Marshal(proof)
			return encoded
		}(),
		"in-flight mutation": func() []byte {
			proof := clusterfiles.QuiesceProof{Version: clusterfiles.QuiesceProofVersion, ClusterID: source.ClusterID, NodeID: source.NodeID, Namespaces: []clusterfiles.QuiesceNamespaceProof{{NamespaceID: "default", MetadataInstance: "instance", MutationOps: 1}}}
			encoded, _ := json.Marshal(proof)
			return encoded
		}(),
	} {
		t.Run(name, func(t *testing.T) {
			if err := validateMigrationQuiesceEvidence(raw, source, migrationEvidenceKindMeta); err == nil {
				t.Fatal("invalid Meta proof accepted")
			}
		})
	}
	staleAuth := clusterauth.QuiesceProof{Version: clusterauth.QuiesceProofVersion, ClusterID: source.ClusterID, NodeID: clusterauth.NodeID, Epoch: source.Epoch + 1, Incarnation: source.Incarnation}
	staleRaw, _ := json.Marshal(staleAuth)
	if err := validateMigrationQuiesceEvidence(staleRaw, source, migrationEvidenceKindAuth); err == nil {
		t.Fatal("stale Auth proof accepted")
	}
	state := migrationRolloutState{
		MigrationID: "migration", AuthorityMigrationID: "authority", NativeMigrationID: "native",
		Destination: clusterauthority.MigrationEngine{Engine: clusterauthority.EngineHashiCorpRaft, Version: 1},
	}
	fence := clusterauthority.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: state.MigrationID, AuthorityMigrationID: state.AuthorityMigrationID,
		NativeMigrationID: state.NativeMigrationID, Destination: state.Destination, Source: source,
	}
	result := clusterauthority.MigrationAdminResult{
		Fence: &fence, ProofVersion: clusterauthority.MigrationProofVersion, Quiesced: true,
		QuiesceEvidence: validAuth, StableCut: source, DomainApplied: map[string]uint64{"auth": 0},
	}
	if err := validateMigrationAdminResponse(result, state, source, migrationEvidenceKindAuth); err != nil {
		t.Fatalf("watermark-bound Auth proof rejected: %v", err)
	}
	staleSequence := clusterauth.QuiesceProof{Version: clusterauth.QuiesceProofVersion, ClusterID: source.ClusterID, NodeID: clusterauth.NodeID, Epoch: source.Epoch, Incarnation: source.Incarnation, Sequence: 1}
	staleSequenceRaw, _ := json.Marshal(staleSequence)
	result.QuiesceEvidence = staleSequenceRaw
	if err := validateMigrationAdminResponse(result, state, source, migrationEvidenceKindAuth); err == nil {
		t.Fatal("Auth proof with stale native sequence accepted")
	}
}
