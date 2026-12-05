package clusterruntime

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
)

type syntheticFreshRolloutRoots struct {
	cfg         MigrationRolloutConfig
	authority   clusterauthority.AuthorityMigrationManifest
	target      clusterauthority.HashiCorpTargetManifest
	receipt     clusterauthority.AuthorityConversionReceipt
	capturePath string
}

// syntheticFreshRolloutRootFixture keeps the weighted fence, membership and
// native identity from the source fixture, but its receipt payload and Raft
// bytes remain synthetic. These tests exercise rollout phase and path binding;
// they do not prove conversion, Node.Start, activation, or serving.
func syntheticFreshRolloutRootFixture(t *testing.T) syntheticFreshRolloutRoots {
	t.Helper()
	cfg, receipt, capturePath := receiptBoundRolloutFixture(t)
	root := filepath.Dir(cfg.StatePath)
	authority, err := clusterauthority.LoadAuthorityMigrationManifest(cfg.AuthoritySourceDirectory)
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
	roots := make(map[string]string, len(target.Members))
	quarantines := make(map[string]string, len(target.Members))
	for _, member := range target.Members {
		roots[member.NodeID] = filepath.Join(root, "fresh-authority", member.NodeID)
		quarantines[member.NodeID] = filepath.Join(root, "fresh-authority-quarantine", member.NodeID)
	}
	if err := clusterauthority.PrepareHashiCorpAuthorityRootSet(cfg.AuthoritySourceDirectory, target, roots, filepath.Join(root, "fresh-staging-quarantine")); err != nil {
		t.Fatal(err)
	}

	states := make(map[string]string, len(target.Members))
	seedMembers := append([]clusterauthority.HashiCorpTargetStateRecord(nil), completed.Members...)
	for i := range seedMembers {
		nodeID := seedMembers[i].NodeID
		states[nodeID] = filepath.Join(roots[nodeID], "hashicorp")
		if err := os.Rename(cfg.HashiCorpTargetStateDirectories[nodeID], states[nodeID]); err != nil {
			t.Fatal(err)
		}
		markerPath := filepath.Join(states[nodeID], "bootstrap-state.json")
		raw, err := os.ReadFile(markerPath)
		if err != nil {
			t.Fatal(err)
		}
		initializing := strings.Replace(string(raw), `"state":"complete"`, `"state":"initializing"`, 1)
		if initializing == string(raw) {
			t.Fatalf("member %q had no completed fixture bootstrap marker", nodeID)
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
	seed := clusterauthority.HashiCorpAuthoritySeedInventory{
		Format: "compactfs-hashicorp-authority-seed", FormatVersion: 1,
		MigrationID: target.MigrationID, TargetDigest: target.TargetDigest,
		Members: seedMembers, CreatedAt: completed.CreatedAt,
	}
	seedPath := filepath.Join(root, "fresh-first-start-seed.json")
	if err := clusterauthority.PublishHashiCorpAuthoritySeedInventory(seedPath, target, seed); err != nil {
		t.Fatal(err)
	}
	sidecars := make(map[string]clusterauthority.HashiCorpFirstStartRestore, len(target.Members))
	createdAt := time.Date(2026, 12, 3, 2, 3, 4, 0, time.UTC)
	for _, member := range target.Members {
		sidecar, err := clusterauthority.BuildHashiCorpFirstStartRestore(authority, target, receipt, seed, member.NodeID, createdAt)
		if err != nil {
			t.Fatal(err)
		}
		if err := clusterauthority.PublishHashiCorpFirstStartRestore(clusterauthority.HashiCorpFirstStartRestorePath(roots[member.NodeID]), sidecar); err != nil {
			t.Fatal(err)
		}
		sidecars[member.NodeID] = sidecar
	}
	bundle, err := clusterauthority.BuildHashiCorpFirstStartRestoreBundle(authority, target, receipt, seed, sidecars, createdAt)
	if err != nil {
		t.Fatal(err)
	}
	bundlePath := filepath.Join(root, "fresh-first-start-bundle.json")
	if err := clusterauthority.PublishHashiCorpFirstStartRestoreBundle(bundlePath, bundle); err != nil {
		t.Fatal(err)
	}
	cfg.AuthorityDestinationDirectory = ""
	cfg.AuthorityQuarantineDirectory = ""
	cfg.HashiCorpAuthorityDestinationDirectories = roots
	cfg.HashiCorpAuthorityQuarantineDirectories = quarantines
	cfg.HashiCorpTargetStateDirectories = states
	cfg.HashiCorpTargetInventoryPath = filepath.Join(root, "fresh-completed-target-inventory.json")
	cfg.HashiCorpFirstStartSeedInventoryPath = seedPath
	cfg.HashiCorpFirstStartRestoreBundlePath = bundlePath
	return syntheticFreshRolloutRoots{cfg: cfg, authority: authority, target: target, receipt: receipt, capturePath: capturePath}
}

func assertSyntheticFirstStartNotPromoted(t *testing.T, cfg MigrationRolloutConfig) {
	t.Helper()
	paths := []string{cfg.HashiCorpTargetInventoryPath}
	for _, directory := range cfg.HashiCorpAuthorityDestinationDirectories {
		paths = append(paths,
			clusterauthority.HashiCorpFirstStartActivationReleasePath(directory),
			clusterauthority.AuthorityConversionReceiptPath(directory),
			clusterauthority.AuthorityConversionInventoryPath(directory),
		)
	}
	for _, path := range paths {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("first-start evidence %s was published before completed readback acceptance: %v", path, err)
		}
	}
}

func TestMigrationRolloutSyntheticFirstStartPreflightReadsAuthorityRootSidecars(t *testing.T) {
	f := syntheticFreshRolloutRootFixture(t)
	r, err := NewMigrationRollout(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.validateHashiCorpFirstStartPreflight(f.authority); err != nil {
		t.Fatalf("fresh root sidecars were not accepted before Start: %v", err)
	}
	assertSyntheticFirstStartNotPromoted(t, f.cfg)
	t.Run("detached-valid-state-directory", func(t *testing.T) {
		cfg := f.cfg
		cfg.HashiCorpTargetStateDirectories = make(map[string]string, len(f.cfg.HashiCorpTargetStateDirectories))
		for nodeID, directory := range f.cfg.HashiCorpTargetStateDirectories {
			cfg.HashiCorpTargetStateDirectories[nodeID] = directory
		}
		nodeID := f.target.Members[0].NodeID
		detached := filepath.Join(filepath.Dir(cfg.StatePath), "detached-valid-state", nodeID, "hashicorp")
		if err := os.MkdirAll(filepath.Join(detached, "snapshots"), 0700); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"engine-identity.json", "raft.db", "bootstrap-state.json"} {
			raw, err := os.ReadFile(filepath.Join(f.cfg.HashiCorpTargetStateDirectories[nodeID], name))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(detached, name), raw, 0600); err != nil {
				t.Fatal(err)
			}
		}
		// The detached directory holds the same synthetic seed state. Every
		// runtime root and its sidecar remain present and correctly bound; only
		// the configured state path is different from the runtime's root/hashicorp.
		cfg.HashiCorpTargetStateDirectories[nodeID] = detached
		detachedRollout, err := NewMigrationRollout(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := detachedRollout.validateHashiCorpFirstStartPreflight(f.authority); err == nil {
			t.Fatal("fresh first-start accepted detached member state despite correct root sidecars")
		}
		assertSyntheticFirstStartNotPromoted(t, cfg)
	})
	for _, member := range f.target.Members {
		source := clusterauthority.HashiCorpFirstStartRestorePath(f.cfg.HashiCorpAuthorityDestinationDirectories[member.NodeID])
		destination := clusterauthority.HashiCorpFirstStartRestorePath(f.cfg.HashiCorpTargetStateDirectories[member.NodeID])
		if err := os.Rename(source, destination); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.validateHashiCorpFirstStartPreflight(f.authority); err == nil {
		t.Fatal("fresh first-start accepted sidecars only below hashicorp/ instead of the Authority roots")
	}
	assertSyntheticFirstStartNotPromoted(t, f.cfg)
}

func TestMigrationRolloutSyntheticFirstStartOpenedRootsReachCompletedReadbackGate(t *testing.T) {
	f := syntheticFreshRolloutRootFixture(t)
	for _, member := range f.target.Members {
		root := f.cfg.HashiCorpAuthorityDestinationDirectories[member.NodeID]
		// Preserve both locations only in this regression so the old finalizer
		// gets past its earlier nested-sidecar check and reaches the erroneous
		// offline fresh-root rejection. The separate preflight test requires the
		// sidecar at its actual runtime root.
		sidecar, err := os.ReadFile(clusterauthority.HashiCorpFirstStartRestorePath(root))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(clusterauthority.HashiCorpFirstStartRestorePath(f.cfg.HashiCorpTargetStateDirectories[member.NodeID]), sidecar, 0600); err != nil {
			t.Fatal(err)
		}
		// These are static opened-root shape inputs, not an Authority journal or
		// proof that a real Node.Start has succeeded.
		marker := []byte(`{"format":"compactfs-authority-engine","format_version":1,"engine":"hashicorp-raft","engine_version":1}`)
		if err := os.WriteFile(filepath.Join(root, "authority-engine.json"), marker, 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "authority.db"), []byte("synthetic-opened-authority-store"), 0600); err != nil {
			t.Fatal(err)
		}
		bootstrapPath := filepath.Join(f.cfg.HashiCorpTargetStateDirectories[member.NodeID], "bootstrap-state.json")
		raw, err := os.ReadFile(bootstrapPath)
		if err != nil {
			t.Fatal(err)
		}
		completed := strings.Replace(string(raw), `"state":"initializing"`, `"state":"complete"`, 1)
		if completed == string(raw) {
			t.Fatalf("member %q had no initializing fixture bootstrap marker", member.NodeID)
		}
		if err := os.WriteFile(bootstrapPath, []byte(completed), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := clusterauthority.ValidateHashiCorpAuthorityRootSet(f.target, f.authority, f.cfg.HashiCorpAuthorityDestinationDirectories); !errors.Is(err, clusterauthority.ErrMigrationMismatch) {
		t.Fatalf("offline fresh-root validation accepted opened runtime files: %v", err)
	}
	r, err := NewMigrationRollout(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	state := migrationRolloutState{
		MigrationID: f.receipt.SourceFenceID, AuthorityMigrationID: f.authority.MigrationID,
		HashiCorpTargetID: f.target.MigrationID, HashiCorpTargetDigest: f.target.TargetDigest,
		Destination: f.cfg.Destination,
	}
	err = r.finalizeHashiCorpFirstStart(t.Context(), state, f.authority, strings.Repeat("0", sha256.Size*2))
	if !errors.Is(err, ErrMigrationRolloutProof) || !strings.Contains(err.Error(), "completed inventory differs from target proof") {
		t.Fatalf("opened roots did not reach the completed-readback mismatch gate: %v", err)
	}
	assertSyntheticFirstStartNotPromoted(t, f.cfg)
}
