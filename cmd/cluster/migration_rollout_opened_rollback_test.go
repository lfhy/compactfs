package clusterruntime

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
)

// This helper delegates to the existing external argv proof helper after
// binding its local test evidence to the fixture's real weighted source cut.
// The opened target DB bytes and service-drain claims remain synthetic; this
// test does not qualify Node.Start, operator drain, or production rollback.
func TestMigrationRolloutOpenedRootRollbackCommandHelper(t *testing.T) {
	if os.Getenv("CPFS_MIGRATION_TEST_OPENED_ROLLBACK_HELPER") != "1" {
		return
	}
	manifest, err := clusterauthority.LoadAuthorityMigrationManifest(os.Getenv("CPFS_MIGRATION_TEST_OPENED_ROLLBACK_SOURCE"))
	if err != nil {
		t.Fatal(err)
	}
	source := manifest.Source
	for name, value := range map[string]string{
		"CPFS_MIGRATION_TEST_SOURCE_ENGINE":         string(source.Engine),
		"CPFS_MIGRATION_TEST_SOURCE_ENGINE_VERSION": strconv.FormatUint(uint64(source.EngineVersion), 10),
		"CPFS_MIGRATION_TEST_SOURCE_CLUSTER_ID":     source.ClusterID,
		"CPFS_MIGRATION_TEST_SOURCE_NODE_ID":        source.NodeID,
		"CPFS_MIGRATION_TEST_SOURCE_INCARNATION":    source.Incarnation,
		"CPFS_MIGRATION_TEST_SOURCE_EPOCH":          strconv.FormatUint(source.Epoch, 10),
		"CPFS_MIGRATION_TEST_SOURCE_LAST":           strconv.FormatUint(source.Last, 10),
		"CPFS_MIGRATION_TEST_SOURCE_COMMITTED":      strconv.FormatUint(source.Committed, 10),
		"CPFS_MIGRATION_TEST_SOURCE_APPLIED":        strconv.FormatUint(source.Applied, 10),
		"CPFS_MIGRATION_TEST_SOURCE_HEAD_HASH":      source.HeadHash,
	} {
		if err := os.Setenv(name, value); err != nil {
			t.Fatal(err)
		}
	}
	TestMigrationRolloutCommandHelper(t)
}

func captureSyntheticOpenedRootFiles(t *testing.T, root string) map[string][]byte {
	t.Helper()
	files := make(map[string][]byte)
	if err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			t.Fatalf("synthetic root contained non-regular file %s", path)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		files[relative] = raw
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return files
}

func preserveSyntheticOpenedRollbackFailure(t *testing.T, fixtureRoot string, cfg MigrationRolloutConfig, rollbackErr error) {
	t.Helper()
	directory := os.Getenv("CPFS_MIGRATION_TEST_OPENED_ROLLBACK_ARTIFACTS")
	if directory == "" {
		return
	}
	// Preserve only this isolated synthetic fixture, never any external/user
	// paths. This copy lets the old-order split state survive t.TempDir cleanup.
	if !strings.HasPrefix(fixtureRoot, filepath.Clean(os.TempDir())+string(filepath.Separator)) {
		t.Fatalf("synthetic fixture is outside isolated TMPDIR: %s", fixtureRoot)
	}
	archive := filepath.Join(directory, "observed-fixture")
	if err := filepath.WalkDir(fixtureRoot, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		relative, err := filepath.Rel(fixtureRoot, path)
		if err != nil {
			return err
		}
		target := filepath.Join(archive, relative)
		if entry.IsDir() {
			return os.MkdirAll(target, 0700)
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			t.Fatalf("synthetic evidence contained non-regular file %s", path)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, raw, info.Mode().Perm())
	}); err != nil {
		t.Fatal(err)
	}
	type pathObservation struct {
		Path        string `json:"path"`
		Exists      bool   `json:"exists"`
		IsDirectory bool   `json:"is_directory"`
		Bytes       int64  `json:"bytes,omitempty"`
		SHA256      string `json:"sha256,omitempty"`
		Error       string `json:"error,omitempty"`
	}
	report := struct {
		FixtureRoot   string            `json:"original_fixture_root"`
		ArchiveRoot   string            `json:"preserved_fixture_root"`
		RollbackError string            `json:"rollback_error"`
		Paths         []pathObservation `json:"paths"`
	}{FixtureRoot: fixtureRoot, ArchiveRoot: archive}
	if rollbackErr != nil {
		report.RollbackError = rollbackErr.Error()
	}
	paths := []string{cfg.StatePath, cfg.HashiCorpTargetInventoryPath, cfg.HashiCorpTargetRollbackInventoryPath, cfg.NativeDestinationDirectory, cfg.NativeQuarantineDirectory}
	for nodeID, root := range cfg.HashiCorpAuthorityDestinationDirectories {
		paths = append(paths, root, filepath.Join(root, "authority.db"), cfg.HashiCorpTargetStateDirectories[nodeID],
			cfg.HashiCorpAuthorityQuarantineDirectories[nodeID],
			filepath.Join(cfg.HashiCorpTargetQuarantineDirectory, hashicorpStateNodeSuffixForTest(nodeID)))
	}
	for _, path := range paths {
		observed := pathObservation{Path: path}
		info, err := os.Lstat(path)
		if err == nil {
			observed.Exists, observed.IsDirectory, observed.Bytes = true, info.IsDir(), info.Size()
			if info.Mode().IsRegular() {
				raw, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				sum := sha256.Sum256(raw)
				observed.SHA256 = hex.EncodeToString(sum[:])
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			observed.Error = err.Error()
		}
		report.Paths = append(report.Paths, observed)
	}
	raw, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "path-observations.json"), append(raw, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	t.Logf("preserved synthetic rollback fixture and path observations in %s", directory)
}

func TestMigrationRolloutSyntheticFirstStartPublicRollbackQuarantinesOpenedWholeRoots(t *testing.T) {
	f := syntheticFreshRolloutRootFixture(t)
	fixtureRoot := filepath.Dir(f.cfg.StatePath)
	f.cfg.HashiCorpTargetRollbackInventoryPath = filepath.Join(fixtureRoot, "opened-rollback-inventory.json")
	f.cfg.RollbackCommand = []string{os.Args[0], "-test.run=^TestMigrationRolloutOpenedRootRollbackCommandHelper$"}
	t.Setenv("CPFS_MIGRATION_TEST_OPENED_ROLLBACK_HELPER", "1")
	t.Setenv("CPFS_MIGRATION_TEST_OPENED_ROLLBACK_SOURCE", f.cfg.AuthoritySourceDirectory)
	t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_ACCEPTED_WRITES", "0")
	t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_SERVING", "0")
	t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_PROOF_VERSION", strconv.FormatUint(uint64(migrationRollbackProofVersion), 10))
	r, err := NewMigrationRollout(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if done, err := r.Step(t.Context()); err != nil || done {
		t.Fatalf("initialize synthetic fresh rollout: done=%t err=%v", done, err)
	}
	state, exists, err := readMigrationRolloutState(f.cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("read initialized rollout: exists=%t err=%v", exists, err)
	}
	hold, err := clusterauthority.BuildHashiCorpFirstStartActivationHold(state.MigrationID, f.authority, f.target,
		state.HashiCorpFirstStartBundleSHA256, state.HashiCorpFirstStartSeedSHA256, time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	filesByNode := make(map[string]map[string][]byte, len(f.target.Members))
	for _, member := range f.target.Members {
		root := f.cfg.HashiCorpAuthorityDestinationDirectories[member.NodeID]
		if err := clusterauthority.PublishHashiCorpFirstStartActivationHold(root, hold); err != nil {
			t.Fatal(err)
		}
		marker := []byte(`{"format":"compactfs-authority-engine","format_version":1,"engine":"hashicorp-raft","engine_version":1}`)
		if err := os.WriteFile(filepath.Join(root, "authority-engine.json"), marker, 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "authority.db"), []byte("synthetic-opened-authority-store:"+member.NodeID), 0600); err != nil {
			t.Fatal(err)
		}
		bootstrapPath := filepath.Join(f.cfg.HashiCorpTargetStateDirectories[member.NodeID], "bootstrap-state.json")
		raw, err := os.ReadFile(bootstrapPath)
		if err != nil {
			t.Fatal(err)
		}
		completed := strings.Replace(string(raw), `"state":"initializing"`, `"state":"complete"`, 1)
		if completed == string(raw) {
			t.Fatalf("member %q had no initializing bootstrap marker", member.NodeID)
		}
		if err := os.WriteFile(bootstrapPath, []byte(completed), 0600); err != nil {
			t.Fatal(err)
		}
		filesByNode[member.NodeID] = captureSyntheticOpenedRootFiles(t, root)
	}
	if err := clusterauthority.ValidateHashiCorpAuthorityRuntimeRootSet(f.target, f.authority, f.cfg.HashiCorpAuthorityDestinationDirectories, f.cfg.HashiCorpTargetStateDirectories); err != nil {
		t.Fatalf("synthetic opened-root shape is invalid: %v", err)
	}
	inventory, err := clusterauthority.InspectHashiCorpTargetState(f.target, f.cfg.HashiCorpTargetStateDirectories, time.Date(2026, 12, 3, 10, 0, 1, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	digest, err := clusterauthority.HashiCorpTargetStateInventorySHA256(f.target, inventory)
	if err != nil {
		t.Fatal(err)
	}
	if err := clusterauthority.PublishHashiCorpTargetStateInventory(f.cfg.HashiCorpTargetInventoryPath, f.target, inventory); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_INVENTORY_SHA256", digest)
	state.Phase, state.StartAttempted = migrationRolloutPhaseTarget, true
	if err := writeMigrationRolloutState(f.cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}

	rollbackErr := r.Rollback(t.Context())
	preserveSyntheticOpenedRollbackFailure(t, fixtureRoot, f.cfg, rollbackErr)
	if rollbackErr != nil {
		t.Errorf("public rollback must quarantine stopped opened roots intact after valid proof: %v", rollbackErr)
	}
	status, exists, err := r.Status()
	if err != nil || !exists || status.Phase != migrationRolloutPhaseClosed {
		t.Errorf("opened-root rollback did not reach closed: exists=%t status=%+v err=%v", exists, status, err)
	}
	log, err := os.ReadFile(os.Getenv("CPFS_MIGRATION_TEST_LOG"))
	if err != nil || string(log) != migrationRolloutPhaseRoll+"\n" {
		t.Errorf("public rollback did not invoke exactly one external proof command: log=%q err=%v", log, err)
	}
	for _, member := range f.target.Members {
		root := f.cfg.HashiCorpAuthorityDestinationDirectories[member.NodeID]
		quarantine := f.cfg.HashiCorpAuthorityQuarantineDirectories[member.NodeID]
		if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("opened Authority root %q remains outside whole-root quarantine: %v", member.NodeID, err)
		}
		for relative, want := range filesByNode[member.NodeID] {
			raw, err := os.ReadFile(filepath.Join(quarantine, relative))
			if err != nil || !bytes.Equal(raw, want) {
				t.Errorf("whole-root quarantine lost or changed member=%q file=%q: %v", member.NodeID, relative, err)
			}
		}
		detached := filepath.Join(f.cfg.HashiCorpTargetQuarantineDirectory, hashicorpStateNodeSuffixForTest(member.NodeID))
		if _, err := os.Lstat(detached); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("opened member %q nested state was detached from its Authority root: %v", member.NodeID, err)
		}
		for _, candidate := range []string{root, quarantine, detached} {
			for _, path := range []string{clusterauthority.HashiCorpFirstStartActivationReleasePath(candidate), clusterauthority.HashiCorpFirstStartActivationAttemptPath(candidate), clusterauthority.HashiCorpFirstStartActivationCompletePath(candidate)} {
				if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("synthetic stopped rollback published activation evidence %s: %v", path, err)
				}
			}
		}
	}
	if _, err := os.Lstat(f.cfg.NativeDestinationDirectory); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("native destination remains after whole-root rollback: %v", err)
	}
	if _, err := os.Lstat(f.cfg.NativeQuarantineDirectory); err != nil {
		t.Errorf("native destination did not enter quarantine: %v", err)
	}
}
