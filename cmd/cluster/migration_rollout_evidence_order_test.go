package clusterruntime

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
)

// This helper and the fresh-root fixture are deliberately synthetic. They
// exercise the coordinator's evidence-before-promotion order; they do not
// execute a real Node.Start, native restore, or production activation callback.
func TestMigrationRolloutEvidenceOrderCommandHelper(t *testing.T) {
	if os.Getenv("CPFS_MIGRATION_TEST_EVIDENCE_ORDER_HELPER") != "1" {
		return
	}
	fail := func(err error) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(94)
	}
	authority, err := clusterauthority.LoadAuthorityMigrationManifest(os.Getenv("CPFS_MIGRATION_TEST_EVIDENCE_AUTHORITY_SOURCE"))
	if err != nil {
		fail(err)
	}
	source := authority.Source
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
			fail(err)
		}
	}
	evidence := MigrationEvidenceDigests{
		MetaQuiesce: writeMigrationTestEvidence("CPFS_MIGRATION_META_QUIESCE_EVIDENCE_PATH", migrationEvidenceKindMeta),
		AuthQuiesce: writeMigrationTestEvidence("CPFS_MIGRATION_AUTH_QUIESCE_EVIDENCE_PATH", migrationEvidenceKindAuth),
		NativeDrain: writeMigrationTestEvidence("CPFS_MIGRATION_NATIVE_DRAIN_EVIDENCE_PATH", migrationEvidenceKindNative),
	}
	// A stale digest is syntactically valid, so validateMigrationTargetProof
	// accepts its shape. Only the disk-bound evidence gate can reject it.
	switch os.Getenv("CPFS_MIGRATION_TEST_EVIDENCE_DRIFT") {
	case "meta":
		evidence.MetaQuiesce = strings.Repeat("0", sha256.Size*2)
	case "auth":
		evidence.AuthQuiesce = strings.Repeat("0", sha256.Size*2)
	case "native":
		evidence.NativeDrain = strings.Repeat("0", sha256.Size*2)
	default:
		fail(errors.New("unknown evidence drift kind"))
	}
	target, err := clusterauthority.LoadHashiCorpTargetManifest(os.Getenv("CPFS_MIGRATION_HASHICORP_TARGET_MANIFEST_PATH"))
	if err != nil {
		fail(err)
	}
	var states map[string]string
	if err := json.Unmarshal([]byte(os.Getenv("CPFS_MIGRATION_HASHICORP_TARGET_STATE_DIRECTORIES_JSON")), &states); err != nil {
		fail(err)
	}
	inventory, err := clusterauthority.InspectHashiCorpTargetState(target, states, time.Now().UTC())
	if err != nil {
		fail(err)
	}
	digest, err := clusterauthority.HashiCorpTargetStateInventorySHA256(target, inventory)
	if err != nil {
		fail(err)
	}
	proof := MigrationTargetProof{
		Format: migrationProofFormat, FormatVersion: migrationProofVersion,
		MigrationID:          os.Getenv("CPFS_MIGRATION_ID"),
		AuthorityMigrationID: os.Getenv("CPFS_MIGRATION_AUTHORITY_ID"),
		NativeMigrationID:    os.Getenv("CPFS_MIGRATION_NATIVE_ID"),
		Destination:          authority.Destination, AcceptedWrites: 0,
		TargetIdentity:             "synthetic-evidence-order-target",
		TargetStateInventorySHA256: digest, Evidence: evidence,
	}
	raw, err := json.Marshal(proof)
	if err != nil {
		fail(err)
	}
	if _, err := os.Stdout.Write(raw); err != nil {
		fail(err)
	}
	os.Exit(0)
}

type syntheticEvidenceActivationObservation struct {
	callbacks int
	err       error
}

// observeSyntheticActivationRelease records a synthetic callback sentinel
// only after a real coordinator publication opens its activation-release gate.
// It publishes public attempt/completion markers solely to let the old order
// reach the later evidence failure; these markers are never real activation
// qualification. The fixed order must publish nothing and invoke no sentinel.
func observeSyntheticActivationRelease(ctx context.Context, root string) <-chan syntheticEvidenceActivationObservation {
	result := make(chan syntheticEvidenceActivationObservation, 1)
	go func() {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			_, err := os.Lstat(clusterauthority.HashiCorpFirstStartActivationReleasePath(root))
			if err == nil {
				now := time.Date(2026, 12, 3, 8, 0, 0, 0, time.UTC)
				if err := clusterauthority.PublishHashiCorpFirstStartActivationAttempt(root, now); err != nil {
					result <- syntheticEvidenceActivationObservation{err: err}
					return
				}
				// This count is the synthetic callback sentinel, between the
				// durable pre-callback attempt and completion publications.
				err := clusterauthority.PublishHashiCorpFirstStartActivationComplete(root, 1, now)
				result <- syntheticEvidenceActivationObservation{callbacks: 1, err: err}
				return
			}
			if !errors.Is(err, os.ErrNotExist) {
				result <- syntheticEvidenceActivationObservation{err: err}
				return
			}
			select {
			case <-ctx.Done():
				result <- syntheticEvidenceActivationObservation{}
				return
			case <-ticker.C:
			}
		}
	}()
	return result
}

func TestMigrationRolloutSyntheticFirstStartRejectsProofEvidenceBeforePromotion(t *testing.T) {
	for _, kind := range []string{"meta", "auth", "native"} {
		t.Run(kind, func(t *testing.T) {
			f := syntheticFreshRolloutRootFixture(t)
			t.Setenv("CPFS_MIGRATION_TEST_EVIDENCE_ORDER_HELPER", "1")
			t.Setenv("CPFS_MIGRATION_TEST_EVIDENCE_AUTHORITY_SOURCE", f.cfg.AuthoritySourceDirectory)
			t.Setenv("CPFS_MIGRATION_TEST_EVIDENCE_DRIFT", kind)
			f.cfg.ConfirmCommand = []string{os.Args[0], "-test.run=^TestMigrationRolloutEvidenceOrderCommandHelper$"}
			f.cfg.OperationTimeout = 5 * time.Second
			r, err := NewMigrationRollout(f.cfg)
			if err != nil {
				t.Fatal(err)
			}
			// The public initial Step binds the actual durable source fence and
			// all canonical bundle/seed/root-map digests while roots are fresh.
			if done, err := r.Step(t.Context()); err != nil || done {
				t.Fatalf("initialize synthetic rollout: done=%t err=%v", done, err)
			}
			state, exists, err := readMigrationRolloutState(f.cfg.StatePath)
			if err != nil || !exists {
				t.Fatalf("read initialized state: exists=%t err=%v", exists, err)
			}
			now := time.Date(2026, 12, 3, 7, 0, 0, 0, time.UTC)
			hold, err := clusterauthority.BuildHashiCorpFirstStartActivationHold(state.MigrationID, f.authority, f.target,
				state.HashiCorpFirstStartBundleSHA256, state.HashiCorpFirstStartSeedSHA256, now)
			if err != nil {
				t.Fatal(err)
			}
			for _, member := range f.target.Members {
				root := f.cfg.HashiCorpAuthorityDestinationDirectories[member.NodeID]
				if err := clusterauthority.PublishHashiCorpFirstStartActivationHold(root, hold); err != nil {
					t.Fatal(err)
				}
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
					t.Fatalf("member %q had no initializing bootstrap marker", member.NodeID)
				}
				if err := os.WriteFile(bootstrapPath, []byte(completed), 0600); err != nil {
					t.Fatal(err)
				}
			}
			// Resume directly at the public target-confirming transition. This
			// test never represents its fixture writes as successful Node.Start.
			state.Phase, state.StartAttempted = migrationRolloutPhaseTarget, true
			if err := writeMigrationRolloutState(f.cfg.StatePath, state); err != nil {
				t.Fatal(err)
			}
			assertSyntheticFirstStartNotPromoted(t, f.cfg)
			observerCtx, stopObserver := context.WithCancel(t.Context())
			observed := observeSyntheticActivationRelease(observerCtx, f.cfg.HashiCorpAuthorityDestinationDirectories[f.target.Members[0].NodeID])
			done, stepErr := r.Step(t.Context())
			stopObserver()
			observation := <-observed
			if observation.err != nil {
				t.Errorf("synthetic release observer: %v", observation.err)
			}
			if done || !errors.Is(stepErr, ErrMigrationRolloutProof) || !strings.Contains(stepErr.Error(), "evidence digest does not match proof") {
				t.Errorf("drifted %s proof did not fail at evidence binding: done=%t err=%v", kind, done, stepErr)
			}
			if observation.callbacks != 0 {
				t.Errorf("drifted %s proof invoked %d synthetic activation callback(s)", kind, observation.callbacks)
			}
			paths := []string{f.cfg.HashiCorpTargetInventoryPath}
			for _, root := range f.cfg.HashiCorpAuthorityDestinationDirectories {
				paths = append(paths,
					clusterauthority.AuthorityConversionReceiptPath(root),
					clusterauthority.AuthorityConversionInventoryPath(root),
					clusterauthority.HashiCorpFirstStartActivationReleasePath(root),
					clusterauthority.HashiCorpFirstStartActivationAttemptPath(root),
					clusterauthority.HashiCorpFirstStartActivationCompletePath(root),
				)
			}
			for _, path := range paths {
				if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("drifted %s proof published promotion/activation evidence %s: %v", kind, path, err)
				}
			}
			status, exists, err := r.Status()
			if err != nil || !exists || status.Phase != migrationRolloutPhaseTarget || status.ProofSHA256 != "" {
				t.Errorf("drifted %s proof changed durable target-confirming state: exists=%t status=%+v err=%v", kind, exists, status, err)
			}
		})
	}
}
