package clusterruntime

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
)

func migrationRolloutGeneratedID(t *testing.T) (MigrationRolloutConfig, MigrationRolloutStatus) {
	t.Helper()
	cfg := newMigrationRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if done, err := r.Step(t.Context()); err != nil || done {
		t.Fatalf("initial public Step: done=%t err=%v", done, err)
	}
	status, exists, err := r.Status()
	if err != nil || !exists || status.Phase != migrationRolloutPhaseReady {
		t.Fatalf("initial public Status: exists=%t status=%+v err=%v", exists, status, err)
	}
	return cfg, status
}

// This is an ID compatibility check at the real consensus API, not a complete
// source-to-target rollout. The separate one-voter engine installs and reopens
// a durable fence using the exact ID returned by the coordinator's public Step.
func TestMigrationRolloutGeneratedIDInstallsConsensusFence(t *testing.T) {
	cfg, rollout := migrationRolloutGeneratedID(t)
	directory := filepath.Join(t.TempDir(), "weighted-fence-consumer")
	a, err := clusterauthority.Open(clusterauthority.Config{
		Directory: directory, ClusterID: "rollout-id-consumer", NodeID: "source", PeerNodeID: "raft:rollout-id-consumer",
		Incarnation: "rollout-id-generation", Epoch: 1, Role: clusterauthority.Leader,
		Engine: clusterauthority.EngineWeightedRaft, EngineVersion: clusterauthority.EngineVersionV1, Weighted: true,
		ReplicationTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := a.Register("namespace", func(context.Context, uint64, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("namespace", func(context.Context) (uint64, error) { return 0, nil }); err != nil {
		t.Fatal(err)
	}
	raftConfig := raft.Config{
		Directory: filepath.Join(directory, "raft"), ClusterID: "rollout-id-consumer", NodeID: "source",
		Members:         []raft.Member{{ID: "source", Weight: 1, Priority: 100}},
		ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond,
	}
	if err := raft.Initialize(raftConfig); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := a.StartWeightedRaft(ctx, raftConfig, func(context.Context, clusterauthority.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	for !a.Status().Active {
		select {
		case <-ctx.Done():
			t.Fatalf("weighted fence consumer did not activate: %+v", a.Status())
		case <-time.After(10 * time.Millisecond):
		}
	}
	status := a.Status()
	fence := clusterauthority.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: rollout.MigrationID, AuthorityMigrationID: rollout.AuthorityMigrationID, NativeMigrationID: rollout.NativeMigrationID,
		Destination: cfg.Destination,
		Source: clusterauthority.MigrationCut{
			Engine: clusterauthority.EngineWeightedRaft, EngineVersion: clusterauthority.EngineVersionV1,
			ClusterID: status.ClusterID, NodeID: status.NodeID, Incarnation: status.Incarnation, Epoch: status.Epoch,
			Last: status.Last, Committed: status.Committed, Applied: status.Applied, HeadHash: status.HeadHash,
		},
	}
	if err := a.InstallMigrationFence(ctx, fence); err != nil {
		t.Fatalf("public Step ID %q rejected by real InstallMigrationFence: %v", rollout.MigrationID, err)
	}
	if err := a.Check(ctx); !errors.Is(err, clusterauthority.ErrMigrationFenced) {
		t.Fatalf("installed consensus fence did not close admission: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if got, err := clusterauthority.ReadMigrationFence(directory, rollout.MigrationID); err != nil || got != fence {
		t.Fatalf("durable public Step fence: got=%+v err=%v", got, err)
	}
	t.Logf("public Step ID has %d characters and real weighted consensus fence is durable", len(rollout.MigrationID))
}

func TestMigrationRolloutGeneratedIDBuildsFirstStartHold(t *testing.T) {
	cfg, rollout := migrationRolloutGeneratedID(t)
	authority, err := clusterauthority.LoadAuthorityMigrationManifest(cfg.AuthoritySourceDirectory)
	if err != nil {
		t.Fatal(err)
	}
	target, err := clusterauthority.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	hold, err := clusterauthority.BuildHashiCorpFirstStartActivationHold(rollout.MigrationID, authority, target,
		strings.Repeat("a", 64), strings.Repeat("b", 64), time.Now().UTC())
	if err != nil {
		t.Fatalf("public Step ID %q rejected by first-start BuildHold: %v", rollout.MigrationID, err)
	}
	if hold.RolloutMigrationID != rollout.MigrationID {
		t.Fatalf("first-start hold replaced public Step ID: got=%q want=%q", hold.RolloutMigrationID, rollout.MigrationID)
	}
	t.Logf("public Step ID has %d characters and first-start BuildHold preserves it", len(rollout.MigrationID))
}

func TestMigrationRolloutLegacyOpaqueIDResumes(t *testing.T) {
	legacyID := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{0xa5}, 32))
	for _, version := range []uint32{migrationRolloutLegacyVersion, migrationRolloutVersionV2, migrationRolloutVersionV3, migrationRolloutVersion} {
		t.Run(strconv.FormatUint(uint64(version), 10), func(t *testing.T) {
			cfg, _ := migrationRolloutGeneratedID(t)
			state, exists, err := readMigrationRolloutState(cfg.StatePath)
			if err != nil || !exists {
				t.Fatalf("read prepared state: exists=%t err=%v", exists, err)
			}
			state.FormatVersion, state.MigrationID = version, legacyID
			raw, err := json.Marshal(state)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(cfg.StatePath, raw, 0600); err != nil {
				t.Fatal(err)
			}
			resumed, err := NewMigrationRollout(cfg)
			if err != nil {
				t.Fatal(err)
			}
			status, exists, err := resumed.Status()
			if err != nil || !exists || status.MigrationID != legacyID {
				t.Fatalf("read legacy opaque ID: exists=%t status=%+v err=%v", exists, status, err)
			}
			if done, err := resumed.Step(t.Context()); err != nil || done {
				t.Fatalf("resume legacy opaque ID: done=%t err=%v", done, err)
			}
			state, exists, err = readMigrationRolloutState(cfg.StatePath)
			if err != nil || !exists || state.MigrationID != legacyID || state.Phase != migrationRolloutPhaseFence || state.FormatVersion != migrationRolloutVersion {
				t.Fatalf("resume rewrote legacy opaque ID or failed to advance: exists=%t state=%+v err=%v", exists, state, err)
			}
		})
	}
}
