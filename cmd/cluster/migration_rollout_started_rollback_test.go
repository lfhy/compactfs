package clusterruntime

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
)

func startedRollbackTestState() (migrationRolloutState, MigrationStartedRollbackIntent) {
	state := migrationRolloutState{
		Format: migrationRolloutFormat, FormatVersion: migrationRolloutVersion,
		MigrationID: strings.Repeat("a", 32), Phase: migrationRolloutPhaseRoll,
		AuthorityMigrationID: strings.Repeat("b", 32), NativeMigrationID: strings.Repeat("c", 32),
		StartAttempted: true, RollbackOriginPhase: migrationRolloutPhaseTarget,
		Destination: clusterauthority.MigrationEngine{Engine: clusterauthority.EngineWeightedRaft, Version: clusterauthority.EngineVersionV1},
		UpdatedAt:   time.Date(2026, 12, 5, 1, 2, 3, 0, time.UTC).Format(time.RFC3339),
	}
	intent := MigrationStartedRollbackIntent{
		Format: startedRollbackIntentFormat, ProtocolVersion: startedRollbackIntentVersion,
		OriginPhase: migrationRolloutPhaseTarget, MigrationID: state.MigrationID,
		AuthorityMigrationID: state.AuthorityMigrationID, NativeMigrationID: state.NativeMigrationID,
		Destination:       state.Destination,
		SourceFenceSHA256: strings.Repeat("d", 64), OperationToken: strings.Repeat("e", 64),
		OperationFenceSHA256: strings.Repeat("d", 64), TargetStateDigest: strings.Repeat("f", 64),
		AuthorityDestinationSHA256: strings.Repeat("0", 64), AuthorityQuarantineSHA256: strings.Repeat("1", 64),
	}
	return state, intent
}

func TestStartedRollbackIntentIsStrictAndDurableInState(t *testing.T) {
	state, intent := startedRollbackTestState()
	state.StartedRollbackIntent = &intent
	if err := intent.validate(state); err != nil {
		t.Fatal(err)
	}
	if err := validateMigrationRolloutState(state); err != nil {
		t.Fatalf("nested started rollback state rejected: %v", err)
	}
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	var roundTrip migrationRolloutState
	if err := json.Unmarshal(raw, &roundTrip); err != nil {
		t.Fatal(err)
	}
	if roundTrip.StartedRollbackIntent == nil || *roundTrip.StartedRollbackIntent != intent {
		t.Fatalf("started rollback intent was not retained by state JSON: %+v", roundTrip.StartedRollbackIntent)
	}
	state.RollbackOriginPhase = migrationRolloutPhaseServe
	intent.OriginPhase = migrationRolloutPhaseServe
	state.StartedRollbackIntent = &intent
	if err := validateMigrationRolloutState(state); err != nil {
		t.Fatalf("serving-origin started rollback state rejected: %v", err)
	}
	intent.HoldEnded = true
	intent.HoldStarted = false
	if err := intent.validate(state); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("ended hold without start accepted: %v", err)
	}
}

func TestPrepareStartedRollbackIntentRequiresDurableSourceHold(t *testing.T) {
	root := t.TempDir()
	statePath := filepath.Join(root, "rollout.json")
	state, intent := startedRollbackTestState()
	state.Phase = migrationRolloutPhaseTarget
	state.RollbackOriginPhase = ""
	if err := writeMigrationRolloutState(statePath, state); err != nil {
		t.Fatal(err)
	}
	r := &MigrationRollout{cfg: MigrationRolloutConfig{
		StatePath: statePath, AuthoritySourceDirectory: filepath.Join(root, "authority-source"),
		Destination:             state.Destination,
		MetaQuiesceEvidencePath: filepath.Join(root, "meta-evidence"),
		AuthQuiesceEvidencePath: filepath.Join(root, "auth-evidence"),
		NativeDrainEvidencePath: filepath.Join(root, "native-evidence"),
	}}
	if err := os.MkdirAll(r.cfg.AuthoritySourceDirectory, 0700); err != nil {
		t.Fatal(err)
	}
	claimed := intent
	claimed.HoldStarted = true
	if err := r.PrepareStartedRollbackIntent(t.Context(), claimed); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("prepare with claimed hold err=%v", err)
	}
	if err := r.PrepareStartedRollbackIntent(t.Context(), intent); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("prepare without durable source hold err=%v", err)
	}
	current, exists, err := readMigrationRolloutState(statePath)
	if err != nil || !exists {
		t.Fatalf("state readback exists=%t err=%v", exists, err)
	}
	if current.StartedRollbackIntent != nil || current.Phase != migrationRolloutPhaseTarget {
		t.Fatalf("failed prepare changed durable state: %+v", current)
	}
}

func TestBindStartedRollbackOperationRequiresExactDurableIntent(t *testing.T) {
	root := t.TempDir()
	statePath := filepath.Join(root, "rollout.json")
	state, intent := startedRollbackTestState()
	state.StartedRollbackIntent = &intent
	if err := writeMigrationRolloutState(statePath, state); err != nil {
		t.Fatal(err)
	}
	r := &MigrationRollout{cfg: MigrationRolloutConfig{
		StatePath: statePath, AuthoritySourceDirectory: filepath.Join(root, "authority-source"),
		Destination:             state.Destination,
		MetaQuiesceEvidencePath: filepath.Join(root, "meta-evidence"),
		AuthQuiesceEvidencePath: filepath.Join(root, "auth-evidence"),
		NativeDrainEvidencePath: filepath.Join(root, "native-evidence"),
	}}
	if err := os.MkdirAll(r.cfg.AuthoritySourceDirectory, 0700); err != nil {
		t.Fatal(err)
	}
	operation := clusterauthority.MigrationOperation{MigrationID: intent.MigrationID, Token: intent.OperationToken, FenceSHA256: intent.OperationFenceSHA256}
	if err := r.BindStartedRollbackOperation(t.Context(), operation); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("bind without durable source hold err=%v", err)
	}
	current, exists, err := readMigrationRolloutState(statePath)
	if err != nil || !exists {
		t.Fatalf("state readback exists=%t err=%v", exists, err)
	}
	if current.StartedRollbackIntent == nil || current.StartedRollbackIntent.HoldStarted {
		t.Fatalf("failed bind changed hold state: %+v", current.StartedRollbackIntent)
	}
	endedState := current
	endedIntent := *current.StartedRollbackIntent
	endedIntent.HoldStarted, endedIntent.HoldEnded = true, true
	endedState.StartedRollbackIntent = &endedIntent
	if err := writeMigrationRolloutState(statePath, endedState); err != nil {
		t.Fatal(err)
	}
	if err := r.BindStartedRollbackOperation(t.Context(), operation); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("rebind ended operation err=%v", err)
	}
}

func openStartedRollbackWeightedSource(t *testing.T, cfg MigrationRolloutConfig) *clusterauthority.Authority {
	t.Helper()
	a, err := clusterauthority.Open(clusterauthority.Config{
		Directory: cfg.AuthoritySourceDirectory, ClusterID: "weighted-rollout-cluster", NodeID: "meta-a", PeerNodeID: "raft:weighted-rollout",
		Incarnation: "weighted-rollout-incarnation", Epoch: 1, Role: clusterauthority.Leader,
		Engine: clusterauthority.EngineWeightedRaft, EngineVersion: clusterauthority.EngineVersionV1, Weighted: true,
		ReplicationTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	var applied atomic.Uint64
	if err := a.Register("namespace", func(_ context.Context, sequence uint64, _ []byte) error { applied.Store(sequence); return nil }); err != nil {
		a.Close()
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("namespace", func(context.Context) (uint64, error) { return applied.Load(), nil }); err != nil {
		a.Close()
		t.Fatal(err)
	}
	if err := a.RegisterSnapshotParticipant("namespace", clusterauthority.SnapshotParticipant{
		Capture: func(context.Context, clusterauthority.SnapshotDomain) ([]byte, error) {
			return []byte(`{"fixture":"started-rollback"}`), nil
		},
		Restore: func(context.Context, clusterauthority.SnapshotDomain) error { return nil },
	}); err != nil {
		a.Close()
		t.Fatal(err)
	}
	raftConfig := raft.Config{
		Directory: filepath.Join(cfg.AuthoritySourceDirectory, "raft"), ClusterID: "weighted-rollout-cluster", NodeID: "meta-a",
		Members: []raft.Member{{ID: "meta-a", Weight: 1, Priority: 100}}, ElectionTimeout: 100 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond,
	}
	if err := a.StartWeightedRaft(context.Background(), raftConfig, func(context.Context, clusterauthority.Status) error { return nil }); err != nil {
		a.Close()
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		status := a.Status()
		if status.Ready && status.Role == clusterauthority.Leader && status.Last == status.Committed && status.Committed == status.Applied {
			return a
		}
		if time.Now().After(deadline) {
			a.Close()
			t.Fatalf("weighted source did not become stable: %+v", status)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestStartedRollbackIntentBindsRealDurableFenceAndOperation(t *testing.T) {
	cfg, _, _ := newWeightedMigrationRolloutFixture(t)
	a := openStartedRollbackWeightedSource(t, cfg)
	defer a.Close()
	authorityManifest, err := clusterauthority.LoadAuthorityMigrationManifest(cfg.AuthoritySourceDirectory)
	if err != nil {
		t.Fatal(err)
	}
	nativeManifest, err := readNativeMigrationManifest(cfg.NativeManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	target, err := clusterauthority.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("9", 64)
	operation, err := a.BeginMigrationOperation(t.Context(), strings.Repeat("a", 32), token)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	state := migrationRolloutState{
		Format: migrationRolloutFormat, FormatVersion: migrationRolloutVersion, MigrationID: strings.Repeat("a", 32),
		Phase: migrationRolloutPhaseTarget, AuthorityMigrationID: authorityManifest.MigrationID,
		NativeMigrationID: nativeManifest.MigrationID, HashiCorpTargetID: target.MigrationID, HashiCorpTargetDigest: target.TargetDigest,
		Destination: cfg.Destination, StartAttempted: true,
		UpdatedAt: time.Date(2026, 12, 5, 2, 3, 4, 0, time.UTC).Format(time.RFC3339),
	}
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	intent := MigrationStartedRollbackIntent{
		MigrationID: state.MigrationID, AuthorityMigrationID: state.AuthorityMigrationID, NativeMigrationID: state.NativeMigrationID,
		Destination: state.Destination, SourceFenceSHA256: operation.FenceSHA256, OperationToken: operation.Token,
		OperationFenceSHA256: operation.FenceSHA256, TargetStateDigest: strings.Repeat("a", 64),
		AuthorityDestinationSHA256: strings.Repeat("b", 64), AuthorityQuarantineSHA256: strings.Repeat("c", 64),
	}
	r := &MigrationRollout{cfg: cfg}
	if err := r.validateStateConfig(state); err != nil {
		t.Fatalf("fixture state config: %v", err)
	}
	if err := r.PrepareStartedRollbackIntent(t.Context(), intent); err != nil {
		t.Fatalf("prepare started rollback intent: %v", err)
	}
	if err := r.PrepareStartedRollbackIntent(t.Context(), intent); err != nil {
		t.Fatalf("idempotent prepare started rollback intent: %v", err)
	}
	if err := r.BindStartedRollbackOperation(t.Context(), operation); err != nil {
		t.Fatalf("bind started rollback operation: %v", err)
	}
	current, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("state readback exists=%t err=%v", exists, err)
	}
	if current.Phase != migrationRolloutPhaseRoll || current.StartedRollbackIntent == nil || !current.StartedRollbackIntent.HoldStarted {
		t.Fatalf("durable operation binding missing: %+v", current)
	}
}

func TestObserveStartedRollbackOperationRequiresDurableEnd(t *testing.T) {
	cfg, _, _ := newWeightedMigrationRolloutFixture(t)
	a := openStartedRollbackWeightedSource(t, cfg)
	defer func() { _ = a.Close() }()
	operation, err := a.BeginMigrationOperation(t.Context(), strings.Repeat("a", 32), strings.Repeat("8", 64))
	if err != nil {
		t.Fatal(err)
	}
	if err := a.EndMigrationOperation(t.Context(), operation); err != nil {
		t.Fatal(err)
	}
	authorityManifest, err := clusterauthority.LoadAuthorityMigrationManifest(cfg.AuthoritySourceDirectory)
	if err != nil {
		t.Fatal(err)
	}
	nativeManifest, err := readNativeMigrationManifest(cfg.NativeManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	target, err := clusterauthority.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	state := migrationRolloutState{
		Format: migrationRolloutFormat, FormatVersion: migrationRolloutVersion, MigrationID: strings.Repeat("a", 32),
		Phase: migrationRolloutPhaseRoll, AuthorityMigrationID: authorityManifest.MigrationID,
		NativeMigrationID: nativeManifest.MigrationID, HashiCorpTargetID: target.MigrationID, HashiCorpTargetDigest: target.TargetDigest,
		Destination: cfg.Destination, StartAttempted: true, RollbackOriginPhase: migrationRolloutPhaseTarget,
		UpdatedAt: time.Date(2026, 12, 5, 2, 3, 4, 0, time.UTC).Format(time.RFC3339),
	}
	intent := MigrationStartedRollbackIntent{
		Format: startedRollbackIntentFormat, ProtocolVersion: startedRollbackIntentVersion, OriginPhase: migrationRolloutPhaseTarget,
		MigrationID: state.MigrationID, AuthorityMigrationID: state.AuthorityMigrationID, NativeMigrationID: state.NativeMigrationID,
		Destination: state.Destination, SourceFenceSHA256: operation.FenceSHA256, OperationToken: operation.Token,
		OperationFenceSHA256: operation.FenceSHA256, TargetStateDigest: strings.Repeat("a", 64),
		AuthorityDestinationSHA256: strings.Repeat("b", 64), AuthorityQuarantineSHA256: strings.Repeat("c", 64),
		HoldStarted: true,
	}
	state.StartedRollbackIntent = &intent
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	r := &MigrationRollout{cfg: cfg}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := r.ObserveStartedRollbackOperation(t.Context(), operation); err != nil {
		t.Fatalf("ended operation observation: %v", err)
	}
	if err := r.ObserveStartedRollbackOperation(t.Context(), operation); err != nil {
		t.Fatalf("idempotent ended operation observation: %v", err)
	}
	current, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || current.StartedRollbackIntent == nil || !current.StartedRollbackIntent.HoldEnded {
		t.Fatalf("ended hold was not persisted: exists=%t err=%v state=%+v", exists, err, current)
	}
}
