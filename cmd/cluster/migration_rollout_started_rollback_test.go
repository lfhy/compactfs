package clusterruntime

import (
	"bytes"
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

func startedRollbackOwnerProof(intent MigrationStartedRollbackIntent) MigrationStartedRollbackProof {
	return MigrationStartedRollbackProof{
		Format: startedRollbackProofFormat, FormatVersion: startedRollbackProofVersion, Kind: startedRollbackProofOwner,
		MigrationID: intent.MigrationID, AuthorityMigrationID: intent.AuthorityMigrationID, NativeMigrationID: intent.NativeMigrationID,
		Destination: intent.Destination, OperationToken: intent.OperationToken,
		SourceFenceSHA256: intent.SourceFenceSHA256, OperationFenceSHA256: intent.OperationFenceSHA256,
		Owner: &MigrationStartedRollbackOwner{
			AuthorityService: "meta", OwnerIdentity: "meta-a", OwnerIncarnation: "inc-1",
			Drained: true, AcceptedWrites: 0, Serving: false, QuiesceEvidenceSHA256: strings.Repeat("1", 64),
		},
	}
}

func startedRollbackCheckpoint(intent MigrationStartedRollbackIntent, stage, kind, proofSHA string, completed ...string) MigrationStartedRollbackCheckpoint {
	return MigrationStartedRollbackCheckpoint{
		Format: startedRollbackCheckpointFormat, FormatVersion: startedRollbackCheckpointVersion, Stage: stage,
		MigrationID: intent.MigrationID, AuthorityMigrationID: intent.AuthorityMigrationID, NativeMigrationID: intent.NativeMigrationID,
		Destination: intent.Destination, OperationToken: intent.OperationToken,
		SourceFenceSHA256: intent.SourceFenceSHA256, OperationFenceSHA256: intent.OperationFenceSHA256,
		ProofKind: kind, ProofSHA256: proofSHA, CompletedMemberIDs: completed,
	}
}

func TestStartedRollbackProofCodecIsCanonicalAndStrict(t *testing.T) {
	_, intent := startedRollbackTestState()
	proof := startedRollbackOwnerProof(intent)
	raw, err := EncodeMigrationStartedRollbackProof(proof)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeMigrationStartedRollbackProof(raw)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Owner == nil || *decoded.Owner != *proof.Owner {
		t.Fatalf("proof round trip changed owner: %+v", decoded.Owner)
	}
	digest, err := MigrationStartedRollbackProofSHA256(proof)
	if err != nil || len(digest) != 64 {
		t.Fatalf("proof digest=%q err=%v", digest, err)
	}
	for name, candidate := range map[string][]byte{
		"unknown":   bytes.Replace(raw, []byte(`"kind":"owner_drain"`), []byte(`"kind":"owner_drain","unknown":1`), 1),
		"duplicate": bytes.Replace(raw, []byte(`"kind":"owner_drain"`), []byte(`"kind":"kind","kind":"owner_drain"`), 1),
		"trailing":  append(append([]byte(nil), raw...), []byte(" ")...),
		"spacing":   append([]byte(" "), raw...),
	} {
		if _, err := DecodeMigrationStartedRollbackProof(candidate); err == nil {
			t.Fatalf("%s malformed proof accepted", name)
		}
	}
	bad := proof
	bad.Owner = &MigrationStartedRollbackOwner{AuthorityService: "meta", OwnerIdentity: "meta-a", OwnerIncarnation: "inc-1", Drained: true, Serving: false, QuiesceEvidenceSHA256: strings.Repeat("1", 64)}
	bad.Owner.AcceptedWrites = 1
	if _, err := EncodeMigrationStartedRollbackProof(bad); err == nil {
		t.Fatal("owner proof with accepted writes was accepted")
	}
	bad = proof
	bad.OperationFenceSHA256 = strings.Repeat("2", 64)
	if _, err := EncodeMigrationStartedRollbackProof(bad); err == nil {
		t.Fatal("proof with split fence digests was accepted")
	}
	target := proof
	target.Kind = startedRollbackProofTarget
	target.Owner = nil
	memberSetDigest, err := MigrationStartedRollbackMemberSetSHA256([]string{"member-a"})
	if err != nil {
		t.Fatal(err)
	}
	target.Target = &MigrationStartedRollbackTarget{
		TargetIdentity: "target-a", MemberSetSHA256: memberSetDigest, Stopped: true,
		PreStopFrontierSHA256: strings.Repeat("3", 64), PostStopInventorySHA256: strings.Repeat("4", 64),
		DestinationMapSHA256: intent.AuthorityDestinationSHA256, QuarantineMapSHA256: intent.AuthorityQuarantineSHA256,
		Members: []MigrationStartedRollbackMemberProof{{
			MemberID: "member-a", Identity: "member-a-inc", Stopped: true, ExitEvidenceSHA256: strings.Repeat("5", 64),
		}},
	}
	if _, err := EncodeMigrationStartedRollbackProof(target); err != nil {
		t.Fatalf("target proof encode: %v", err)
	}
	for name, mutate := range map[string]func(*MigrationStartedRollbackProof){
		"target serving": func(p *MigrationStartedRollbackProof) { p.Target.Serving = true },
		"member serving": func(p *MigrationStartedRollbackProof) { p.Target.Members[0].Serving = true },
		"member duplicate": func(p *MigrationStartedRollbackProof) {
			p.Target.Members = append(p.Target.Members, p.Target.Members[0])
		},
	} {
		candidate := target
		memberCopy := append([]MigrationStartedRollbackMemberProof(nil), target.Target.Members...)
		targetCopy := *target.Target
		targetCopy.Members = memberCopy
		candidate.Target = &targetCopy
		mutate(&candidate)
		if _, err := EncodeMigrationStartedRollbackProof(candidate); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
}

func TestStartedRollbackCheckpointCodecRejectsRegressionsAndMalformedMembers(t *testing.T) {
	_, intent := startedRollbackTestState()
	prepared := startedRollbackCheckpoint(intent, startedRollbackStagePrepared, "", "")
	raw, err := EncodeMigrationStartedRollbackCheckpoint(prepared)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeMigrationStartedRollbackCheckpoint(raw); err != nil {
		t.Fatal(err)
	}
	owner := startedRollbackCheckpoint(intent, startedRollbackStageOwnerDrained, startedRollbackProofOwner, strings.Repeat("2", 64))
	if _, err := EncodeMigrationStartedRollbackCheckpoint(owner); err != nil {
		t.Fatal(err)
	}
	for name, candidate := range map[string]MigrationStartedRollbackCheckpoint{
		"prepared proof":   startedRollbackCheckpoint(intent, startedRollbackStagePrepared, startedRollbackProofOwner, strings.Repeat("2", 64)),
		"owner target":     startedRollbackCheckpoint(intent, startedRollbackStageOwnerDrained, startedRollbackProofTarget, strings.Repeat("2", 64)),
		"unsorted members": startedRollbackCheckpoint(intent, startedRollbackStageQuarantine, startedRollbackProofTarget, strings.Repeat("2", 64), "member-b", "member-a"),
	} {
		if _, err := EncodeMigrationStartedRollbackCheckpoint(candidate); err == nil {
			t.Fatalf("malformed %s checkpoint accepted", name)
		}
	}
}

func TestStartedRollbackCheckpointRequiresBoundOperation(t *testing.T) {
	state, intent := startedRollbackTestState()
	state.StartedRollbackIntent = &intent
	checkpoint := startedRollbackCheckpoint(intent, startedRollbackStageOwnerDrained, startedRollbackProofOwner, strings.Repeat("2", 64))
	if err := validateStartedRollbackCheckpointBinding(state, checkpoint); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("unbound owner checkpoint err=%v", err)
	}
	intent.HoldStarted = true
	state.StartedRollbackIntent = &intent
	if err := validateStartedRollbackCheckpointBinding(state, checkpoint); err != nil {
		t.Fatalf("bound owner checkpoint: %v", err)
	}
}

const startedRollbackTestStableDigest = "2222222222222222222222222222222222222222222222222222222222222222"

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
		TargetStableStateDigest:    startedRollbackTestStableDigest,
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
	beginFence, beginFenceOK := a.MigrationFence()
	if !beginFenceOK {
		t.Fatal("live begin fence missing")
	}
	liveBegin := clusterauthority.MigrationAdminResult{Status: a.Status(), Fence: &beginFence, Operation: &operation}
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
		OperationFenceSHA256: operation.FenceSHA256, TargetStateDigest: strings.Repeat("a", 64), TargetStableStateDigest: startedRollbackTestStableDigest,
		AuthorityDestinationSHA256: strings.Repeat("b", 64), AuthorityQuarantineSHA256: strings.Repeat("c", 64),
	}
	r := &MigrationRollout{cfg: cfg}
	if err := r.validateStateConfig(state); err != nil {
		t.Fatalf("fixture state config: %v", err)
	}
	if err := r.PrepareStartedRollbackIntentResult(t.Context(), intent, liveBegin); err != nil {
		t.Fatalf("prepare started rollback intent from live begin: %v", err)
	}
	checkpointPath := filepath.Join(filepath.Dir(cfg.StatePath), "started-rollback.checkpoint.json")
	preparedCheckpoint := startedRollbackCheckpoint(intent, startedRollbackStagePrepared, "", "")
	if err := r.AdvanceStartedRollbackCheckpointResult(t.Context(), checkpointPath, preparedCheckpoint, liveBegin); err != nil {
		t.Fatalf("persist prepared checkpoint: %v", err)
	}
	if err := r.PrepareStartedRollbackIntent(t.Context(), intent); err != nil {
		t.Fatalf("idempotent prepare started rollback intent: %v", err)
	}
	if err := r.BindStartedRollbackOperationResult(t.Context(), liveBegin); err != nil {
		t.Fatalf("live begin response bind: %v", err)
	}
	current, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("state readback exists=%t err=%v", exists, err)
	}
	if current.Phase != migrationRolloutPhaseRoll || current.StartedRollbackIntent == nil || !current.StartedRollbackIntent.HoldStarted {
		t.Fatalf("durable operation binding missing: %+v", current)
	}
	proof := startedRollbackOwnerProof(*current.StartedRollbackIntent)
	proofDigest, err := r.ValidateStartedRollbackProofResult(t.Context(), proof, liveBegin)
	if err != nil {
		t.Fatalf("real durable owner proof validation: %v", err)
	}
	if len(proofDigest) != 64 {
		t.Fatalf("owner proof digest=%q", proofDigest)
	}
	ownerCheckpoint := startedRollbackCheckpoint(*current.StartedRollbackIntent, startedRollbackStageOwnerDrained, startedRollbackProofOwner, proofDigest)
	if err := r.AdvanceStartedRollbackCheckpointResult(t.Context(), checkpointPath, ownerCheckpoint, liveBegin); err != nil {
		t.Fatalf("persist owner checkpoint: %v", err)
	}
	targetProof := startedRollbackOwnerProof(*current.StartedRollbackIntent)
	targetProof.Kind, targetProof.Owner = startedRollbackProofTarget, nil
	memberSetDigest, err := MigrationStartedRollbackMemberSetSHA256([]string{"member-a"})
	if err != nil {
		t.Fatal(err)
	}
	targetProof.Target = &MigrationStartedRollbackTarget{
		TargetIdentity: "target-a", MemberSetSHA256: memberSetDigest, Stopped: true,
		PreStopFrontierSHA256: strings.Repeat("3", 64), PostStopInventorySHA256: strings.Repeat("4", 64),
		DestinationMapSHA256: current.StartedRollbackIntent.AuthorityDestinationSHA256,
		QuarantineMapSHA256:  current.StartedRollbackIntent.AuthorityQuarantineSHA256,
		Members:              []MigrationStartedRollbackMemberProof{{MemberID: "member-a", Identity: "member-a-inc", Stopped: true, ExitEvidenceSHA256: strings.Repeat("5", 64)}},
	}
	targetDigest, err := r.ValidateStartedRollbackProofResult(t.Context(), targetProof, liveBegin)
	if err != nil {
		t.Fatalf("target proof validation: %v", err)
	}
	if err := r.AdvanceStartedRollbackCheckpointResult(t.Context(), checkpointPath, startedRollbackCheckpoint(*current.StartedRollbackIntent, startedRollbackStageTargetStopped, startedRollbackProofTarget, targetDigest), liveBegin); err != nil {
		t.Fatalf("persist target checkpoint: %v", err)
	}
	if err := r.AdvanceStartedRollbackCheckpointResult(t.Context(), checkpointPath, startedRollbackCheckpoint(*current.StartedRollbackIntent, startedRollbackStageQuarantine, startedRollbackProofTarget, targetDigest, "member-a"), liveBegin); err != nil {
		t.Fatalf("persist partial quarantine checkpoint: %v", err)
	}
	if err := r.AdvanceStartedRollbackCheckpointResult(t.Context(), checkpointPath, startedRollbackCheckpoint(*current.StartedRollbackIntent, startedRollbackStageQuarantine, startedRollbackProofTarget, targetDigest, "member-a", "member-b"), liveBegin); err != nil {
		t.Fatalf("extend partial quarantine checkpoint: %v", err)
	}
	if err := r.AdvanceStartedRollbackCheckpoint(t.Context(), checkpointPath, ownerCheckpoint); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("checkpoint stage regression err=%v", err)
	}
	proofPath := filepath.Join(t.TempDir(), "started-proof.json")
	proofRaw, err := EncodeMigrationStartedRollbackProof(proof)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(proofPath, proofRaw, 0600); err != nil {
		t.Fatal(err)
	}
	fileDigest, err := r.ValidateStartedRollbackProofFile(t.Context(), proofPath)
	if err != nil || fileDigest != proofDigest {
		t.Fatalf("proof file validation digest=%q err=%v want=%q", fileDigest, err, proofDigest)
	}
	symlinkPath := filepath.Join(t.TempDir(), "proof-link.json")
	if err := os.Symlink(proofPath, symlinkPath); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadMigrationStartedRollbackProof(symlinkPath); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("symlink proof accepted: %v", err)
	}
	proof.Owner.Drained = false
	if _, err := r.ValidateStartedRollbackProof(t.Context(), proof); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("undrained owner proof err=%v", err)
	}
	endedFence := beginFence
	endedFence.OperationToken = ""
	liveEnd := clusterauthority.MigrationAdminResult{Fence: &endedFence}
	if err := r.ObserveStartedRollbackOperationResult(t.Context(), operation, liveEnd); err != nil {
		t.Fatalf("live end response observe: %v", err)
	}
	endedState, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || endedState.StartedRollbackIntent == nil || !endedState.StartedRollbackIntent.HoldEnded {
		t.Fatalf("live response did not persist ended hold: exists=%t err=%v state=%+v", exists, err, endedState)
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
	endedFence, endedFenceOK := a.MigrationFence()
	if !endedFenceOK || endedFence.OperationToken != "" {
		t.Fatalf("live ended fence=%+v ok=%t", endedFence, endedFenceOK)
	}
	liveEnd := clusterauthority.MigrationAdminResult{Fence: &endedFence}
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
		OperationFenceSHA256: operation.FenceSHA256, TargetStateDigest: strings.Repeat("a", 64), TargetStableStateDigest: startedRollbackTestStableDigest,
		AuthorityDestinationSHA256: strings.Repeat("b", 64), AuthorityQuarantineSHA256: strings.Repeat("c", 64),
		HoldStarted: true,
	}
	state.StartedRollbackIntent = &intent
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	r := &MigrationRollout{cfg: cfg}
	checkpointPath := filepath.Join(filepath.Dir(cfg.StatePath), "started-rollback.checkpoint.json")
	if err := writeMigrationStartedRollbackCheckpoint(checkpointPath, startedRollbackCheckpoint(intent, startedRollbackStageQuarantine, startedRollbackProofTarget, strings.Repeat("2", 64), "member-a")); err != nil {
		t.Fatal(err)
	}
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
	if err := r.AdvanceStartedRollbackCheckpointEndResult(t.Context(), checkpointPath, startedRollbackCheckpoint(*current.StartedRollbackIntent, startedRollbackStageHoldEnded, startedRollbackProofTarget, strings.Repeat("2", 64), "member-a"), operation, liveEnd); err != nil {
		t.Fatalf("persist ended checkpoint: %v", err)
	}
	if err := r.AdvanceStartedRollbackCheckpointEndResult(t.Context(), checkpointPath, startedRollbackCheckpoint(*current.StartedRollbackIntent, startedRollbackStageClosed, startedRollbackProofTarget, strings.Repeat("2", 64), "member-a"), operation, liveEnd); err != nil {
		t.Fatalf("persist closed checkpoint: %v", err)
	}
	closedCheckpoint, err := LoadMigrationStartedRollbackCheckpoint(checkpointPath)
	if err != nil || closedCheckpoint.Stage != startedRollbackStageClosed {
		t.Fatalf("closed checkpoint stage=%q err=%v", closedCheckpoint.Stage, err)
	}
}
