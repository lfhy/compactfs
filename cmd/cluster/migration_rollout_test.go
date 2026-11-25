package clusterruntime

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
)

func migrationRolloutHelperCommand() []string {
	return []string{os.Args[0], "-test.run=^TestMigrationRolloutCommandHelper$"}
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
	if phase == migrationRolloutPhaseTarget {
		version, _ := strconv.ParseUint(os.Getenv("CPFS_MIGRATION_DESTINATION_VERSION"), 10, 32)
		accepted, _ := strconv.ParseUint(os.Getenv("CPFS_MIGRATION_TEST_ACCEPTED_WRITES"), 10, 64)
		evidence := MigrationEvidenceDigests{
			MetaQuiesce: "1111111111111111111111111111111111111111111111111111111111111111",
			AuthQuiesce: "2222222222222222222222222222222222222222222222222222222222222222",
			NativeDrain: "3333333333333333333333333333333333333333333333333333333333333333",
		}
		if os.Getenv("CPFS_MIGRATION_TEST_MISSING_EVIDENCE") == "1" {
			evidence = MigrationEvidenceDigests{}
		}
		proof := MigrationTargetProof{
			Format: migrationProofFormat, FormatVersion: migrationProofVersion,
			MigrationID:          os.Getenv("CPFS_MIGRATION_ID"),
			AuthorityMigrationID: os.Getenv("CPFS_MIGRATION_AUTHORITY_ID"),
			NativeMigrationID:    os.Getenv("CPFS_MIGRATION_NATIVE_ID"),
			Destination:          clusterauthority.MigrationEngine{Engine: clusterauthority.EngineID(os.Getenv("CPFS_MIGRATION_DESTINATION_ENGINE")), Version: uint32(version)},
			AcceptedWrites:       accepted, TargetIdentity: "test-target-identity",
			Evidence: evidence,
		}
		raw, _ := json.Marshal(proof)
		_, _ = os.Stdout.Write(raw)
	}
	if phase == migrationRolloutPhaseRoll {
		version, _ := strconv.ParseUint(os.Getenv("CPFS_MIGRATION_DESTINATION_VERSION"), 10, 32)
		accepted, _ := strconv.ParseUint(os.Getenv("CPFS_MIGRATION_TEST_ROLLBACK_ACCEPTED_WRITES"), 10, 64)
		proof := MigrationRollbackProof{
			Format: migrationRollbackProofFormat, FormatVersion: migrationRollbackProofVersion,
			MigrationID:          os.Getenv("CPFS_MIGRATION_ID"),
			AuthorityMigrationID: os.Getenv("CPFS_MIGRATION_AUTHORITY_ID"),
			NativeMigrationID:    os.Getenv("CPFS_MIGRATION_NATIVE_ID"),
			Destination:          clusterauthority.MigrationEngine{Engine: clusterauthority.EngineID(os.Getenv("CPFS_MIGRATION_DESTINATION_ENGINE")), Version: uint32(version)},
			AcceptedWrites:       accepted, TargetServing: os.Getenv("CPFS_MIGRATION_TEST_ROLLBACK_SERVING") == "1", TargetIdentity: "test-target-identity",
			Evidence: MigrationEvidenceDigests{
				MetaQuiesce: "1111111111111111111111111111111111111111111111111111111111111111",
				AuthQuiesce: "2222222222222222222222222222222222222222222222222222222222222222",
				NativeDrain: "3333333333333333333333333333333333333333333333333333333333333333",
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
	logPath := filepath.Join(root, "commands.log")
	t.Setenv("CPFS_MIGRATION_TEST_HELPER", "1")
	t.Setenv("CPFS_MIGRATION_TEST_LOG", logPath)
	t.Setenv("CPFS_MIGRATION_TEST_FAIL_PHASE", "")
	t.Setenv("CPFS_MIGRATION_TEST_ACCEPTED_WRITES", "0")
	t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_ACCEPTED_WRITES", "0")
	t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_SERVING", "0")
	return MigrationRolloutConfig{
		StatePath:                filepath.Join(root, "rollout.json"),
		AuthoritySourceDirectory: authoritySource, AuthorityDestinationDirectory: authorityDestination,
		NativeManifestPath: nativeManifestPath, NativeDestinationDirectory: nativeDestination,
		AuthorityQuarantineDirectory: filepath.Join(root, "authority-quarantine"),
		NativeQuarantineDirectory:    filepath.Join(root, "native-quarantine"),
		Destination:                  authorityManifest.Destination,
		StopCommand:                  migrationRolloutHelperCommand(), FenceCommand: migrationRolloutHelperCommand(),
		StartCommand: migrationRolloutHelperCommand(), ConfirmCommand: migrationRolloutHelperCommand(),
		RollbackCommand: migrationRolloutHelperCommand(), OperationTimeout: time.Minute,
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
