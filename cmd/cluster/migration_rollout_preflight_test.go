package clusterruntime

import (
	"bytes"
	"errors"
	"os"
	"testing"
)

func TestMigrationRolloutPreflightDoesNotWriteStateAndReportsFirstStep(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	rollout, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	before, err := rollout.Preflight(t.Context())
	if err != nil {
		t.Fatalf("initial preflight: %v", err)
	}
	if before.StateExists || before.NextAction != "step" || before.Status != nil || before.RollbackAllowed ||
		before.RollbackReason == "" || before.Format != MigrationRolloutPreflightFormat ||
		before.FormatVersion != MigrationRolloutPreflightVersion {
		t.Fatalf("unexpected initial preflight: %+v", before)
	}
	if _, err := os.Stat(cfg.StatePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("preflight wrote rollout state: %v", err)
	}

	if done, err := rollout.Step(t.Context()); err != nil || done {
		t.Fatalf("establish rollout identity: done=%t err=%v", done, err)
	}
	stateBefore, err := os.ReadFile(cfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	after, err := rollout.Preflight(t.Context())
	if err != nil {
		t.Fatalf("prepared preflight: %v", err)
	}
	if !after.StateExists || after.Phase != migrationRolloutPhaseReady || after.NextAction != "step" ||
		after.Status == nil || after.Status.MigrationID == "" || !after.RollbackAllowed || after.RollbackReason != "" {
		t.Fatalf("unexpected prepared preflight: %+v", after)
	}
	stateAfter, err := os.ReadFile(cfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stateBefore, stateAfter) {
		t.Fatal("preflight changed durable rollout state")
	}
}

func TestMigrationRolloutPreflightFailsClosedOnStateDriftWithoutWriting(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	rollout, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if done, err := rollout.Step(t.Context()); err != nil || done {
		t.Fatalf("establish rollout identity: done=%t err=%v", done, err)
	}
	stateBefore, err := os.ReadFile(cfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	targetPath := cfg.HashiCorpTargetManifestPath
	if err := os.Remove(targetPath); err != nil {
		t.Fatal(err)
	}
	if _, err := rollout.Preflight(t.Context()); err == nil {
		t.Fatal("preflight accepted a missing HashiCorp target manifest")
	}
	stateAfter, err := os.ReadFile(cfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stateBefore, stateAfter) {
		t.Fatal("failed preflight changed durable rollout state")
	}
}

func TestMigrationRolloutPreflightNextActionMatrix(t *testing.T) {
	for _, test := range []struct {
		phase string
		want  string
	}{
		{migrationRolloutPhaseReady, "step"},
		{migrationRolloutPhaseStop, "step"},
		{migrationRolloutPhaseFence, "step"},
		{migrationRolloutPhaseStart, "step"},
		{migrationRolloutPhaseTarget, "step"},
		{migrationRolloutPhaseReleasePending, "step"},
		{migrationRolloutPhaseRoll, "rollback"},
		{migrationRolloutPhaseServe, "none"},
		{migrationRolloutPhaseClosed, "none"},
	} {
		got, err := migrationRolloutPreflightNextAction(test.phase)
		if err != nil || got != test.want {
			t.Fatalf("phase %q next action=%q err=%v, want %q", test.phase, got, err, test.want)
		}
	}
	if _, err := migrationRolloutPreflightNextAction("unknown"); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("unknown phase error=%v", err)
	}
}
