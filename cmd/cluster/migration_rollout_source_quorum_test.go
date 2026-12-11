package clusterruntime

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
)

// TestMigrationRolloutSourceQuorumPreflightGuardsFirstStop proves that the
// process-local source check runs before the coordinator creates state or
// invokes StopCommand. A no-go is fail-closed and does not become a durable
// transition; once the check passes, the real external command log must show
// exactly one stop.
func TestMigrationRolloutSourceQuorumPreflightGuardsFirstStop(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	var calls atomic.Int64
	var fail atomic.Bool
	var observedCluster string
	cfg.SourceQuorumPreflight = func(_ context.Context, manifest clusterauthority.AuthorityMigrationManifest) error {
		calls.Add(1)
		observedCluster = manifest.Source.ClusterID
		if fail.Load() {
			return errors.New("source majority unavailable")
		}
		return nil
	}
	rollout, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	logPath := os.Getenv("CPFS_MIGRATION_TEST_LOG")
	readLog := func() string {
		raw, err := os.ReadFile(logPath)
		if errors.Is(err, os.ErrNotExist) {
			return ""
		}
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}

	fail.Store(true)
	if _, err := rollout.Preflight(t.Context()); err == nil || !strings.Contains(err.Error(), "source Authority quorum preflight") {
		t.Fatalf("initial source no-go preflight err=%v", err)
	}
	if _, err := rollout.Step(t.Context()); err == nil || !strings.Contains(err.Error(), "source majority unavailable") {
		t.Fatalf("initial source no-go step err=%v", err)
	}
	if _, err := os.Stat(cfg.StatePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("source no-go created rollout state: %v", err)
	}
	if got := readLog(); got != "" {
		t.Fatalf("source no-go invoked an external command: %q", got)
	}
	if observedCluster != "rollout-cluster" {
		t.Fatalf("source callback cluster=%q, want rollout-cluster", observedCluster)
	}

	fail.Store(false)
	if done, err := rollout.Step(t.Context()); err != nil || done {
		t.Fatalf("establish prepared state: done=%t err=%v", done, err)
	}
	status, exists, err := rollout.Status()
	if err != nil || !exists || status.Phase != migrationRolloutPhaseReady {
		t.Fatalf("prepared status=%+v exists=%t err=%v", status, exists, err)
	}
	if got := readLog(); got != "" {
		t.Fatalf("prepared state invoked an external command: %q", got)
	}

	fail.Store(true)
	if _, err := rollout.Preflight(t.Context()); err == nil {
		t.Fatal("prepared source no-go preflight was accepted")
	}
	if _, err := rollout.Step(t.Context()); err == nil {
		t.Fatal("prepared source no-go step was accepted")
	}
	status, exists, err = rollout.Status()
	if err != nil || !exists || status.Phase != migrationRolloutPhaseReady {
		t.Fatalf("failed source gate advanced status=%+v exists=%t err=%v", status, exists, err)
	}
	if got := readLog(); got != "" {
		t.Fatalf("failed prepared source gate invoked an external command: %q", got)
	}

	fail.Store(false)
	if done, err := rollout.Step(t.Context()); err != nil || done {
		t.Fatalf("execute guarded stop: done=%t err=%v", done, err)
	}
	status, exists, err = rollout.Status()
	if err != nil || !exists || status.Phase != migrationRolloutPhaseFence {
		t.Fatalf("guarded stop status=%+v exists=%t err=%v", status, exists, err)
	}
	if got := readLog(); got != migrationRolloutPhaseStop+"\n" {
		t.Fatalf("guarded stop command log=%q, want one stopping phase", got)
	}
}

// TestMigrationRolloutProductionSourceQuorumPreflightCannotBeOmitted keeps
// the live source check fail-closed for programmatic callers as well as the
// product CLI. Non-production rehearsals retain the existing opt-in behavior.
func TestMigrationRolloutProductionSourceQuorumPreflightCannotBeOmitted(t *testing.T) {
	rollout := &MigrationRollout{cfg: MigrationRolloutConfig{HashiCorpTargetProductionPreflight: true}}
	err := rollout.validateSourceQuorumPreflight(t.Context(), clusterauthority.AuthorityMigrationManifest{})
	if !errors.Is(err, ErrMigrationRollout) || !strings.Contains(err.Error(), "source quorum preflight is not configured") {
		t.Fatalf("production source gate without callback err=%v", err)
	}
	rehearsal := &MigrationRollout{}
	if err := rehearsal.validateSourceQuorumPreflight(t.Context(), clusterauthority.AuthorityMigrationManifest{}); err != nil {
		t.Fatalf("non-production source gate without callback: %v", err)
	}
}
