package clusterruntime

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// The source fence and canonical sidecars are real; the inherited fixture's
// native payload/seed Raft bytes remain synthetic. This tests coordinator
// staging and refusal boundaries, not Node.Start or a completed conversion.
func servingHeldRolloutFixture(t *testing.T, scope string) (syntheticFreshRolloutRoots, *MigrationRollout, migrationRolloutState) {
	t.Helper()
	f := syntheticFreshRolloutRootFixture(t)
	f.cfg.AuthorityService = scope
	if scope == "meta" {
		f.cfg.AuthQuiesceEvidencePath = ""
	} else {
		f.cfg.MetaQuiesceEvidencePath = ""
	}
	f.cfg.HashiCorpFirstStartServingHold = true
	r, err := NewMigrationRollout(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if done, err := r.Step(t.Context()); err != nil || done {
		t.Fatalf("prepare required policy: done=%t err=%v", done, err)
	}
	state, exists, err := readMigrationRolloutState(f.cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("read stage: exists=%t err=%v", exists, err)
	}
	return f, r, state
}

func TestMigrationRolloutServingHoldStagesAllMembersAndBindsResume(t *testing.T) {
	for _, scope := range []string{"meta", "auth"} {
		t.Run(scope, func(t *testing.T) {
			f, r, state := servingHeldRolloutFixture(t, scope)
			if state.FormatVersion != migrationRolloutServingHoldVersion || !state.HashiCorpFirstStartServingHold {
				t.Fatalf("lost durable serving policy: %+v", state)
			}
			if err := r.materializeHashiCorpTargetManifest(state); err != nil {
				t.Fatal(err)
			}
			first := make(map[string][]byte)
			for node, root := range f.cfg.HashiCorpAuthorityDestinationDirectories {
				hold, err := cm.LoadHashiCorpFirstStartActivationHold(root)
				if err != nil {
					t.Fatal(err)
				}
				if hold.FormatVersion != 2 || !hold.RequireServing || hold.AuthorityService != scope {
					t.Fatalf("wrong required hold for %s: %+v", node, hold)
				}
				gate, err := cm.NewHashiCorpFirstStartServingGate(root, node, scope)
				if err != nil {
					t.Fatal(err)
				}
				if err := gate.Check(t.Context()); !errors.Is(err, cm.ErrFirstStartServingHeld) {
					t.Fatalf("member %s became available without authorization: %v", node, err)
				}
				path := cm.HashiCorpFirstStartServingHoldPath(root)
				first[node], err = os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := os.Stat(cm.HashiCorpFirstStartServingAuthorizationPath(root)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("staging fabricated authorization: %v", err)
				}
			}
			retry := state
			retry.UpdatedAt = time.Now().UTC().Add(time.Minute).Format(time.RFC3339)
			var removed string
			for node, root := range f.cfg.HashiCorpAuthorityDestinationDirectories {
				removed = node
				if err := os.Remove(cm.HashiCorpFirstStartServingHoldPath(root)); err != nil {
					t.Fatal(err)
				}
				break
			}
			if err := r.materializeHashiCorpTargetManifest(retry); err != nil {
				t.Fatal(err)
			}
			for node, root := range f.cfg.HashiCorpAuthorityDestinationDirectories {
				got, err := os.ReadFile(cm.HashiCorpFirstStartServingHoldPath(root))
				if err != nil || !bytes.Equal(got, first[node]) {
					t.Fatalf("retry changed member %s (missing=%s): %v", node, removed, err)
				}
			}
			changed := f.cfg
			changed.HashiCorpFirstStartServingHold = false
			resumed, err := NewMigrationRollout(changed)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := resumed.Status(); !errors.Is(err, ErrMigrationRolloutState) {
				t.Fatalf("policy omission accepted: %v", err)
			}
			if _, err := resumed.Step(t.Context()); !errors.Is(err, ErrMigrationRolloutState) {
				t.Fatalf("policy omission reached Step: %v", err)
			}
			if err := resumed.Rollback(t.Context()); !errors.Is(err, ErrMigrationRolloutState) {
				t.Fatalf("policy omission reached Rollback: %v", err)
			}
			if _, err := os.Stat(os.Getenv("CPFS_MIGRATION_TEST_LOG")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("policy mismatch invoked external lifecycle command: %v", err)
			}
			status, exists, err := r.Status()
			if err != nil || !exists || !status.HashiCorpFirstStartServingHold {
				t.Fatalf("status lost serving policy: %+v exists=%t err=%v", status, exists, err)
			}
		})
	}
}

func TestMigrationRolloutServingHoldRejectsLegacyUpgradeAndServingClaim(t *testing.T) {
	f, r, state := servingHeldRolloutFixture(t, "meta")
	for name, alter := range map[string]func(*migrationRolloutState){
		"v5-carries-required":  func(s *migrationRolloutState) { s.FormatVersion = migrationRolloutScopedVersion },
		"v6-omits-required":    func(s *migrationRolloutState) { s.HashiCorpFirstStartServingHold = false },
		"legacy-serving-proof": func(s *migrationRolloutState) { s.Phase = migrationRolloutPhaseServe; s.StartAttempted = true },
	} {
		t.Run(name, func(t *testing.T) {
			bad := state
			alter(&bad)
			if err := validateMigrationRolloutState(bad); !errors.Is(err, ErrMigrationRolloutState) {
				t.Fatalf("invalid policy state accepted: %v", err)
			}
		})
	}
	legacy := state
	legacy.FormatVersion = migrationRolloutScopedVersion
	legacy.HashiCorpFirstStartServingHold = false
	if err := writeMigrationRolloutState(f.cfg.StatePath, legacy); err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.Status(); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("resume silently upgraded old policy: %v", err)
	}
	if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("Step silently upgraded old policy: %v", err)
	}
	// Existing canonical v5 remains readable and has no new field on the wire.
	raw, err := os.ReadFile(f.cfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte("hashicorp_first_start_serving_hold")) {
		t.Fatal("legacy canonical bytes gained serving field")
	}
	var decoded migrationRolloutState
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if err := validateMigrationRolloutState(decoded); err != nil {
		t.Fatalf("legacy state rejected: %v", err)
	}
}

func TestMigrationRolloutServingHoldRejectsStartedRollbackBeforeCommand(t *testing.T) {
	f, r, state := servingHeldRolloutFixture(t, "auth")
	state.Phase = migrationRolloutPhaseStart
	state.StartAttempted = true
	if err := writeMigrationRolloutState(f.cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	if err := r.Rollback(t.Context()); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("started held rollback accepted: %v", err)
	}
	after, _, err := readMigrationRolloutState(f.cfg.StatePath)
	if err != nil || after.Phase != state.Phase {
		t.Fatalf("refused rollback changed phase: %+v %v", after, err)
	}
	state.Phase = migrationRolloutPhaseRoll
	state.RollbackOriginPhase = migrationRolloutPhaseStart
	if err := writeMigrationRolloutState(f.cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("rollback retry escaped guard: %v", err)
	}
	if _, err := os.Stat(os.Getenv("CPFS_MIGRATION_TEST_LOG")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("refused rollback invoked external command: %v", err)
	}
	for _, root := range f.cfg.HashiCorpAuthorityDestinationDirectories {
		if _, err := os.Stat(root); err != nil {
			t.Fatal(err)
		}
	}
}

func TestMigrationRolloutServingHoldRejectsUnexpectedPrestartAuthorization(t *testing.T) {
	f, r, _ := servingHeldRolloutFixture(t, "meta")
	var root string
	for _, p := range f.cfg.HashiCorpAuthorityDestinationDirectories {
		root = p
		break
	}
	// Any authorization path, including malformed evidence, forbids this offline
	// zero-write lane. Do not trust a phase label over an operator grant.
	if err := os.WriteFile(cm.HashiCorpFirstStartServingAuthorizationPath(root), []byte(`{"unexpected":true}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := r.Rollback(t.Context()); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("prestart grant accepted for rollback: %v", err)
	}
	if _, err := os.Stat(os.Getenv("CPFS_MIGRATION_TEST_LOG")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected grant invoked external rollback: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "authority-migration.json")); err != nil {
		t.Fatal(err)
	}
}
