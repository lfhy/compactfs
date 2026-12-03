package clusterruntime

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"testing"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// This exercises the real coordinator's versioned staging/state boundary.
// Its inherited Raft/native seed bytes are synthetic, not product evidence.
func servingHistoryRolloutFixture(t *testing.T, service string) (syntheticFreshRolloutRoots, *MigrationRollout, migrationRolloutState) {
	t.Helper()
	f := syntheticFreshRolloutRootFixture(t)
	f.cfg.AuthorityService = service
	if service == "meta" {
		f.cfg.AuthQuiesceEvidencePath = ""
	} else {
		f.cfg.MetaQuiesceEvidencePath = ""
	}
	f.cfg.HashiCorpFirstStartServingHold = true
	f.cfg.HashiCorpFirstStartServingHistory = true
	r, err := NewMigrationRollout(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if done, err := r.Step(t.Context()); err != nil || done {
		t.Fatalf("prepare history policy: done=%t err=%v", done, err)
	}
	state, exists, err := readMigrationRolloutState(f.cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("read staged history state: exists=%t err=%v", exists, err)
	}
	return f, r, state
}

func TestMigrationRolloutServingHistoryStagesBeforeStartAndBindsResume(t *testing.T) {
	for _, service := range []string{"meta", "auth"} {
		t.Run(service, func(t *testing.T) {
			f, r, state := servingHistoryRolloutFixture(t, service)
			if state.FormatVersion != migrationRolloutServingHistoryVersion || !state.HashiCorpFirstStartServingHold || !state.HashiCorpFirstStartServingHistory || state.StartAttempted {
				t.Fatalf("lost explicit pre-start history policy: %+v", state)
			}
			status, exists, err := r.Status()
			if err != nil || !exists || !status.HashiCorpFirstStartServingHistory {
				t.Fatalf("status lost history policy: %+v exists=%t err=%v", status, exists, err)
			}
			if err := r.materializeHashiCorpTargetManifest(state); err != nil {
				t.Fatal(err)
			}
			original := make(map[string][]byte)
			for node, directory := range f.cfg.HashiCorpAuthorityDestinationDirectories {
				hold, err := cm.LoadHashiCorpFirstStartActivationHold(directory)
				if err != nil || hold.ServingProtocolVersion != cm.HashiCorpFirstStartServingHistoryProtocolVersion {
					t.Fatalf("member history protocol missing %s: %+v %v", node, hold, err)
				}
				history, err := cm.ReadHashiCorpFirstStartServingHistory(t.Context(), directory, node, service)
				if err != nil || history.AuthorizationAttempted || history.Granted || history.OriginSHA256 == "" || history.BootstrapSHA256 == "" {
					t.Fatalf("new held member has invalid history %s: %+v %v", node, history, err)
				}
				gate, err := cm.NewHashiCorpFirstStartServingGate(directory, node, service)
				if err != nil || !errors.Is(gate.Check(t.Context()), cm.ErrFirstStartServingHeld) {
					t.Fatalf("history staging admitted member %s: %v", node, err)
				}
				path := cm.HashiCorpFirstStartServingHistoryOriginPath(directory)
				original[path], err = os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := os.Lstat(cm.HashiCorpFirstStartServingHistoryIntentPath(directory)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("staging created authorization intent for %s: %v", node, err)
				}
			}
			if err := r.materializeHashiCorpTargetManifest(state); err != nil {
				t.Fatalf("exact staging retry: %v", err)
			}
			for path, want := range original {
				got, err := os.ReadFile(path)
				if err != nil || !bytes.Equal(got, want) {
					t.Fatalf("history origin changed on retry: %s %v", path, err)
				}
			}
			before, err := os.ReadFile(f.cfg.StatePath)
			if err != nil {
				t.Fatal(err)
			}
			other := f.cfg
			other.HashiCorpFirstStartServingHistory = false
			mismatched, err := NewMigrationRollout(other)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := mismatched.Status(); !errors.Is(err, ErrMigrationRolloutState) {
				t.Fatalf("resume downgraded durable history policy: %v", err)
			}
			if _, err := mismatched.Step(t.Context()); !errors.Is(err, ErrMigrationRolloutState) {
				t.Fatalf("step downgraded durable history policy: %v", err)
			}
			after, err := os.ReadFile(f.cfg.StatePath)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatalf("rejected resume changed durable state: %v", err)
			}
			state.Phase = migrationRolloutPhaseServe
			if err := validateMigrationRolloutState(state); !errors.Is(err, ErrMigrationRolloutState) {
				t.Fatalf("history policy inferred permission to serve: %v", err)
			}
		})
	}
}

func TestMigrationRolloutServingHistoryCannotUpgradeLegacyState(t *testing.T) {
	f, _, state := servingHeldRolloutFixture(t, "meta")
	raw, err := os.ReadFile(f.cfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(raw, &keys); err != nil {
		t.Fatal(err)
	}
	if _, added := keys["hashicorp_first_start_serving_history"]; added {
		t.Fatal("legacy v6 canonical state gained a history field")
	}
	f.cfg.HashiCorpFirstStartServingHistory = true
	r, err := NewMigrationRollout(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.Status(); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("v6 silently upgraded to history protocol: %v", err)
	}
	state.HashiCorpFirstStartServingHistory = true
	if err := validateMigrationRolloutState(state); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("v6 accepted history claim: %v", err)
	}
	state.HashiCorpFirstStartServingHistory = false
	state.FormatVersion = migrationRolloutServingHistoryVersion
	if err := validateMigrationRolloutState(state); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("v7 omitted its required history policy: %v", err)
	}
	f.cfg.HashiCorpFirstStartServingHold = false
	if _, err := NewMigrationRollout(f.cfg); !errors.Is(err, ErrMigrationRollout) {
		t.Fatalf("history enabled without serving hold: %v", err)
	}
}

func TestMigrationRolloutServingHistoryIntentBlocksOfflineRollback(t *testing.T) {
	f, r, _ := servingHistoryRolloutFixture(t, "meta")
	before, err := os.ReadFile(f.cfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	for _, directory := range f.cfg.HashiCorpAuthorityDestinationDirectories {
		// Presence alone is enough to refuse the zero-write inference; an
		// invalid or interrupted intent must not make rollback more permissive.
		if err := os.WriteFile(cm.HashiCorpFirstStartServingHistoryIntentPath(directory), []byte("interrupted-intent"), 0600); err != nil {
			t.Fatal(err)
		}
		break
	}
	if err := r.Rollback(t.Context()); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("offline rollback ignored authorization intent: %v", err)
	}
	after, err := os.ReadFile(f.cfg.StatePath)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("rejected rollback changed durable state: %v", err)
	}
}
