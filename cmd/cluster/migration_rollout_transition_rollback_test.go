package clusterruntime

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestMigrationInitializationTransitionRollbackRejectsPartialMemberActivation(t *testing.T) {
	for _, test := range []struct {
		name  string
		roots func(syntheticFreshRolloutRoots) map[string]string
		path  func(string) string
	}{
		{
			name: "destination attempt",
			roots: func(f syntheticFreshRolloutRoots) map[string]string {
				return f.cfg.HashiCorpAuthorityDestinationDirectories
			},
			path: cm.HashiCorpFirstStartActivationAttemptPath,
		},
		{
			name: "destination release",
			roots: func(f syntheticFreshRolloutRoots) map[string]string {
				return f.cfg.HashiCorpAuthorityDestinationDirectories
			},
			path: cm.HashiCorpFirstStartActivationReleasePath,
		},
		{
			name: "destination complete",
			roots: func(f syntheticFreshRolloutRoots) map[string]string {
				return f.cfg.HashiCorpAuthorityDestinationDirectories
			},
			path: cm.HashiCorpFirstStartActivationCompletePath,
		},
		{
			name: "quarantine attempt",
			roots: func(f syntheticFreshRolloutRoots) map[string]string {
				return f.cfg.HashiCorpAuthorityQuarantineDirectories
			},
			path: cm.HashiCorpFirstStartActivationAttemptPath,
		},
		{
			name: "quarantine release",
			roots: func(f syntheticFreshRolloutRoots) map[string]string {
				return f.cfg.HashiCorpAuthorityQuarantineDirectories
			},
			path: cm.HashiCorpFirstStartActivationReleasePath,
		},
		{
			name: "quarantine complete",
			roots: func(f syntheticFreshRolloutRoots) map[string]string {
				return f.cfg.HashiCorpAuthorityQuarantineDirectories
			},
			path: cm.HashiCorpFirstStartActivationCompletePath,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := syntheticFreshRolloutRootFixture(t)
			root := filepath.Dir(f.cfg.StatePath)
			transition := &MigrationHashiCorpInitializationTransitionConfig{
				ActivationIntentPath:   filepath.Join(root, "activation-intent.json"),
				ProofPath:              filepath.Join(root, "whole-proof.json"),
				ServingReleasePlanPath: filepath.Join(root, "serving-plan.json"),
			}
			r := &MigrationRollout{cfg: f.cfg}
			r.cfg.HashiCorpInitializationTransition = transition
			state := migrationRolloutState{
				Phase:                             migrationRolloutPhaseTarget,
				HashiCorpInitializationTransition: &MigrationHashiCorpInitializationTransitionState{},
			}
			var selected string
			for _, member := range f.target.Members {
				selected = test.path(test.roots(f)[member.NodeID])
				break
			}
			if err := os.MkdirAll(filepath.Dir(selected), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(selected, []byte(`{"partial":true}`), 0600); err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(selected)
			if err != nil {
				t.Fatal(err)
			}
			if err := r.validateServingHeldRollback(state); !errors.Is(err, ErrMigrationRolloutState) {
				t.Fatalf("partial per-member activation artifact accepted: %v", err)
			}
			after, err := os.ReadFile(selected)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatalf("rollback preflight changed partial artifact: %v", err)
			}
		})
	}
}
