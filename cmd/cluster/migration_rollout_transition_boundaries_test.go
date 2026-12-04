package clusterruntime

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
)

// These are local schema/configuration refusal tests. The inherited target
// bytes and proof digests are explicit fixtures, not runtime attestation.
// Separate actual Meta/Auth process tests exercise the authenticated Step lane.
func initializationTransitionBoundaryState(t *testing.T, service, phase string) migrationRolloutState {
	t.Helper()
	_, _, state := servingHistoryRolloutFixture(t, service)
	state.FormatVersion = migrationRolloutInitializationTransitionVersion
	state.HashiCorpInitializationTransition = &MigrationHashiCorpInitializationTransitionState{ConfigSHA256: strings.Repeat("1", 64)}
	state.Phase = phase
	if phase == migrationRolloutPhaseReady {
		return state
	}
	state.StartAttempted = true
	evidence := MigrationEvidenceDigests{NativeDrain: strings.Repeat("2", 64)}
	if service == "meta" {
		evidence.MetaQuiesce = strings.Repeat("3", 64)
	} else {
		evidence.AuthQuiesce = strings.Repeat("3", 64)
	}
	state.HashiCorpInitializationTransition.Evidence = &evidence
	state.HashiCorpInitializationTransition.ActivationIntentSHA256 = strings.Repeat("4", 64)
	state.HashiCorpInitializationTransition.ActivationReleased = true
	if phase == migrationRolloutPhaseTarget {
		return state
	}
	state.HashiCorpInitializationTransition.ProofSHA256 = strings.Repeat("5", 64)
	state.HashiCorpInitializationTransition.ServingReleasePlanSHA256 = strings.Repeat("6", 64)
	state.HashiCorpInitializationTransition.AuthorizedAt = time.Date(2026, 12, 4, 21, 0, 0, 0, time.UTC).Format(time.RFC3339)
	state.HashiCorpInitializationTransition.CompletionNodeID = "schema-fixture-member"
	return state
}

func initializationTransitionBoundaryClone(t *testing.T, state migrationRolloutState) migrationRolloutState {
	t.Helper()
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	var cloned migrationRolloutState
	if err := json.Unmarshal(raw, &cloned); err != nil {
		t.Fatal(err)
	}
	return cloned
}

func TestMigrationInitializationTransitionSchemaBoundaries(t *testing.T) {
	for _, service := range []string{"meta", "auth"} {
		t.Run(service, func(t *testing.T) {
			for _, phase := range []string{migrationRolloutPhaseReady, migrationRolloutPhaseTarget, migrationRolloutPhaseReleasePending} {
				state := initializationTransitionBoundaryState(t, service, phase)
				if err := validateMigrationRolloutState(state); err != nil {
					t.Fatalf("valid local schema phase=%s: %v", phase, err)
				}
			}
			base := initializationTransitionBoundaryState(t, service, migrationRolloutPhaseReleasePending)
			for _, stage := range []string{"nil-transition", "old-version", "hold", "history", "start", "config-sha", "intent-sha", "proof-sha", "plan-sha", "evidence", "unused-service", "activation-not-released", "completion-node", "authorized-at", "pending-with-serving-proof"} {
				t.Run(stage, func(t *testing.T) {
					state := initializationTransitionBoundaryClone(t, base)
					tr := state.HashiCorpInitializationTransition
					switch stage {
					case "nil-transition":
						state.HashiCorpInitializationTransition = nil
					case "old-version":
						state.FormatVersion = migrationRolloutServingHistoryVersion
					case "hold":
						state.HashiCorpFirstStartServingHold = false
					case "history":
						state.HashiCorpFirstStartServingHistory = false
					case "start":
						state.StartAttempted = false
					case "config-sha":
						tr.ConfigSHA256 = strings.Repeat("A", 64)
					case "intent-sha":
						tr.ActivationIntentSHA256 = ""
					case "proof-sha":
						tr.ProofSHA256 = ""
					case "plan-sha":
						tr.ServingReleasePlanSHA256 = ""
					case "evidence":
						tr.Evidence = nil
					case "unused-service":
						if service == "meta" {
							tr.Evidence.AuthQuiesce = strings.Repeat("7", 64)
						} else {
							tr.Evidence.MetaQuiesce = strings.Repeat("7", 64)
						}
					case "activation-not-released":
						tr.ActivationReleased = false
					case "completion-node":
						tr.CompletionNodeID = ""
					case "authorized-at":
						tr.AuthorizedAt = "2026-12-04T21:00:00+00:00"
					case "pending-with-serving-proof":
						state.Proof = MigrationTargetProof{FormatVersion: 5}
					}
					if err := validateMigrationRolloutState(state); !errors.Is(err, ErrMigrationRolloutState) {
						t.Fatalf("invalid pending schema accepted: %v", err)
					}
				})
			}
		})
	}
}

func TestMigrationInitializationTransitionLegacyCannotCarryNewEvidence(t *testing.T) {
	for _, service := range []string{"meta", "auth"} {
		t.Run(service, func(t *testing.T) {
			f, r, state := servingHistoryRolloutFixture(t, service)
			before, err := os.ReadFile(f.cfg.StatePath)
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Contains(before, []byte("hashicorp_initialization_transition")) {
				t.Fatal("legacy canonical state contains new lane")
			}
			if err := r.validateStateConfig(state); err != nil {
				t.Fatal(err)
			}
			if err := writeMigrationRolloutState(f.cfg.StatePath, state); err != nil {
				t.Fatal(err)
			}
			after, err := os.ReadFile(f.cfg.StatePath)
			if err != nil {
				t.Fatal(err)
			}
			var retried migrationRolloutState
			if err := json.Unmarshal(after, &retried); err != nil {
				t.Fatal(err)
			}
			if retried.FormatVersion != migrationRolloutServingHistoryVersion || retried.HashiCorpInitializationTransition != nil {
				t.Fatal("legacy write upgraded into state8")
			}
			state.HashiCorpInitializationTransition = &MigrationHashiCorpInitializationTransitionState{ConfigSHA256: strings.Repeat("1", 64)}
			if err := validateMigrationRolloutState(state); !errors.Is(err, ErrMigrationRolloutState) {
				t.Fatalf("legacy state adopted transition metadata: %v", err)
			}
			if !bytes.Equal(after, mustReadMigrationTransitionBoundary(t, f.cfg.StatePath)) {
				t.Fatal("schema refusal changed state")
			}
		})
	}
}

func mustReadMigrationTransitionBoundary(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestMigrationInitializationTransitionConfigRefusalsBeforeState(t *testing.T) {
	for _, stage := range []string{"hold", "history", "scope", "no-rpc-secret", "short-rpc-secret", "negative-handshake", "negative-write", "negative-ping", "inflight-limit", "queue-limit", "wrong-control-identity", "wrong-cluster", "missing-member", "unknown-member", "duplicate-endpoint", "raft-address", "control-path", "empty-query", "opaque-endpoint", "source-output-overlap", "source-equals-runtime", "missing-root-member", "unknown-state-member", "wrong-state-root", "runtime-output-overlap", "state-output-overlap", "plan-complete-output-overlap", "symlink-parent", "unbound-source-artifact"} {
		t.Run(stage, func(t *testing.T) {
			f := syntheticFreshRolloutRootFixture(t)
			f.cfg.AuthorityService = "meta"
			f.cfg.AuthQuiesceEvidencePath = ""
			f.cfg.HashiCorpFirstStartServingHold = true
			f.cfg.HashiCorpFirstStartServingHistory = true
			root := filepath.Dir(f.cfg.StatePath)
			image := filepath.Join(root, "unqualified-source-image")
			if err := os.Mkdir(image, 0700); err != nil {
				t.Fatal(err)
			}
			tr := &MigrationHashiCorpInitializationTransitionConfig{SourceImageDirectory: image, ActivationIntentPath: filepath.Join(root, "activation-intent.json"), ProofPath: filepath.Join(root, "whole-proof.json"), ServingReleasePlanPath: filepath.Join(root, "serving-plan.json"), Endpoints: map[string]string{}, RPC: cluster.RPCClientConfig{ClusterID: f.target.ClusterID, NodeID: "meta", AccessKeyID: "local-config-fixture", SecretAccessKey: strings.Repeat("s", 32)}}
			for i, m := range f.target.Members {
				tr.Endpoints[m.NodeID] = "http://127.0.0.1:" + []string{"41001", "41002", "41003"}[i]
			}
			f.cfg.HashiCorpInitializationTransition = tr
			first := f.target.Members[0].NodeID
			switch stage {
			case "hold":
				f.cfg.HashiCorpFirstStartServingHold = false
			case "history":
				f.cfg.HashiCorpFirstStartServingHistory = false
			case "scope":
				f.cfg.AuthorityService = ""
			case "no-rpc-secret":
				tr.RPC.SecretAccessKey = ""
			case "short-rpc-secret":
				tr.RPC.SecretAccessKey = "short"
			case "negative-handshake":
				tr.RPC.HandshakeTimeout = -time.Second
			case "negative-write":
				tr.RPC.WriteTimeout = -time.Second
			case "negative-ping":
				tr.RPC.PingInterval = -time.Second
			case "inflight-limit":
				tr.RPC.MaxInflight = 4097
			case "queue-limit":
				tr.RPC.WriteQueue = 4097
			case "wrong-control-identity":
				tr.RPC.NodeID = first
			case "wrong-cluster":
				tr.RPC.ClusterID = "foreign-cluster"
			case "missing-member":
				delete(tr.Endpoints, first)
			case "unknown-member":
				tr.Endpoints["foreign-member"] = "http://127.0.0.1:41004"
			case "duplicate-endpoint":
				tr.Endpoints[f.target.Members[1].NodeID] = tr.Endpoints[first]
			case "raft-address":
				tr.Endpoints[first] = "127.0.0.1:41001"
			case "control-path":
				tr.Endpoints[first] += "/v1/control"
			case "empty-query":
				tr.Endpoints[first] += "?"
			case "opaque-endpoint":
				tr.Endpoints[first] = "http:127.0.0.1:41001"
			case "source-output-overlap":
				tr.ProofPath = filepath.Join(image, "unexpected-proof.json")
			case "source-equals-runtime":
				tr.SourceImageDirectory = f.cfg.HashiCorpAuthorityDestinationDirectories[first]
			case "missing-root-member":
				delete(f.cfg.HashiCorpAuthorityDestinationDirectories, first)
			case "unknown-state-member":
				f.cfg.HashiCorpTargetStateDirectories["foreign-member"] = filepath.Join(root, "foreign-runtime", "hashicorp")
			case "wrong-state-root":
				f.cfg.HashiCorpTargetStateDirectories[first] = filepath.Join(root, "wrong-state", "hashicorp")
			case "runtime-output-overlap":
				tr.ProofPath = filepath.Join(f.cfg.HashiCorpAuthorityDestinationDirectories[first], "unexpected-proof.json")
			case "state-output-overlap":
				tr.ProofPath = f.cfg.StatePath
			case "plan-complete-output-overlap":
				tr.ProofPath = tr.ServingReleasePlanPath + ".complete"
			case "symlink-parent":
				link := filepath.Join(t.TempDir(), "linked-parent")
				if err := os.Symlink(root, link); err != nil {
					t.Fatal(err)
				}
				tr.ProofPath = filepath.Join(link, "unexpected-proof.json")
			case "unbound-source-artifact":
				// No real CPFSAIM1 artifact exists: this synthetic fixture must
				// never qualify a new state8 source or trigger lifecycle commands.
			}
			_, err := NewMigrationRollout(f.cfg)
			if err == nil {
				t.Fatal("invalid/unqualified source configuration created coordinator")
			}
			if stage != "unbound-source-artifact" && strings.Contains(err.Error(), filepath.Join(image, "authority-snapshot-image")) {
				t.Fatalf("missing source masked the actual %s boundary: %v", stage, err)
			}
			if _, err := os.Lstat(f.cfg.StatePath); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("refusal wrote state: %v", err)
			}
			if raw, err := os.ReadFile(os.Getenv("CPFS_MIGRATION_TEST_LOG")); err == nil && len(raw) != 0 {
				t.Fatal("refusal ran lifecycle command")
			}
			assertSyntheticFirstStartNotPromoted(t, f.cfg)
		})
	}
}
