package clusterruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

type initializationTransitionNoRPC struct{ calls *int }

func (r initializationTransitionNoRPC) RoundTrip(*http.Request) (*http.Response, error) {
	*r.calls++
	return nil, errors.New("recovery attempted an unexpected new authenticated capture")
}

// Positive chains come only from this source's completed actual product
// Steps. Faults affect a call-owned in-memory recovery state and IO; no test
// manufactures an authenticated proof or replaces retained product evidence.
func TestMigrationInitializationTransitionActualArtifactRecovery(t *testing.T) {
	root := os.Getenv("COMPACTFS_ROLLOUT_TRANSITION_ARTIFACT_ROOT")
	if root == "" {
		t.Skip("actual public Step Meta/Auth artifacts are opt-in")
	}
	var manifest struct {
		Version  uint32 `json:"version"`
		MetaRoot string `json:"meta_root"`
		AuthRoot string `json:"auth_root"`
	}
	decode := func(path string, value any) {
		t.Helper()
		raw, err := readMigrationBoundedFile(path, 4<<20)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, value); err != nil {
			t.Fatal(err)
		}
	}
	decode(filepath.Join(root, "initialization-transition-artifacts.json"), &manifest)
	if manifest.Version != 1 || manifest.MetaRoot == manifest.AuthRoot {
		t.Fatal("invalid actual artifact manifest")
	}
	for _, item := range []struct{ service, root string }{{"meta", manifest.MetaRoot}, {"auth", manifest.AuthRoot}} {
		t.Run(item.service, func(t *testing.T) {
			if !filepath.IsAbs(item.root) {
				t.Fatal("actual product root must be absolute")
			}
			var runtime struct {
				Configuration MigrationRolloutConfig `json:"public_configuration"`
			}
			decode(filepath.Join(item.root, "initialization-rollout-runtime.json"), &runtime)
			cfg := runtime.Configuration
			if cfg.AuthorityService != item.service || cfg.StatePath != filepath.Join(item.root, "rollout-state.json") || cfg.HashiCorpInitializationTransition == nil {
				t.Fatal("runtime did not retain the original public configuration")
			}
			target, err := cm.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
			if err != nil {
				t.Fatal(err)
			}
			rpcCalls := 0
			// This secret is never used: every recovery must precede network
			// capture, and the HTTP transport fails/counts any such attempt.
			cfg.HashiCorpInitializationTransition.RPC = cluster.RPCClientConfig{ClusterID: target.ClusterID, NodeID: item.service, AccessKeyID: "admin-ak", SecretAccessKey: strings.Repeat("recovery-unused-", 3), MaxMessageBytes: 64 << 20, HTTPClient: &http.Client{Transport: initializationTransitionNoRPC{&rpcCalls}}}
			r, err := NewMigrationRollout(cfg)
			if err != nil {
				t.Fatal(err)
			}
			original, exists, err := readMigrationRolloutState(cfg.StatePath)
			if err != nil || !exists || original.FormatVersion != migrationRolloutInitializationTransitionVersion || original.Phase != migrationRolloutPhaseServe {
				t.Fatalf("actual serving state8 missing: %v", err)
			}
			paths := []string{cfg.StatePath, cfg.HashiCorpTargetInventoryPath, cfg.HashiCorpInitializationTransition.ActivationIntentPath, cfg.HashiCorpInitializationTransition.ProofPath, cfg.HashiCorpInitializationTransition.ServingReleasePlanPath, cm.HashiCorpFirstStartServingReleaseCompletePath(cfg.HashiCorpInitializationTransition.ServingReleasePlanPath)}
			for _, directory := range cfg.HashiCorpAuthorityDestinationDirectories {
				paths = append(paths, cm.HashiCorpFirstStartServingAuthorizationPath(directory))
			}
			fixed := map[string][]byte{}
			for _, path := range paths {
				raw, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				fixed[path] = raw
			}
			for _, stage := range []string{"proof-sync-failure", "pending-state-failure", "release-failure", "readback-drift", "serving-state-failure", "serving-readonly", "wrong-proof-binding", "canceled"} {
				t.Run(stage, func(t *testing.T) {
					state := initializationTransitionBoundaryClone(t, original)
					if stage != "serving-readonly" {
						state.Phase = migrationRolloutPhaseReleasePending
						state.Proof = MigrationTargetProof{}
						state.ProofSHA256 = ""
					}
					if stage == "readback-drift" {
						member := ""
						for id := range cfg.HashiCorpTargetStateDirectories {
							member = id
							break
						}
						if member == "" {
							t.Fatal("target state directory map is empty")
						}
						raftPath := filepath.Join(cfg.HashiCorpTargetStateDirectories[member], "raft.db")
						raw, err := os.ReadFile(raftPath)
						if err != nil {
							t.Fatal(err)
						}
						if err := os.WriteFile(raftPath, append(append([]byte(nil), raw...), byte('x')), 0600); err != nil {
							t.Fatal(err)
						}
						t.Cleanup(func() { _ = os.WriteFile(raftPath, raw, 0600) })
					}
					if stage == "proof-sync-failure" || stage == "pending-state-failure" {
						state.Phase = migrationRolloutPhaseTarget
					}
					if stage == "wrong-proof-binding" {
						state.HashiCorpInitializationTransition.ProofSHA256 = strings.Repeat("0", 64)
					}
					injected := errors.New("owned recovery boundary failure")
					writes, publishes, releases := 0, 0, 0
					ops := defaultMigrationInitializationTransitionIO()
					ops.WriteState = func(_ string, got migrationRolloutState) error {
						writes++
						if err := validateMigrationRolloutState(got); err != nil {
							t.Fatalf("recovery attempted invalid checkpoint: %v", err)
						}
						return injected
					}
					ops.PublishFile = func(ctx context.Context, path string, raw []byte, limit int64) error {
						publishes++
						if path != cfg.HashiCorpInitializationTransition.ProofPath || !bytes.Equal(raw, fixed[path]) {
							t.Fatal("recovery replaced original whole proof")
						}
						if stage == "proof-sync-failure" {
							return injected
						}
						return publishMigrationInitializationTransitionFile(ctx, path, raw, limit)
					}
					ops.ResumeServingWithMemberCheck = nil
					ops.ResumeServing = func(ctx context.Context, path string, dirs map[string]string) (cm.HashiCorpFirstStartServingReleaseResult, error) {
						releases++
						if stage == "release-failure" {
							return cm.HashiCorpFirstStartServingReleaseResult{}, injected
						}
						if stage != "serving-state-failure" {
							t.Fatal("unexpected authorization before its durable pending checkpoint")
						}
						return cm.ResumeHashiCorpFirstStartServingRelease(ctx, path, dirs)
					}
					ctx := t.Context()
					if stage == "canceled" {
						var cancel context.CancelFunc
						ctx, cancel = context.WithCancel(ctx)
						cancel()
					}
					done, err := r.stepHashiCorpInitializationTransition(ctx, &state, ops)
					wantW, wantP, wantR := 0, 0, 0
					switch stage {
					case "serving-readonly":
						if !done || err != nil {
							t.Fatalf("original serving chain rejected: %t %v", done, err)
						}
					case "wrong-proof-binding":
						if done || err == nil {
							t.Fatal("foreign original proof digest accepted")
						}
					case "readback-drift":
						if done || !errors.Is(err, ErrMigrationRolloutProof) {
							t.Fatalf("target readback drift was accepted: %t %v", done, err)
						}
					case "canceled":
						if done || !errors.Is(err, context.Canceled) {
							t.Fatalf("cancellation ignored: %v", err)
						}
					default:
						if done || !errors.Is(err, injected) {
							t.Fatalf("recovery did not expose %s: %t %v", stage, done, err)
						}
						if stage == "proof-sync-failure" {
							wantP = 1
						}
						if stage == "pending-state-failure" {
							wantW, wantP = 1, 1
						}
						if stage == "release-failure" {
							wantR = 1
						}
						if stage == "readback-drift" {
							wantR = 0
						}
						if stage == "serving-state-failure" {
							wantW, wantR = 1, 1
						}
					}
					if writes != wantW || publishes != wantP || releases != wantR || rpcCalls != 0 {
						t.Fatalf("recovery escaped boundary: writes=%d publishes=%d releases=%d RPC=%d", writes, publishes, releases, rpcCalls)
					}
					for path, before := range fixed {
						after, readErr := os.ReadFile(path)
						if readErr != nil || !bytes.Equal(before, after) {
							t.Fatalf("recovery changed original file %s: %v", path, readErr)
						}
					}
				})
			}
			before := fixed[cfg.StatePath]
			if err := r.validateServingHeldRollback(original); !errors.Is(err, ErrMigrationRolloutState) {
				t.Fatalf("started state8 bypassed its fenced rollback gate: %v", err)
			}
			// Public Rollback also has the older serving-phase rejection,
			// which deliberately precedes the policy-specific state gate.
			if err := r.Rollback(t.Context()); !errors.Is(err, ErrMigrationRollout) {
				t.Fatalf("started state8 entered legacy rollback: %v", err)
			}
			after, err := os.ReadFile(cfg.StatePath)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatal("refused legacy rollback changed serving state")
			}
		})
	}
}
