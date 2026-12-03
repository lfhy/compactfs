package clusterruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Scope proof/controller fixtures use synthetic target bytes and drain claims.
// The separate disk2 real Meta/Auth producer regression preserves actual native
// handler evidence; these fixtures do not qualify a full operator lifecycle.
func TestMigrationRolloutAuthorityServiceProofCompatibilityMatrix(t *testing.T) {
	for _, scope := range []string{"", "meta", "auth"} {
		t.Run("scope-"+scope, func(t *testing.T) {
			state := migrationRolloutState{FormatVersion: migrationRolloutVersion, AuthorityService: scope, MigrationID: strings.Repeat("a", 32), AuthorityMigrationID: strings.Repeat("b", 32), NativeMigrationID: strings.Repeat("c", 32), Destination: cm.MigrationEngine{Engine: cm.EngineWeightedRaft, Version: 1}}
			digests := MigrationEvidenceDigests{MetaQuiesce: strings.Repeat("1", 64), AuthQuiesce: strings.Repeat("2", 64), NativeDrain: strings.Repeat("3", 64)}
			if scope != "" {
				state.FormatVersion = migrationRolloutScopedVersion
				if scope == "meta" {
					digests.AuthQuiesce = ""
				} else {
					digests.MetaQuiesce = ""
				}
			}
			for _, version := range []uint32{2, 3, 4} {
				for _, proofScope := range []string{"", "meta", "auth"} {
					name := scope + "/v" + string(rune('0'+version)) + "/proof-" + proofScope
					target := MigrationTargetProof{Format: migrationProofFormat, FormatVersion: version, AuthorityService: proofScope, MigrationID: state.MigrationID, AuthorityMigrationID: state.AuthorityMigrationID, NativeMigrationID: state.NativeMigrationID, Destination: state.Destination, TargetIdentity: "unit-target", Evidence: digests}
					rollback := MigrationRollbackProof{Format: migrationRollbackProofFormat, FormatVersion: version, AuthorityService: proofScope, MigrationID: state.MigrationID, AuthorityMigrationID: state.AuthorityMigrationID, NativeMigrationID: state.NativeMigrationID, Destination: state.Destination, TargetIdentity: "unit-target", Evidence: digests}
					want := scope == "" && version < 4 && proofScope == "" || scope != "" && version == 4 && proofScope == scope
					if err := validateMigrationTargetProof(target, state); (err == nil) != want {
						t.Errorf("%s target valid=%t want=%t err=%v", name, err == nil, want, err)
					}
					if err := validateMigrationRollbackProof(rollback, state); (err == nil) != want {
						t.Errorf("%s rollback valid=%t want=%t err=%v", name, err == nil, want, err)
					}
				}
			}
			goodVersion := uint32(3)
			if scope != "" {
				goodVersion = 4
			}
			target := MigrationTargetProof{Format: migrationProofFormat, FormatVersion: goodVersion, AuthorityService: scope, MigrationID: state.MigrationID, AuthorityMigrationID: state.AuthorityMigrationID, NativeMigrationID: state.NativeMigrationID, Destination: state.Destination, TargetIdentity: "unit-target", Evidence: digests}
			for _, field := range []string{"meta", "auth", "native"} {
				changed := target
				switch field {
				case "meta":
					changed.Evidence.MetaQuiesce = strings.Repeat("f", 64)
				case "auth":
					changed.Evidence.AuthQuiesce = strings.Repeat("f", 64)
				case "native":
					changed.Evidence.NativeDrain = ""
				}
				shouldReject := field == "native" || scope == "meta" && field == "auth" || scope == "auth" && field == "meta"
				if err := validateMigrationTargetProof(changed, state); (err != nil) != shouldReject {
					t.Errorf("scope=%q field=%s rejected=%t want=%t err=%v", scope, field, err != nil, shouldReject, err)
				}
			}
			state.Destination.Engine = cm.EngineHashiCorpRaft
			target.Destination = state.Destination
			if scope != "" {
				target.FormatVersion = 4
			}
			if err := validateMigrationTargetProof(target, state); err == nil {
				t.Fatal("HashiCorp proof omitted original post-start inventory digest")
			}
			target.TargetStateInventorySHA256 = strings.Repeat("e", 64)
			if err := validateMigrationTargetProof(target, state); err != nil {
				t.Fatalf("HashiCorp digest-bound proof: %v", err)
			}
		})
	}
}

func TestMigrationRolloutAuthorityServiceStateAndConfigurationBindingBeforeCommands(t *testing.T) {
	for _, scope := range []string{"", "meta", "auth"} {
		t.Run("original-"+scope, func(t *testing.T) {
			cfg := newMigrationRolloutFixture(t)
			cfg.AuthorityService = scope
			if scope == "meta" {
				cfg.AuthQuiesceEvidencePath = ""
			} else if scope == "auth" {
				cfg.MetaQuiesceEvidencePath = ""
			}
			rollout, err := NewMigrationRollout(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := rollout.Step(context.Background()); err != nil {
				t.Fatal(err)
			}
			state, exists, err := readMigrationRolloutState(cfg.StatePath)
			if err != nil || !exists {
				t.Fatal(err)
			}
			wantVersion := migrationRolloutVersion
			if scope != "" {
				wantVersion = migrationRolloutScopedVersion
			}
			if state.AuthorityService != scope || state.FormatVersion != wantVersion {
				t.Fatalf("wrong durable scope/version: %+v", state)
			}
			for _, other := range []string{"", "meta", "auth"} {
				if other == scope {
					continue
				}
				changed := cfg
				changed.AuthorityService = other
				changed.MetaQuiesceEvidencePath = filepath.Join(filepath.Dir(cfg.StatePath), "changed-meta")
				changed.AuthQuiesceEvidencePath = filepath.Join(filepath.Dir(cfg.StatePath), "changed-auth")
				if other == "meta" {
					changed.AuthQuiesceEvidencePath = ""
				} else if other == "auth" {
					changed.MetaQuiesceEvidencePath = ""
				}
				resumed, err := NewMigrationRollout(changed)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := resumed.Step(context.Background()); !errors.Is(err, ErrMigrationRolloutState) {
					t.Fatalf("scope change %q to %q reached Step: %v", scope, other, err)
				}
				if err := resumed.Rollback(context.Background()); !errors.Is(err, ErrMigrationRolloutState) {
					t.Fatalf("scope change %q to %q reached rollback: %v", scope, other, err)
				}
			}
			if _, err := os.Stat(os.Getenv("CPFS_MIGRATION_TEST_LOG")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("scope mismatch invoked external commands: %v", err)
			}
			status, exists, err := rollout.Status()
			if err != nil || !exists || status.AuthorityService != scope {
				t.Fatalf("status lost scope: %+v %v", status, err)
			}
			if scope == "" {
				state.AuthorityService = "meta"
			} else {
				state.AuthorityService = ""
			}
			if err := writeMigrationRolloutState(cfg.StatePath, state); !errors.Is(err, ErrMigrationRolloutState) {
				t.Fatalf("invalid version/service pairing persisted: %v", err)
			}
		})
	}
}

func TestMigrationRolloutAuthorityServiceUnusedPathsAndOwnedEnvironment(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	for _, scope := range []string{"meta", "auth", "META", "other", " meta"} {
		changed := cfg
		changed.AuthorityService = scope
		if _, err := NewMigrationRollout(changed); err == nil {
			t.Fatalf("scope %q silently accepted unused evidence path or invalid enum", scope)
		}
	}
	cfg.AuthorityService = "auth"
	cfg.MetaQuiesceEvidencePath = ""
	rollout, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("CPFS_MIGRATION_AUTHORITY_SERVICE", "meta")
	state := migrationRolloutState{FormatVersion: migrationRolloutScopedVersion, AuthorityService: "auth"}
	found := 0
	for _, entry := range rollout.migrationRolloutCommandEnvironment(state) {
		if strings.HasPrefix(entry, "CPFS_MIGRATION_AUTHORITY_SERVICE=") {
			found++
			if entry != "CPFS_MIGRATION_AUTHORITY_SERVICE=auth" {
				t.Fatal(entry)
			}
		}
	}
	if found != 1 {
		t.Fatalf("owned service environment has %d values", found)
	}
}

// Native records stay mandatory, exact-digest and native-ID/phase bound. These
// are synthetic unit records, separate from the real producer fence test above.

func TestMigrationRolloutAuthorityServiceCommandHelper(t *testing.T) {
	if os.Getenv("CPFS_SCOPE_CANDIDATE_HELPER") != "1" {
		return
	}
	scope := os.Getenv("CPFS_MIGRATION_AUTHORITY_SERVICE")
	phase := os.Getenv("CPFS_MIGRATION_PHASE")
	if sourceDir := os.Getenv("CPFS_SCOPE_CANDIDATE_SOURCE_DIR"); sourceDir != "" {
		manifest, err := cm.LoadAuthorityMigrationManifest(sourceDir)
		if err != nil {
			t.Fatal(err)
		}
		source := manifest.Source
		for name, value := range map[string]string{
			"CPFS_MIGRATION_TEST_SOURCE_ENGINE": string(source.Engine), "CPFS_MIGRATION_TEST_SOURCE_ENGINE_VERSION": strconv.FormatUint(uint64(source.EngineVersion), 10),
			"CPFS_MIGRATION_TEST_SOURCE_CLUSTER_ID": source.ClusterID, "CPFS_MIGRATION_TEST_SOURCE_NODE_ID": source.NodeID, "CPFS_MIGRATION_TEST_SOURCE_INCARNATION": source.Incarnation,
			"CPFS_MIGRATION_TEST_SOURCE_EPOCH": strconv.FormatUint(source.Epoch, 10), "CPFS_MIGRATION_TEST_SOURCE_LAST": strconv.FormatUint(source.Last, 10), "CPFS_MIGRATION_TEST_SOURCE_COMMITTED": strconv.FormatUint(source.Committed, 10), "CPFS_MIGRATION_TEST_SOURCE_APPLIED": strconv.FormatUint(source.Applied, 10), "CPFS_MIGRATION_TEST_SOURCE_HEAD_HASH": source.HeadHash,
		} {
			if err := os.Setenv(name, value); err != nil {
				t.Fatal(err)
			}
		}
	}
	if path := os.Getenv("CPFS_MIGRATION_TEST_LOG"); path != "" {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteString(phase + "\n"); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if scope != "meta" && scope != "auth" {
		os.Exit(89)
	}
	if phase == migrationRolloutPhaseFence {
		if scope == "meta" {
			writeMigrationTestEvidence("CPFS_MIGRATION_META_QUIESCE_EVIDENCE_PATH", migrationEvidenceKindMeta)
		} else {
			writeMigrationTestEvidence("CPFS_MIGRATION_AUTH_QUIESCE_EVIDENCE_PATH", migrationEvidenceKindAuth)
		}
	}
	if phase == migrationRolloutPhaseTarget || phase == migrationRolloutPhaseRoll {
		digests := MigrationEvidenceDigests{NativeDrain: writeMigrationTestEvidence("CPFS_MIGRATION_NATIVE_DRAIN_EVIDENCE_PATH", migrationEvidenceKindNative)}
		if scope == "meta" {
			digests.MetaQuiesce = writeMigrationTestEvidence("CPFS_MIGRATION_META_QUIESCE_EVIDENCE_PATH", migrationEvidenceKindMeta)
		} else {
			digests.AuthQuiesce = writeMigrationTestEvidence("CPFS_MIGRATION_AUTH_QUIESCE_EVIDENCE_PATH", migrationEvidenceKindAuth)
		}
		version, _ := strconv.ParseUint(os.Getenv("CPFS_MIGRATION_DESTINATION_VERSION"), 10, 32)
		destination := cm.MigrationEngine{Engine: cm.EngineID(os.Getenv("CPFS_MIGRATION_DESTINATION_ENGINE")), Version: uint32(version)}
		target, err := cm.LoadHashiCorpTargetManifest(os.Getenv("CPFS_MIGRATION_HASHICORP_TARGET_MANIFEST_PATH"))
		if err != nil {
			os.Exit(90)
		}
		var dirs map[string]string
		if err := json.Unmarshal([]byte(os.Getenv("CPFS_MIGRATION_HASHICORP_TARGET_STATE_DIRECTORIES_JSON")), &dirs); err != nil {
			os.Exit(91)
		}
		inventory, err := cm.InspectHashiCorpTargetState(target, dirs, time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC))
		if err != nil {
			os.Exit(92)
		}
		digest, err := cm.HashiCorpTargetStateInventorySHA256(target, inventory)
		if err != nil {
			os.Exit(93)
		}
		if phase == migrationRolloutPhaseRoll && os.Getenv("CPFS_SCOPE_CANDIDATE_WRONG_DIGEST") == "1" {
			digest = "0000000000000000000000000000000000000000000000000000000000000000"
		}
		var proof any
		if phase == migrationRolloutPhaseTarget {
			proof = MigrationTargetProof{Format: migrationProofFormat, FormatVersion: migrationScopedProofVersion, AuthorityService: scope, MigrationID: os.Getenv("CPFS_MIGRATION_ID"), AuthorityMigrationID: os.Getenv("CPFS_MIGRATION_AUTHORITY_ID"), NativeMigrationID: os.Getenv("CPFS_MIGRATION_NATIVE_ID"), Destination: destination, TargetIdentity: "synthetic-scope-controller-target", TargetStateInventorySHA256: digest, Evidence: digests}
		} else {
			proof = MigrationRollbackProof{Format: migrationRollbackProofFormat, FormatVersion: migrationScopedProofVersion, AuthorityService: scope, MigrationID: os.Getenv("CPFS_MIGRATION_ID"), AuthorityMigrationID: os.Getenv("CPFS_MIGRATION_AUTHORITY_ID"), NativeMigrationID: os.Getenv("CPFS_MIGRATION_NATIVE_ID"), Destination: destination, TargetIdentity: "synthetic-scope-controller-target", TargetStateInventorySHA256: digest, Evidence: digests}
		}
		raw, err := json.Marshal(proof)
		if err != nil {
			os.Exit(94)
		}
		if _, err := os.Stdout.Write(raw); err != nil {
			os.Exit(95)
		}
	}
	os.Exit(0)
}

func migrationAuthorityServiceSyntheticConfig(t *testing.T, scope string) MigrationRolloutConfig {
	t.Helper()
	cfg := newMigrationRolloutFixture(t)
	cfg.AuthorityService = scope
	if scope == "meta" {
		cfg.AuthQuiesceEvidencePath = ""
	} else {
		cfg.MetaQuiesceEvidencePath = ""
	}
	command := []string{os.Args[0], "-test.run=^TestMigrationRolloutAuthorityServiceCommandHelper$"}
	cfg.StopCommand = command
	cfg.FenceCommand = command
	cfg.StartCommand = command
	cfg.ConfirmCommand = command
	cfg.RollbackCommand = command
	t.Setenv("CPFS_SCOPE_CANDIDATE_HELPER", "1")
	t.Setenv("CPFS_SCOPE_CANDIDATE_SOURCE_DIR", cfg.AuthoritySourceDirectory)
	return cfg
}

func TestMigrationRolloutAuthorityServicePublicStepAndRollbackSyntheticProofV4(t *testing.T) {
	for _, scope := range []string{"meta", "auth"} {
		for _, rollback := range []bool{false, true} {
			name := scope + "-serve"
			if rollback {
				name = scope + "-rollback"
			}
			t.Run(name, func(t *testing.T) {
				cfg := migrationAuthorityServiceSyntheticConfig(t, scope)
				rollout, err := NewMigrationRollout(cfg)
				if err != nil {
					t.Fatal(err)
				}
				steps := 5
				if rollback {
					steps = 4
				}
				for i := 0; i < steps; i++ {
					done, err := rollout.Step(context.Background())
					if err != nil {
						t.Fatalf("step %d: %v", i, err)
					}
					if done && i < steps-1 {
						t.Fatalf("premature serving step %d", i)
					}
				}
				if rollback {
					if err := rollout.Rollback(context.Background()); err != nil {
						t.Fatal(err)
					}
				}
				status, exists, err := rollout.Status()
				if err != nil || !exists {
					t.Fatal(err)
				}
				want := migrationRolloutPhaseServe
				if rollback {
					want = migrationRolloutPhaseClosed
				}
				if status.Phase != want || status.AuthorityService != scope {
					t.Fatalf("wrong scoped lifecycle state: %+v", status)
				}
				state, _, err := readMigrationRolloutState(cfg.StatePath)
				if err != nil {
					t.Fatal(err)
				}
				if state.FormatVersion != migrationRolloutScopedVersion {
					t.Fatalf("scope version lost: %+v", state)
				}
				if !rollback && (state.Proof.FormatVersion != migrationScopedProofVersion || state.Proof.AuthorityService != scope) {
					t.Fatalf("serving proof lost version/service: %+v", state.Proof)
				}
			})
		}
	}
}

func migrationAuthorityServiceSyntheticOpenedWholeRootFixture(t *testing.T, scope string) (syntheticFreshRolloutRoots, *MigrationRollout, cm.HashiCorpTargetStateInventory) {
	t.Helper()
	f := syntheticFreshRolloutRootFixture(t)
	f.cfg.AuthorityService = scope
	if scope == "meta" {
		f.cfg.AuthQuiesceEvidencePath = ""
	} else {
		f.cfg.MetaQuiesceEvidencePath = ""
	}
	fixtureRoot := filepath.Dir(f.cfg.StatePath)
	f.cfg.HashiCorpTargetRollbackInventoryPath = filepath.Join(fixtureRoot, "opened-rollback-inventory.json")
	f.cfg.RollbackCommand = []string{os.Args[0], "-test.run=^TestMigrationRolloutAuthorityServiceCommandHelper$"}
	t.Setenv("CPFS_SCOPE_CANDIDATE_HELPER", "1")
	t.Setenv("CPFS_SCOPE_CANDIDATE_SOURCE_DIR", f.cfg.AuthoritySourceDirectory)
	t.Setenv("CPFS_MIGRATION_TEST_OPENED_ROLLBACK_SOURCE", f.cfg.AuthoritySourceDirectory)
	t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_ACCEPTED_WRITES", "0")
	t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_SERVING", "0")
	t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_PROOF_VERSION", strconv.FormatUint(uint64(migrationRollbackProofVersion), 10))
	r, err := NewMigrationRollout(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if done, err := r.Step(t.Context()); err != nil || done {
		t.Fatalf("initialize synthetic fresh rollout: done=%t err=%v", done, err)
	}
	state, exists, err := readMigrationRolloutState(f.cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("read initialized rollout: exists=%t err=%v", exists, err)
	}
	hold, err := cm.BuildHashiCorpFirstStartActivationHold(state.MigrationID, f.authority, f.target,
		state.HashiCorpFirstStartBundleSHA256, state.HashiCorpFirstStartSeedSHA256, time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	filesByNode := make(map[string]map[string][]byte, len(f.target.Members))
	for _, member := range f.target.Members {
		root := f.cfg.HashiCorpAuthorityDestinationDirectories[member.NodeID]
		if err := cm.PublishHashiCorpFirstStartActivationHold(root, hold); err != nil {
			t.Fatal(err)
		}
		marker := []byte(`{"format":"compactfs-authority-engine","format_version":1,"engine":"hashicorp-raft","engine_version":1}`)
		if err := os.WriteFile(filepath.Join(root, "authority-engine.json"), marker, 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "authority.db"), []byte("synthetic-opened-authority-store:"+member.NodeID), 0600); err != nil {
			t.Fatal(err)
		}
		bootstrapPath := filepath.Join(f.cfg.HashiCorpTargetStateDirectories[member.NodeID], "bootstrap-state.json")
		raw, err := os.ReadFile(bootstrapPath)
		if err != nil {
			t.Fatal(err)
		}
		completed := strings.Replace(string(raw), `"state":"initializing"`, `"state":"complete"`, 1)
		if completed == string(raw) {
			t.Fatalf("member %q had no initializing bootstrap marker", member.NodeID)
		}
		if err := os.WriteFile(bootstrapPath, []byte(completed), 0600); err != nil {
			t.Fatal(err)
		}
		filesByNode[member.NodeID] = captureSyntheticOpenedRootFiles(t, root)
	}
	if err := cm.ValidateHashiCorpAuthorityRuntimeRootSet(f.target, f.authority, f.cfg.HashiCorpAuthorityDestinationDirectories, f.cfg.HashiCorpTargetStateDirectories); err != nil {
		t.Fatalf("synthetic opened-root shape is invalid: %v", err)
	}
	inventory, err := cm.InspectHashiCorpTargetState(f.target, f.cfg.HashiCorpTargetStateDirectories, time.Date(2026, 12, 3, 10, 0, 1, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	digest, err := cm.HashiCorpTargetStateInventorySHA256(f.target, inventory)
	if err != nil {
		t.Fatal(err)
	}
	if err := cm.PublishHashiCorpTargetStateInventory(f.cfg.HashiCorpTargetInventoryPath, f.target, inventory); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_INVENTORY_SHA256", digest)
	state.Phase, state.StartAttempted = migrationRolloutPhaseTarget, true
	if err := writeMigrationRolloutState(f.cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}

	return f, r, inventory
}

func TestMigrationRolloutAuthorityServicePublicOpenedRootRollbackV4AndWrongDigest(t *testing.T) {
	for _, scope := range []string{"meta", "auth"} {
		for _, wrong := range []bool{false, true} {
			name := scope + "-valid"
			if wrong {
				name = scope + "-wrong-digest"
			}
			t.Run(name, func(t *testing.T) {
				f, rollout, _ := migrationAuthorityServiceSyntheticOpenedWholeRootFixture(t, scope)
				original := map[string]map[string][]byte{}
				for node, path := range f.cfg.HashiCorpAuthorityDestinationDirectories {
					original[node] = captureSyntheticOpenedRootFiles(t, path)
				}
				if wrong {
					t.Setenv("CPFS_SCOPE_CANDIDATE_WRONG_DIGEST", "1")
				}
				err := rollout.Rollback(t.Context())
				if wrong {
					if !errors.Is(err, ErrMigrationRolloutProof) || !strings.Contains(err.Error(), "inventory digest does not match") {
						t.Fatalf("scoped wrong inventory proof was not refused at completed opened-root gate: %v", err)
					}
					assertSyntheticWholeRootsUnmoved(t, f)
					if _, err := os.Lstat(f.cfg.HashiCorpTargetRollbackInventoryPath); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("refusal published rollback inventory: %v", err)
					}
					return
				}
				if err != nil {
					t.Fatalf("scoped v4 public opened-root rollback: %v", err)
				}
				status, exists, err := rollout.Status()
				if err != nil || !exists || status.Phase != migrationRolloutPhaseClosed || status.AuthorityService != scope {
					t.Fatalf("scoped opened rollback status %+v exists=%t err=%v", status, exists, err)
				}
				for node, files := range original {
					root := f.cfg.HashiCorpAuthorityDestinationDirectories[node]
					if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
						t.Errorf("opened root %s did not move: %v", node, err)
					}
					quarantine := f.cfg.HashiCorpAuthorityQuarantineDirectories[node]
					for relative, want := range files {
						got, err := os.ReadFile(filepath.Join(quarantine, relative))
						if err != nil || !bytes.Equal(got, want) {
							t.Errorf("whole-root move lost %s/%s: %v", node, relative, err)
						}
					}
					detached := filepath.Join(f.cfg.HashiCorpTargetQuarantineDirectory, hashicorpStateNodeSuffixForTest(node))
					if _, err := os.Lstat(detached); !errors.Is(err, os.ErrNotExist) {
						t.Errorf("state detached instead of whole root: %v", err)
					}
				}
				if _, err := os.Lstat(f.cfg.NativeDestinationDirectory); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("native destination not quarantined: %v", err)
				}
				if _, err := os.Lstat(f.cfg.NativeQuarantineDirectory); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}
