package clusterruntime

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
)

func assertSyntheticWholeRootsUnmoved(t *testing.T, f syntheticFreshRolloutRoots) {
	t.Helper()
	for _, member := range f.target.Members {
		root := f.cfg.HashiCorpAuthorityDestinationDirectories[member.NodeID]
		if _, err := os.Lstat(root); err != nil {
			t.Errorf("member %q root moved before complete rollback admission: %v", member.NodeID, err)
		}
		if _, err := os.Lstat(filepath.Join(root, "hashicorp")); err != nil {
			t.Errorf("member %q nested state moved before complete rollback admission: %v", member.NodeID, err)
		}
		if _, err := os.Lstat(f.cfg.HashiCorpAuthorityQuarantineDirectories[member.NodeID]); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("member %q whole-root quarantine appeared before complete rollback admission: %v", member.NodeID, err)
		}
	}
	if _, err := os.Lstat(f.cfg.NativeDestinationDirectory); err != nil {
		t.Errorf("native destination moved before complete opened-root admission: %v", err)
	}
}

func TestMigrationRolloutSyntheticOpenedWholeRootRollbackRejectsBeforeMoves(t *testing.T) {
	for _, name := range []string{"wrong-proof-digest", "missing-v3-digest", "initializing-opened", "no-completed-inventory", "wrong-last-engine", "v2-changed-members", "persisted-inventory-drift"} {
		t.Run(name, func(t *testing.T) {
			f, r, inventory := syntheticOpenedWholeRootRollbackFixture(t)
			last := f.target.Members[len(f.target.Members)-1].NodeID
			switch name {
			case "wrong-proof-digest":
				t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_INVENTORY_SHA256", strings.Repeat("0", 64))
			case "missing-v3-digest":
				t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_INVENTORY_SHA256", "")
			case "initializing-opened":
				path := filepath.Join(f.cfg.HashiCorpTargetStateDirectories[last], "bootstrap-state.json")
				raw, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				raw = bytes.Replace(raw, []byte(`"state":"complete"`), []byte(`"state":"initializing"`), 1)
				if err := os.WriteFile(path, raw, 0600); err != nil {
					t.Fatal(err)
				}
			case "no-completed-inventory":
				if err := os.Remove(f.cfg.HashiCorpTargetInventoryPath); err != nil {
					t.Fatal(err)
				}
			case "wrong-last-engine":
				raw := []byte(`{"format":"compactfs-authority-engine","format_version":1,"engine":"paired-authority","engine_version":1}`)
				if err := os.WriteFile(filepath.Join(f.cfg.HashiCorpAuthorityDestinationDirectories[last], "authority-engine.json"), raw, 0600); err != nil {
					t.Fatal(err)
				}
			case "v2-changed-members":
				if err := os.WriteFile(filepath.Join(f.cfg.HashiCorpTargetStateDirectories[last], "raft.db"), []byte("changed-opened-raft"), 0600); err != nil {
					t.Fatal(err)
				}
				t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_PROOF_VERSION", "2")
				t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_INVENTORY_SHA256", "")
			case "persisted-inventory-drift":
				if err := clusterauthority.PublishHashiCorpTargetStateInventory(f.cfg.HashiCorpTargetRollbackInventoryPath, f.target, inventory); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(f.cfg.HashiCorpTargetStateDirectories[last], "raft.db"), []byte("changed-after-durable-rollback-cut"), 0600); err != nil {
					t.Fatal(err)
				}
				current, err := clusterauthority.InspectHashiCorpTargetState(f.target, f.cfg.HashiCorpTargetStateDirectories, time.Now().UTC())
				if err != nil {
					t.Fatal(err)
				}
				digest, err := clusterauthority.HashiCorpTargetStateInventorySHA256(f.target, current)
				if err != nil {
					t.Fatal(err)
				}
				t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_INVENTORY_SHA256", digest)
			}
			err := r.Rollback(t.Context())
			if err == nil {
				t.Fatal("invalid completed opened-root rollback succeeded")
			}
			if name == "no-completed-inventory" {
				if !errors.Is(err, ErrMigrationRolloutState) || !strings.Contains(err.Error(), "initializing opened roots remain unsupported") {
					t.Fatalf("half-open seed did not fail at explicit completed-lane gate: %v", err)
				}
			} else if !errors.Is(err, ErrMigrationRolloutProof) {
				t.Fatalf("invalid opened-root rollback did not fail at proof/root gate: %v", err)
			}
			assertSyntheticWholeRootsUnmoved(t, f)
			if name != "persisted-inventory-drift" {
				if _, err := os.Lstat(f.cfg.HashiCorpTargetRollbackInventoryPath); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("refusal published rollback inventory: %v", err)
				}
			}
		})
	}
}

func TestMigrationRolloutSyntheticOpenedWholeRootRollbackResumesPartialWholeRoot(t *testing.T) {
	f, r, inventory := syntheticOpenedWholeRootRollbackFixture(t)
	if err := clusterauthority.PublishHashiCorpTargetStateInventory(f.cfg.HashiCorpTargetRollbackInventoryPath, f.target, inventory); err != nil {
		t.Fatal(err)
	}
	first := f.target.Members[0].NodeID
	quarantine := f.cfg.HashiCorpAuthorityQuarantineDirectories[first]
	if err := os.MkdirAll(filepath.Dir(quarantine), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(f.cfg.HashiCorpAuthorityDestinationDirectories[first], quarantine); err != nil {
		t.Fatal(err)
	}
	// This is the exact durable boundary after one complete owned root moved.
	// Its nested state remains inside that root and is re-read from quarantine.
	if err := r.Rollback(t.Context()); err != nil {
		t.Fatalf("partial whole-root rollback did not resume: %v", err)
	}
	for _, member := range f.target.Members {
		if _, err := os.Lstat(f.cfg.HashiCorpAuthorityDestinationDirectories[member.NodeID]); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("member %q destination remains: %v", member.NodeID, err)
		}
		if _, err := os.Lstat(filepath.Join(f.cfg.HashiCorpAuthorityQuarantineDirectories[member.NodeID], "hashicorp", "raft.db")); err != nil {
			t.Errorf("member %q nested state was not preserved in whole-root quarantine: %v", member.NodeID, err)
		}
	}
	if err := clusterauthority.RollbackHashiCorpAuthorityRuntimeRootSetToQuarantines(f.cfg.AuthoritySourceDirectory, f.target, f.authority, inventory, f.cfg.HashiCorpAuthorityDestinationDirectories, f.cfg.HashiCorpAuthorityQuarantineDirectories, f.cfg.HashiCorpTargetStateDirectories); err != nil {
		t.Fatalf("whole-root API retry failed: %v", err)
	}
	if err := r.Rollback(t.Context()); err != nil {
		t.Fatalf("closed public rollback retry failed: %v", err)
	}
	if done, err := r.Step(t.Context()); err != nil || !done {
		t.Fatalf("closed public Step retry: done=%t err=%v", done, err)
	}
	status, exists, err := r.Status()
	if err != nil || !exists || status.Phase != migrationRolloutPhaseClosed {
		t.Fatalf("partial rollback final state: status=%+v exists=%t err=%v", status, exists, err)
	}
}

func TestMigrationRolloutSyntheticOpenedWholeRootRollbackRejectsOldDetachedState(t *testing.T) {
	f, r, _ := syntheticOpenedWholeRootRollbackFixture(t)
	if err := os.MkdirAll(f.cfg.HashiCorpTargetQuarantineDirectory, 0700); err != nil {
		t.Fatal(err)
	}
	for _, member := range f.target.Members {
		detached := filepath.Join(f.cfg.HashiCorpTargetQuarantineDirectory, hashicorpStateNodeSuffixForTest(member.NodeID))
		if err := os.Rename(f.cfg.HashiCorpTargetStateDirectories[member.NodeID], detached); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Rollback(t.Context()); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("old detached-state layout was implicitly reconstructed or accepted: %v", err)
	}
	for _, member := range f.target.Members {
		root := f.cfg.HashiCorpAuthorityDestinationDirectories[member.NodeID]
		detached := filepath.Join(f.cfg.HashiCorpTargetQuarantineDirectory, hashicorpStateNodeSuffixForTest(member.NodeID))
		if _, err := os.Lstat(filepath.Join(root, "authority.db")); err != nil {
			t.Errorf("old split Authority root was lost: %v", err)
		}
		if _, err := os.Lstat(filepath.Join(detached, "raft.db")); err != nil {
			t.Errorf("old detached Raft state was lost: %v", err)
		}
		if _, err := os.Lstat(f.cfg.HashiCorpAuthorityQuarantineDirectories[member.NodeID]); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("old split root was moved without complete nested proof: %v", err)
		}
	}
}

func TestMigrationRolloutSyntheticOpenedWholeRootAPIRejectsInventoryAndPathDrift(t *testing.T) {
	for _, name := range []string{"stale-inventory", "detached-state-map", "last-quarantine-already-present", "partial-quarantine-tamper"} {
		t.Run(name, func(t *testing.T) {
			f, _, inventory := syntheticOpenedWholeRootRollbackFixture(t)
			last := f.target.Members[len(f.target.Members)-1].NodeID
			states := f.cfg.HashiCorpTargetStateDirectories
			switch name {
			case "stale-inventory":
				if err := os.WriteFile(filepath.Join(states[last], "raft.db"), []byte("later-raft-state"), 0600); err != nil {
					t.Fatal(err)
				}
			case "detached-state-map":
				states = make(map[string]string, len(states))
				for node, path := range f.cfg.HashiCorpTargetStateDirectories {
					states[node] = path
				}
				states[last] = filepath.Join(filepath.Dir(f.cfg.StatePath), "detached", last)
				if err := os.MkdirAll(states[last], 0700); err != nil {
					t.Fatal(err)
				}
			case "last-quarantine-already-present":
				if err := os.MkdirAll(f.cfg.HashiCorpAuthorityQuarantineDirectories[last], 0700); err != nil {
					t.Fatal(err)
				}
			case "partial-quarantine-tamper":
				first := f.target.Members[0].NodeID
				quarantine := f.cfg.HashiCorpAuthorityQuarantineDirectories[first]
				if err := os.MkdirAll(filepath.Dir(quarantine), 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(f.cfg.HashiCorpAuthorityDestinationDirectories[first], quarantine); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(quarantine, "hashicorp", "raft.db"), []byte("quarantine-drift"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			err := clusterauthority.RollbackHashiCorpAuthorityRuntimeRootSetToQuarantines(f.cfg.AuthoritySourceDirectory, f.target, f.authority, inventory, f.cfg.HashiCorpAuthorityDestinationDirectories, f.cfg.HashiCorpAuthorityQuarantineDirectories, states)
			if !errors.Is(err, clusterauthority.ErrMigrationMismatch) {
				t.Fatalf("whole-root API accepted %s: %v", name, err)
			}
			for _, member := range f.target.Members {
				if name == "partial-quarantine-tamper" && member.NodeID == f.target.Members[0].NodeID {
					continue
				}
				if _, err := os.Lstat(f.cfg.HashiCorpAuthorityDestinationDirectories[member.NodeID]); err != nil {
					t.Errorf("member %q moved before full %s validation: %v", member.NodeID, name, err)
				}
				if _, err := os.Lstat(f.cfg.HashiCorpTargetStateDirectories[member.NodeID]); err != nil {
					t.Errorf("member %q nested state moved before full %s validation: %v", member.NodeID, name, err)
				}
			}
		})
	}
}

func syntheticOpenedWholeRootRollbackFixture(t *testing.T) (syntheticFreshRolloutRoots, *MigrationRollout, clusterauthority.HashiCorpTargetStateInventory) {
	t.Helper()
	f := syntheticFreshRolloutRootFixture(t)
	fixtureRoot := filepath.Dir(f.cfg.StatePath)
	f.cfg.HashiCorpTargetRollbackInventoryPath = filepath.Join(fixtureRoot, "opened-rollback-inventory.json")
	f.cfg.RollbackCommand = []string{os.Args[0], "-test.run=^TestMigrationRolloutOpenedRootRollbackCommandHelper$"}
	t.Setenv("CPFS_MIGRATION_TEST_OPENED_ROLLBACK_HELPER", "1")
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
	hold, err := clusterauthority.BuildHashiCorpFirstStartActivationHold(state.MigrationID, f.authority, f.target,
		state.HashiCorpFirstStartBundleSHA256, state.HashiCorpFirstStartSeedSHA256, time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	filesByNode := make(map[string]map[string][]byte, len(f.target.Members))
	for _, member := range f.target.Members {
		root := f.cfg.HashiCorpAuthorityDestinationDirectories[member.NodeID]
		if err := clusterauthority.PublishHashiCorpFirstStartActivationHold(root, hold); err != nil {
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
	if err := clusterauthority.ValidateHashiCorpAuthorityRuntimeRootSet(f.target, f.authority, f.cfg.HashiCorpAuthorityDestinationDirectories, f.cfg.HashiCorpTargetStateDirectories); err != nil {
		t.Fatalf("synthetic opened-root shape is invalid: %v", err)
	}
	inventory, err := clusterauthority.InspectHashiCorpTargetState(f.target, f.cfg.HashiCorpTargetStateDirectories, time.Date(2026, 12, 3, 10, 0, 1, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	digest, err := clusterauthority.HashiCorpTargetStateInventorySHA256(f.target, inventory)
	if err != nil {
		t.Fatal(err)
	}
	if err := clusterauthority.PublishHashiCorpTargetStateInventory(f.cfg.HashiCorpTargetInventoryPath, f.target, inventory); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_INVENTORY_SHA256", digest)
	state.Phase, state.StartAttempted = migrationRolloutPhaseTarget, true
	if err := writeMigrationRolloutState(f.cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}

	return f, r, inventory
}

func TestMigrationRolloutSyntheticOpenedWholeRootRollbackKeepsUnopenedSeedLane(t *testing.T) {
	f := syntheticFreshRolloutRootFixture(t)
	f.cfg.RollbackCommand = []string{os.Args[0], "-test.run=^TestMigrationRolloutOpenedRootRollbackCommandHelper$"}
	t.Setenv("CPFS_MIGRATION_TEST_OPENED_ROLLBACK_HELPER", "1")
	t.Setenv("CPFS_MIGRATION_TEST_OPENED_ROLLBACK_SOURCE", f.cfg.AuthoritySourceDirectory)
	t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_ACCEPTED_WRITES", "0")
	t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_SERVING", "0")
	t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_PROOF_VERSION", "2")
	t.Setenv("CPFS_MIGRATION_TEST_ROLLBACK_INVENTORY_SHA256", "")
	r, err := NewMigrationRollout(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if done, err := r.Step(t.Context()); err != nil || done {
		t.Fatalf("initialize unopened synthetic seed: done=%t err=%v", done, err)
	}
	if err := r.Rollback(t.Context()); err != nil {
		t.Fatalf("unopened seed lost original rollback lane: %v", err)
	}
	status, exists, err := r.Status()
	if err != nil || !exists || status.Phase != migrationRolloutPhaseClosed {
		t.Fatalf("unopened seed final state: exists=%t status=%+v err=%v", exists, status, err)
	}
	for _, member := range f.target.Members {
		if _, err := os.Lstat(f.cfg.HashiCorpAuthorityDestinationDirectories[member.NodeID]); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("unopened root %q remains: %v", member.NodeID, err)
		}
		if _, err := os.Lstat(f.cfg.HashiCorpAuthorityQuarantineDirectories[member.NodeID]); err != nil {
			t.Errorf("unopened root %q lost original root quarantine: %v", member.NodeID, err)
		}
		detached := filepath.Join(f.cfg.HashiCorpTargetQuarantineDirectory, hashicorpStateNodeSuffixForTest(member.NodeID))
		if _, err := os.Lstat(filepath.Join(detached, "raft.db")); err != nil {
			t.Errorf("unopened seed %q lost original separate state quarantine: %v", member.NodeID, err)
		}
	}
}
