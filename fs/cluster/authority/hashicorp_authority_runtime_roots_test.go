package authority

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func openedHashiCorpAuthorityRootSetFixture(t *testing.T) (AuthorityMigrationManifest, HashiCorpTargetManifest, map[string]string, map[string]string) {
	t.Helper()
	root, source, authorityManifest, target := hashicorpAuthorityRootSetFixture(t)
	destinations := make(map[string]string, len(target.Members))
	stateDirectories := make(map[string]string, len(target.Members))
	for _, member := range target.Members {
		destination := filepath.Join(root, "opened", member.NodeID)
		destinations[member.NodeID] = destination
		stateDirectories[member.NodeID] = filepath.Join(destination, hashicorpStateDirName)
	}
	if err := PrepareHashiCorpAuthorityRootSet(source, target, destinations, filepath.Join(root, "root-set-quarantine")); err != nil {
		t.Fatal(err)
	}
	for _, member := range target.Members {
		destination := destinations[member.NodeID]
		if err := writeEngineIdentity(destination, engineIdentityFor(hashicorpConsensusEngine), nil); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(destination, authorityDatabaseFileName), []byte("opened-authority-db"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(stateDirectories[member.NodeID], 0700); err != nil {
			t.Fatal(err)
		}
		writeInventoryStateMember(t, stateDirectories[member.NodeID], target, member)
	}
	return authorityManifest, target, destinations, stateDirectories
}

func TestValidateHashiCorpAuthorityRuntimeRootSetAcceptsOpenedRoots(t *testing.T) {
	authorityManifest, target, destinations, stateDirectories := openedHashiCorpAuthorityRootSetFixture(t)
	if err := ValidateHashiCorpAuthorityRootSet(target, authorityManifest, destinations); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("fresh root validator accepted opened authority.db/marker: %v", err)
	}
	if err := ValidateHashiCorpAuthorityRuntimeRootSet(target, authorityManifest, destinations, stateDirectories); err != nil {
		t.Fatalf("opened runtime root validator rejected complete roots: %v", err)
	}
}

func TestValidateHashiCorpAuthorityRuntimeRootSetRejectsIdentityDatabaseAndPathDrift(t *testing.T) {
	t.Run("wrong-marker", func(t *testing.T) {
		authorityManifest, target, destinations, stateDirectories := openedHashiCorpAuthorityRootSetFixture(t)
		member := target.Members[0].NodeID
		raw, err := json.Marshal(engineIdentityFor(weightedConsensusEngine))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(destinations[member], authorityEngineFile), raw, 0600); err != nil {
			t.Fatal(err)
		}
		if err := ValidateHashiCorpAuthorityRuntimeRootSet(target, authorityManifest, destinations, stateDirectories); !errors.Is(err, ErrMigrationMismatch) {
			t.Fatalf("wrong Authority engine marker accepted: %v", err)
		}
	})

	t.Run("empty-authority-db", func(t *testing.T) {
		authorityManifest, target, destinations, stateDirectories := openedHashiCorpAuthorityRootSetFixture(t)
		member := target.Members[0].NodeID
		if err := os.Truncate(filepath.Join(destinations[member], authorityDatabaseFileName), 0); err != nil {
			t.Fatal(err)
		}
		if err := ValidateHashiCorpAuthorityRuntimeRootSet(target, authorityManifest, destinations, stateDirectories); !errors.Is(err, ErrMigrationMismatch) {
			t.Fatalf("empty authority.db accepted: %v", err)
		}
	})

	t.Run("state-path-drift", func(t *testing.T) {
		authorityManifest, target, destinations, stateDirectories := openedHashiCorpAuthorityRootSetFixture(t)
		member := target.Members[0].NodeID
		drifted := filepath.Join(destinations[member], "hashicorp-drift")
		if err := os.MkdirAll(drifted, 0700); err != nil {
			t.Fatal(err)
		}
		stateDirectories[member] = drifted
		if err := ValidateHashiCorpAuthorityRuntimeRootSet(target, authorityManifest, destinations, stateDirectories); !errors.Is(err, ErrMigrationMismatch) {
			t.Fatalf("state path outside root/hashicorp accepted: %v", err)
		}
	})
}

// These mutations exercise the root-set boundary rather than reproducing the
// individual JSON/HashiCorp inventory decoder tests. Every unmodified member
// keeps a complete opened root, and every rejected layout remains on disk.
func TestValidateHashiCorpAuthorityRuntimeRootSetRejectsUnsafeOpenedRootSets(t *testing.T) {
	type mutateRootSet func(*testing.T, AuthorityMigrationManifest, HashiCorpTargetManifest, map[string]string, map[string]string)
	firstRootPath := func(target HashiCorpTargetManifest, destinations map[string]string, name string) string {
		return filepath.Join(destinations[target.Members[0].NodeID], name)
	}
	remove := func(t *testing.T, path string) {
		t.Helper()
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}
	symlinkExisting := func(t *testing.T, path string) {
		t.Helper()
		backing := path + "-backing"
		if err := os.Rename(path, backing); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(backing, path); err != nil {
			t.Fatal(err)
		}
	}
	writeCanonical := func(t *testing.T, path string, value any) {
		t.Helper()
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	cases := []struct {
		name   string
		mutate mutateRootSet
	}{
		{"missing-authority-db", func(t *testing.T, _ AuthorityMigrationManifest, target HashiCorpTargetManifest, destinations, _ map[string]string) {
			remove(t, firstRootPath(target, destinations, authorityDatabaseFileName))
		}},
		{"symlink-authority-db", func(t *testing.T, _ AuthorityMigrationManifest, target HashiCorpTargetManifest, destinations, _ map[string]string) {
			symlinkExisting(t, firstRootPath(target, destinations, authorityDatabaseFileName))
		}},
		{"directory-authority-db", func(t *testing.T, _ AuthorityMigrationManifest, target HashiCorpTargetManifest, destinations, _ map[string]string) {
			path := firstRootPath(target, destinations, authorityDatabaseFileName)
			remove(t, path)
			if err := os.Mkdir(path, 0700); err != nil {
				t.Fatal(err)
			}
		}},
		{"missing-marker", func(t *testing.T, _ AuthorityMigrationManifest, target HashiCorpTargetManifest, destinations, _ map[string]string) {
			remove(t, firstRootPath(target, destinations, authorityEngineFile))
		}},
		{"noncanonical-marker", func(t *testing.T, _ AuthorityMigrationManifest, target HashiCorpTargetManifest, destinations, _ map[string]string) {
			path := firstRootPath(target, destinations, authorityEngineFile)
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, append(raw, '\n'), 0600); err != nil {
				t.Fatal(err)
			}
		}},
		{"symlink-marker", func(t *testing.T, _ AuthorityMigrationManifest, target HashiCorpTargetManifest, destinations, _ map[string]string) {
			symlinkExisting(t, firstRootPath(target, destinations, authorityEngineFile))
		}},
		{"symlink-root", func(t *testing.T, _ AuthorityMigrationManifest, target HashiCorpTargetManifest, destinations, _ map[string]string) {
			symlinkExisting(t, destinations[target.Members[0].NodeID])
		}},
		{"symlink-root-ancestor", func(t *testing.T, _ AuthorityMigrationManifest, target HashiCorpTargetManifest, destinations, _ map[string]string) {
			symlinkExisting(t, filepath.Dir(destinations[target.Members[0].NodeID]))
		}},
		{"symlink-nested-state", func(t *testing.T, _ AuthorityMigrationManifest, target HashiCorpTargetManifest, _ map[string]string, stateDirectories map[string]string) {
			symlinkExisting(t, stateDirectories[target.Members[0].NodeID])
		}},
		{"missing-root-member", func(_ *testing.T, _ AuthorityMigrationManifest, target HashiCorpTargetManifest, destinations, _ map[string]string) {
			delete(destinations, target.Members[0].NodeID)
		}},
		{"extra-root-member", func(t *testing.T, _ AuthorityMigrationManifest, _ HashiCorpTargetManifest, destinations, _ map[string]string) {
			destinations["unknown-member"] = t.TempDir()
		}},
		{"overlapping-roots", func(_ *testing.T, _ AuthorityMigrationManifest, target HashiCorpTargetManifest, destinations, _ map[string]string) {
			destinations[target.Members[1].NodeID] = filepath.Join(destinations[target.Members[0].NodeID], "nested-root")
		}},
		{"wrong-canonical-authority", func(t *testing.T, authorityManifest AuthorityMigrationManifest, target HashiCorpTargetManifest, destinations, _ map[string]string) {
			authorityManifest.Source.NodeID += "-other"
			authorityManifest.MigrationID = migrationIdentity(authorityManifest.Source, authorityManifest.destinationEngine())
			var err error
			authorityManifest.SourceDigest, err = migrationSourceDigest(authorityManifest.Source)
			if err != nil {
				t.Fatal(err)
			}
			if err := authorityManifest.validate(); err != nil {
				t.Fatalf("negative Authority manifest must remain valid: %v", err)
			}
			writeCanonical(t, firstRootPath(target, destinations, authorityMigrationFile), authorityManifest)
		}},
		{"wrong-canonical-target", func(t *testing.T, _ AuthorityMigrationManifest, target HashiCorpTargetManifest, destinations, _ map[string]string) {
			path := HashiCorpTargetManifestPath(destinations[target.Members[0].NodeID])
			target.Generation++
			var err error
			target.TargetDigest, err = hashicorpTargetDigest(target)
			if err != nil {
				t.Fatal(err)
			}
			if err := ValidateHashiCorpTargetManifest(target); err != nil {
				t.Fatalf("negative target manifest must remain valid: %v", err)
			}
			writeCanonical(t, path, target)
		}},
		{"swapped-nested-members", func(t *testing.T, _ AuthorityMigrationManifest, target HashiCorpTargetManifest, _ map[string]string, stateDirectories map[string]string) {
			first := stateDirectories[target.Members[0].NodeID]
			second := stateDirectories[target.Members[1].NodeID]
			temporary := first + "-swap"
			if err := os.Rename(first, temporary); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(second, first); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(temporary, second); err != nil {
				t.Fatal(err)
			}
		}},
		{"initializing-bootstrap", func(t *testing.T, _ AuthorityMigrationManifest, target HashiCorpTargetManifest, _ map[string]string, stateDirectories map[string]string) {
			path := filepath.Join(stateDirectories[target.Members[0].NodeID], hashicorpBootstrapFile)
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			changed := bytes.Replace(raw, []byte(`"state":"complete"`), []byte(`"state":"initializing"`), 1)
			if bytes.Equal(changed, raw) {
				t.Fatal("fixture did not contain completed bootstrap marker")
			}
			if err := os.WriteFile(path, changed, 0600); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			authorityManifest, target, destinations, stateDirectories := openedHashiCorpAuthorityRootSetFixture(t)
			tc.mutate(t, authorityManifest, target, destinations, stateDirectories)
			if err := ValidateHashiCorpAuthorityRuntimeRootSet(target, authorityManifest, destinations, stateDirectories); !errors.Is(err, ErrMigrationMismatch) {
				t.Fatalf("unsafe %s root set accepted: %v", tc.name, err)
			}
		})
	}
}
