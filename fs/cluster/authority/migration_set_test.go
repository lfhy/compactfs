package authority

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func newAuthorityMigrationSetFixture(t *testing.T, epochs ...uint64) (AuthorityMigrationSet, []AuthorityMigrationManifest) {
	t.Helper()
	root := t.TempDir()
	set := AuthorityMigrationSet{
		Format: authorityMigrationSetFormat, FormatVersion: authorityMigrationSetFormatVersion,
		Destination: MigrationEngine{Engine: EngineHashiCorpRaft, Version: EngineVersionV1},
	}
	manifests := make([]AuthorityMigrationManifest, 0, 3)
	for index := 0; index < 3; index++ {
		id := "meta-" + string(rune('1'+index))
		source := filepath.Join(root, "source", id, "authority")
		cfg := engineTestConfig(source, pairedConsensusEngine)
		cfg.NodeID = "node-" + string(rune('1'+index))
		cfg.PeerNodeID = "peer-" + string(rune('1'+index))
		if len(epochs) != 0 {
			cfg.Epoch = epochs[index]
		}
		writeLegacyAuthorityDatabase(t, cfg, "")
		if err := writeEngineIdentity(source, engineIdentityFor(pairedConsensusEngine), nil); err != nil {
			t.Fatal(err)
		}
		manifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 12, 10, 12, 0, index, 0, time.UTC))
		if err != nil {
			t.Fatal(err)
		}
		manifests = append(manifests, manifest)
		set.Members = append(set.Members, AuthorityMigrationSetMember{
			ID: id, Source: source,
			Destination: filepath.Join(root, "destination", id, "authority"),
			Quarantine:  filepath.Join(root, "quarantine", id),
		})
	}
	return set, manifests
}

func authorityMigrationSetMemberActions(t *testing.T, result AuthorityMigrationSetResult) map[string]string {
	t.Helper()
	actions := make(map[string]string, len(result.Members))
	for _, member := range result.Members {
		actions[member.ID] = member.Action
	}
	return actions
}

func TestAuthorityMigrationSetPrepareAdoptsAndRollsBack(t *testing.T) {
	set, _ := newAuthorityMigrationSetFixture(t)
	sourceSHAs := make(map[string]string, len(set.Members))
	for _, member := range set.Members {
		sourceSHAs[member.ID] = testFileSHA256(t, filepath.Join(member.Source, authorityDatabaseFileName))
	}
	prepared, err := PrepareAuthorityMigrationSet(set)
	if err != nil {
		t.Fatal(err)
	}
	if prepared.Mode != "prepare" || len(prepared.Members) != 3 || prepared.SetDigest == "" {
		t.Fatalf("unexpected prepare result: %+v", prepared)
	}
	if actions := authorityMigrationSetMemberActions(t, prepared); actions["meta-1"] != "prepared" || actions["meta-2"] != "prepared" || actions["meta-3"] != "prepared" {
		t.Fatalf("unexpected prepare actions: %+v", actions)
	}
	destinationSHAs := make(map[string]string, len(prepared.Members))
	for _, member := range prepared.Members {
		if _, err := os.Stat(filepath.Join(member.Destination, authorityDatabaseFileName)); err != nil {
			t.Fatalf("member %s destination database: %v", member.ID, err)
		}
		if _, err := os.Stat(filepath.Join(member.Destination, authorityMigrationFile)); err != nil {
			t.Fatalf("member %s destination manifest: %v", member.ID, err)
		}
		destinationSHAs[member.ID] = testFileSHA256(t, filepath.Join(member.Destination, authorityDatabaseFileName))
	}
	adopted, err := PrepareAuthorityMigrationSet(set)
	if err != nil {
		t.Fatal(err)
	}
	if actions := authorityMigrationSetMemberActions(t, adopted); actions["meta-1"] != "adopted" || actions["meta-2"] != "adopted" || actions["meta-3"] != "adopted" {
		t.Fatalf("unexpected adopted actions: %+v", actions)
	}
	for _, member := range adopted.Members {
		if digest := testFileSHA256(t, filepath.Join(member.Destination, authorityDatabaseFileName)); digest != destinationSHAs[member.ID] {
			t.Fatalf("member %s adopted destination changed bytes", member.ID)
		}
	}
	rolledBack, err := RollbackAuthorityMigrationSet(set)
	if err != nil {
		t.Fatal(err)
	}
	if actions := authorityMigrationSetMemberActions(t, rolledBack); actions["meta-1"] != "rolled-back" || actions["meta-2"] != "rolled-back" || actions["meta-3"] != "rolled-back" {
		t.Fatalf("unexpected rollback actions: %+v", actions)
	}
	quarantineSHAs := make(map[string]string, len(rolledBack.Members))
	for _, member := range rolledBack.Members {
		if _, err := os.Stat(member.Destination); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("member %s destination survived rollback: %v", member.ID, err)
		}
		if _, err := os.Stat(filepath.Join(member.Quarantine, authorityDatabaseFileName)); err != nil {
			t.Fatalf("member %s quarantine database: %v", member.ID, err)
		}
		quarantineSHAs[member.ID] = testFileSHA256(t, filepath.Join(member.Quarantine, authorityDatabaseFileName))
	}
	repeated, err := RollbackAuthorityMigrationSet(set)
	if err != nil {
		t.Fatal(err)
	}
	if actions := authorityMigrationSetMemberActions(t, repeated); actions["meta-1"] != "already-quarantined" || actions["meta-2"] != "already-quarantined" || actions["meta-3"] != "already-quarantined" {
		t.Fatalf("unexpected repeated rollback actions: %+v", actions)
	}
	for _, member := range repeated.Members {
		if digest := testFileSHA256(t, filepath.Join(member.Quarantine, authorityDatabaseFileName)); digest != quarantineSHAs[member.ID] {
			t.Fatalf("member %s repeated rollback changed quarantine bytes", member.ID)
		}
	}
	for _, member := range set.Members {
		if digest := testFileSHA256(t, filepath.Join(member.Source, authorityDatabaseFileName)); digest != sourceSHAs[member.ID] {
			t.Fatalf("member %s source changed across set lifecycle", member.ID)
		}
	}
}

func TestAuthorityMigrationSetRejectsMixedCutsAfterIndependentPublish(t *testing.T) {
	set, _ := newAuthorityMigrationSetFixture(t, 7, 8, 7)
	prepared, err := PrepareAuthorityMigrationSet(set)
	if !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("mixed-cut prepare err=%v, want ErrMigrationMismatch", err)
	}
	if len(prepared.Members) != 3 {
		t.Fatalf("mixed-cut prepare did not retain all member results: %+v", prepared.Members)
	}
	for _, member := range set.Members {
		if _, statErr := os.Stat(filepath.Join(member.Destination, authorityDatabaseFileName)); statErr != nil {
			t.Fatalf("member %s independent destination was not published: %v", member.ID, statErr)
		}
	}
	rolledBack, err := RollbackAuthorityMigrationSet(set)
	if !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("mixed-cut rollback err=%v, want ErrMigrationMismatch", err)
	}
	if len(rolledBack.Members) != 3 {
		t.Fatalf("mixed-cut rollback did not retain all member results: %+v", rolledBack.Members)
	}
	for _, member := range set.Members {
		if _, statErr := os.Stat(filepath.Join(member.Quarantine, authorityDatabaseFileName)); statErr != nil {
			t.Fatalf("member %s independent quarantine was not published: %v", member.ID, statErr)
		}
	}
}

func TestAuthorityMigrationSetRejectsOverlapDuplicateAndUnknownFields(t *testing.T) {
	set, _ := newAuthorityMigrationSetFixture(t)
	overlap := set
	overlap.Members = append([]AuthorityMigrationSetMember(nil), set.Members...)
	overlap.Members[1].Source = overlap.Members[0].Destination
	if err := ValidateAuthorityMigrationSet(overlap); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("overlap err=%v", err)
	}
	duplicate := set
	duplicate.Members = append([]AuthorityMigrationSetMember(nil), set.Members...)
	duplicate.Members[1].ID = duplicate.Members[0].ID
	if err := ValidateAuthorityMigrationSet(duplicate); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("duplicate id err=%v", err)
	}
	root := t.TempDir()
	path := filepath.Join(root, "set.json")
	body := `{"format":"compactfs-authority-migration-set","format_version":1,"destination":{"engine":"hashicorp-raft","engine_version":1},"members":[{"id":"meta-1","source":"source/authority","destination":"destination/authority","quarantine":"quarantine","extra":true}]}`
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadAuthorityMigrationSet(path); err == nil || !strings.Contains(err.Error(), "unknown field") {
		t.Fatalf("unknown field err=%v", err)
	}
	body = `{"format":"compactfs-authority-migration-set","format_version":1,"destination":{"engine":"hashicorp-raft","engine_version":1},"members":[{"id":"meta-1","source":"source/authority","destination":"destination/authority","quarantine":"quarantine"}]}`
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadAuthorityMigrationSet(path)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Members[0].Source != filepath.Join(root, "source", "authority") || loaded.Members[0].Destination != filepath.Join(root, "destination", "authority") {
		t.Fatalf("relative member paths were not resolved against the set file: %+v", loaded.Members[0])
	}
}

func TestAuthorityMigrationSetResumesAfterStagingRecovery(t *testing.T) {
	set, manifests := newAuthorityMigrationSetFixture(t)
	first := set.Members[0]
	if _, err := ExecuteAuthorityMigration(first.Source, first.Destination, EngineHashiCorpRaft); err != nil {
		t.Fatal(err)
	}
	second := set.Members[1]
	stage := second.Destination + ".compactfs-migration-" + manifests[1].MigrationID
	if err := os.MkdirAll(stage, 0o700); err != nil {
		t.Fatal(err)
	}
	partial := filepath.Join(stage, ".authority.db.tmp")
	if err := os.WriteFile(partial, []byte("partial staging residue"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := PrepareAuthorityMigrationSet(set); err == nil || !strings.Contains(err.Error(), "meta-2") {
		t.Fatalf("staging collision err=%v", err)
	}
	if body, err := os.ReadFile(partial); err != nil || string(body) != "partial staging residue" {
		t.Fatalf("staging residue changed: %q %v", body, err)
	}
	archive := stage + ".interrupted-test"
	if _, err := QuarantineIncompleteAuthorityMigrationStaging(second.Source, second.Destination, EngineHashiCorpRaft, archive); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("staging residue survived recovery: %v", err)
	}
	resumed, err := PrepareAuthorityMigrationSet(set)
	if err != nil {
		t.Fatal(err)
	}
	actions := authorityMigrationSetMemberActions(t, resumed)
	if actions["meta-1"] != "adopted" || actions["meta-2"] != "prepared" || actions["meta-3"] != "prepared" {
		t.Fatalf("unexpected resumed actions: %+v", actions)
	}
}

func TestAuthorityMigrationSetRejectsSymlinkAndTrailingJSON(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "target.json")
	body, err := json.Marshal(AuthorityMigrationSet{
		Format: authorityMigrationSetFormat, FormatVersion: authorityMigrationSetFormatVersion,
		Destination: MigrationEngine{Engine: EngineHashiCorpRaft, Version: EngineVersionV1},
		Members: []AuthorityMigrationSetMember{{
			ID: "meta-1", Source: filepath.Join(root, "source"),
			Destination: filepath.Join(root, "destination"), Quarantine: filepath.Join(root, "quarantine"),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(target, body, 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "set.json")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadAuthorityMigrationSet(link); err == nil {
		t.Fatal("symlinked migration set was accepted")
	}
	if err := os.Remove(link); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(link, append(body, []byte(" {}")...), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadAuthorityMigrationSet(link); err == nil {
		t.Fatal("migration set with trailing JSON was accepted")
	}
}
