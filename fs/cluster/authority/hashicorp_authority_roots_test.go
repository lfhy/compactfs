package authority

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPrepareHashiCorpAuthorityRootSetStagesFreshRootsAndRollsBack(t *testing.T) {
	root, source, authorityManifest, target := hashicorpAuthorityRootSetFixture(t)
	destinations := make(map[string]string, len(target.Members))
	for _, member := range target.Members {
		destinations[member.NodeID] = filepath.Join(root, "dest", member.NodeID)
	}
	quarantine := filepath.Join(root, "quarantine")
	if err := PrepareHashiCorpAuthorityRootSet(source, target, destinations, quarantine); err != nil {
		t.Fatal(err)
	}
	for _, member := range target.Members {
		directory := destinations[member.NodeID]
		got, err := LoadAuthorityMigrationManifest(directory)
		if err != nil || !sameMigrationIdentity(got, authorityManifest) {
			t.Fatalf("member %s migration=%+v err=%v", member.NodeID, got, err)
		}
		gotTarget, err := LoadHashiCorpTargetManifest(HashiCorpTargetManifestPath(directory))
		if err != nil || gotTarget.TargetDigest != target.TargetDigest {
			t.Fatalf("member %s target=%+v err=%v", member.NodeID, gotTarget, err)
		}
		for _, name := range []string{authorityDatabaseFileName, authorityEngineFile} {
			if _, err := os.Lstat(filepath.Join(directory, name)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("fresh member %s contains %s: %v", member.NodeID, name, err)
			}
		}
	}
	if err := ValidateHashiCorpAuthorityRootSet(target, authorityManifest, destinations); err != nil {
		t.Fatalf("fresh root set validator rejected staged roots: %v", err)
	}
	if err := os.WriteFile(filepath.Join(destinations[target.Members[0].NodeID], authorityDatabaseFileName), []byte("must-not-exist"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateHashiCorpAuthorityRootSet(target, authorityManifest, destinations); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("fresh root set validator accepted authority database: %v", err)
	}
	if err := os.Remove(filepath.Join(destinations[target.Members[0].NodeID], authorityDatabaseFileName)); err != nil {
		t.Fatal(err)
	}
	// Exact retries are no-replace and leave the canonical bytes unchanged.
	if err := PrepareHashiCorpAuthorityRootSet(source, target, destinations, quarantine); err != nil {
		t.Fatalf("idempotent retry: %v", err)
	}
	if err := os.Mkdir(filepath.Join(destinations[target.Members[0].NodeID], hashicorpStateDirName), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(destinations[target.Members[0].NodeID], "first-start-sidecar.json"), []byte("sidecar"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := RollbackHashiCorpAuthorityRootSet(target, authorityManifest, destinations, quarantine); err != nil {
		t.Fatal(err)
	}
	for _, member := range target.Members {
		if _, err := os.Lstat(destinations[member.NodeID]); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("member %s remains after rollback: %v", member.NodeID, err)
		}
		if _, err := os.Lstat(filepath.Join(quarantine, hashicorpStateNodeSuffix(member.NodeID))); err != nil {
			t.Fatalf("member %s was not quarantined: %v", member.NodeID, err)
		}
	}
	if err := RollbackHashiCorpAuthorityRootSet(target, authorityManifest, destinations, quarantine); err != nil {
		t.Fatalf("idempotent rollback: %v", err)
	}
}

func TestPrepareHashiCorpAuthorityRootSetResumesInterruptedPublication(t *testing.T) {
	root, source, authorityManifest, target := hashicorpAuthorityRootSetFixture(t)
	destinations := make(map[string]string, len(target.Members))
	for _, member := range target.Members {
		destinations[member.NodeID] = filepath.Join(root, "dest", member.NodeID)
	}
	quarantine := filepath.Join(root, "quarantine")
	if err := PrepareHashiCorpAuthorityRootSet(source, target, destinations, quarantine); err != nil {
		t.Fatal(err)
	}

	first := target.Members[0].NodeID
	second := target.Members[1].NodeID
	third := target.Members[2].NodeID
	firstMigration := readAuthorityRootSetTestFile(t, filepath.Join(destinations[first], authorityMigrationFile))
	firstTarget := readAuthorityRootSetTestFile(t, filepath.Join(destinations[first], hashicorpTargetManifestFile))
	sourceDatabase := readAuthorityRootSetTestFile(t, filepath.Join(source, authorityDatabaseFileName))
	stage := hashicorpAuthorityRootStagePath(destinations[second], authorityManifest.MigrationID, second)
	if err := os.Rename(destinations[second], stage); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(destinations[third]); err != nil {
		t.Fatal(err)
	}

	// This state models a process stopped after publishing member-a and member-b
	// to their deterministic staging path, before member-c was staged or either
	// remaining destination was published. Retry must preserve the completed root
	// and adopt only the exact manifest-only staging evidence.
	if err := PrepareHashiCorpAuthorityRootSet(source, target, destinations, quarantine); err != nil {
		t.Fatalf("resume interrupted root-set publication: %v", err)
	}
	if got := readAuthorityRootSetTestFile(t, filepath.Join(destinations[first], authorityMigrationFile)); string(got) != string(firstMigration) {
		t.Fatal("resume rewrote the already published migration manifest")
	}
	if got := readAuthorityRootSetTestFile(t, filepath.Join(destinations[first], hashicorpTargetManifestFile)); string(got) != string(firstTarget) {
		t.Fatal("resume rewrote the already published target manifest")
	}
	if got := readAuthorityRootSetTestFile(t, filepath.Join(source, authorityDatabaseFileName)); string(got) != string(sourceDatabase) {
		t.Fatal("resume changed the stopped source database")
	}
	if _, err := os.Lstat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("adopted staging root remains after publication: %v", err)
	}
	for _, member := range target.Members {
		if err := validateHashiCorpAuthorityRoot(destinations[member.NodeID], authorityManifest, target); err != nil {
			t.Fatalf("resumed root %q is invalid: %v", member.NodeID, err)
		}
	}
	if err := ValidateHashiCorpAuthorityRootSet(target, authorityManifest, destinations); err != nil {
		t.Fatalf("resumed root set is invalid: %v", err)
	}
}

func TestPrepareHashiCorpAuthorityRootSetRejectsAmbiguousOrDriftedStaging(t *testing.T) {
	root, source, authorityManifest, target := hashicorpAuthorityRootSetFixture(t)
	destinations := make(map[string]string, len(target.Members))
	for _, member := range target.Members {
		destinations[member.NodeID] = filepath.Join(root, "dest", member.NodeID)
	}
	quarantine := filepath.Join(root, "quarantine")
	if err := PrepareHashiCorpAuthorityRootSet(source, target, destinations, quarantine); err != nil {
		t.Fatal(err)
	}
	first := target.Members[0].NodeID
	second := target.Members[1].NodeID
	third := target.Members[2].NodeID
	firstMigration := readAuthorityRootSetTestFile(t, filepath.Join(destinations[first], authorityMigrationFile))
	sourceDatabase := readAuthorityRootSetTestFile(t, filepath.Join(source, authorityDatabaseFileName))
	stage := hashicorpAuthorityRootStagePath(destinations[second], authorityManifest.MigrationID, second)
	if err := os.Rename(destinations[second], stage); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(destinations[third]); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(HashiCorpTargetManifestPath(stage), []byte("{\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := PrepareHashiCorpAuthorityRootSet(source, target, destinations, quarantine); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("drifted staging root err=%v, want ErrMigrationMismatch", err)
	}
	if got := readAuthorityRootSetTestFile(t, filepath.Join(destinations[first], authorityMigrationFile)); string(got) != string(firstMigration) {
		t.Fatal("failed resume rewrote the completed root")
	}
	if got := readAuthorityRootSetTestFile(t, filepath.Join(source, authorityDatabaseFileName)); string(got) != string(sourceDatabase) {
		t.Fatal("failed resume changed the stopped source")
	}
	if _, err := os.Lstat(destinations[third]); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed resume created the missing destination: %v", err)
	}
	if _, err := os.Lstat(stage); err != nil {
		t.Fatalf("failed resume removed drifted staging evidence: %v", err)
	}

	// A destination plus its deterministic staging entry is ambiguous even when
	// both individually contain valid evidence. Do not guess which publication
	// won or delete either copy.
	if err := os.RemoveAll(stage); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(stage, 0700); err != nil {
		t.Fatal(err)
	}
	if err := PrepareHashiCorpAuthorityRootSet(source, target, destinations, quarantine); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("ambiguous destination/staging pair err=%v, want ErrMigrationMismatch", err)
	}
}

func readAuthorityRootSetTestFile(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestPrepareHashiCorpAuthorityRootSetRejectsUnsafeMapsAndDrift(t *testing.T) {
	root, source, _, target := hashicorpAuthorityRootSetFixture(t)
	base := func() map[string]string {
		result := make(map[string]string, len(target.Members))
		for _, member := range target.Members {
			result[member.NodeID] = filepath.Join(root, "roots", member.NodeID)
		}
		return result
	}
	quarantine := filepath.Join(root, "quarantine")
	for name, mutate := range map[string]func(map[string]string){
		"missing": func(m map[string]string) { delete(m, target.Members[0].NodeID) },
		"extra":   func(m map[string]string) { m["unknown"] = filepath.Join(root, "roots", "unknown") },
		"alias":   func(m map[string]string) { m[target.Members[1].NodeID] = m[target.Members[0].NodeID] },
		"overlap-source": func(m map[string]string) {
			m[target.Members[0].NodeID] = source
		},
	} {
		t.Run(name, func(t *testing.T) {
			if err := PrepareHashiCorpAuthorityRootSet(source, target, func() map[string]string { m := base(); mutate(m); return m }(), quarantine); !errors.Is(err, ErrMigrationMismatch) {
				t.Fatalf("err=%v, want ErrMigrationMismatch", err)
			}
		})
	}
	symlinkMap := base()
	real := filepath.Join(root, "real-root")
	if err := os.MkdirAll(real, 0700); err != nil {
		t.Fatal(err)
	}
	symlink := symlinkMap[target.Members[0].NodeID]
	if err := os.MkdirAll(filepath.Dir(symlink), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(real, symlink); err != nil {
		t.Fatal(err)
	}
	if err := PrepareHashiCorpAuthorityRootSet(source, target, symlinkMap, quarantine); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("symlink err=%v, want ErrMigrationMismatch", err)
	}
	partial := base()
	if err := os.MkdirAll(partial[target.Members[0].NodeID], 0700); err != nil {
		t.Fatal(err)
	}
	if err := PrepareHashiCorpAuthorityRootSet(source, target, partial, filepath.Join(root, "partial-quarantine")); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("partial err=%v, want ErrMigrationMismatch", err)
	}
	if err := os.Remove(symlink); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(real); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(source, authorityMigrationFile)); err != nil {
		t.Fatal(err)
	}
	if err := PrepareHashiCorpAuthorityRootSet(source, target, base(), filepath.Join(root, "drift-quarantine")); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("source drift err=%v, want ErrMigrationRequired", err)
	}
}

func TestRollbackHashiCorpAuthorityRootSetToQuarantinesResumesPartialRename(t *testing.T) {
	root, source, authorityManifest, target := hashicorpAuthorityRootSetFixture(t)
	destinations := make(map[string]string, len(target.Members))
	quarantines := make(map[string]string, len(target.Members))
	for _, member := range target.Members {
		destinations[member.NodeID] = filepath.Join(root, "dest", member.NodeID)
		quarantines[member.NodeID] = filepath.Join(root, "quarantine", member.NodeID)
	}
	if err := PrepareHashiCorpAuthorityRootSet(source, target, destinations, filepath.Join(root, "staging-quarantine")); err != nil {
		t.Fatal(err)
	}
	badQuarantines := make(map[string]string, len(quarantines))
	for nodeID, path := range quarantines {
		badQuarantines[nodeID] = path
	}
	badQuarantines[target.Members[1].NodeID] = destinations[target.Members[0].NodeID]
	if err := RollbackHashiCorpAuthorityRootSetToQuarantines(source, target, authorityManifest, destinations, badQuarantines); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("cross-member quarantine overlap accepted: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(quarantines[target.Members[0].NodeID]), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(destinations[target.Members[0].NodeID], quarantines[target.Members[0].NodeID]); err != nil {
		t.Fatal(err)
	}
	if err := RollbackHashiCorpAuthorityRootSetToQuarantines(source, target, authorityManifest, destinations, quarantines); err != nil {
		t.Fatalf("partial fresh-root rollback failed: %v", err)
	}
	for _, member := range target.Members {
		if _, err := os.Lstat(destinations[member.NodeID]); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("destination %s remains after rollback: %v", member.NodeID, err)
		}
		if _, err := os.Lstat(quarantines[member.NodeID]); err != nil {
			t.Fatalf("quarantine %s missing after rollback: %v", member.NodeID, err)
		}
	}
	if err := RollbackHashiCorpAuthorityRootSetToQuarantines(source, target, authorityManifest, destinations, quarantines); err != nil {
		t.Fatalf("idempotent partial rollback failed: %v", err)
	}
}

func hashicorpAuthorityRootSetFixture(t *testing.T) (root, source string, authorityManifest AuthorityMigrationManifest, target HashiCorpTargetManifest) {
	t.Helper()
	root = t.TempDir()
	source = filepath.Join(root, "source")
	a, err := Open(Config{Directory: source, ClusterID: "root-set-cluster", NodeID: "source", PeerNodeID: "raft:source", Incarnation: "root-set-incarnation", Epoch: 3, Role: Follower, Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1, Weighted: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	authorityManifest, err = PlanAuthorityMigrationTo(source, EngineHashiCorpRaft, time.Date(2026, 12, 3, 8, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	members := []HashiCorpTargetMember{
		{NodeID: "member-a", Address: "127.0.0.1:24001", PeerNodeID: "raft:member-a", Incarnation: "root-set-a", Epoch: authorityManifest.Source.Epoch, CertificateFingerprint: strings.Repeat("a", 64)},
		{NodeID: "member-b", Address: "127.0.0.1:24002", PeerNodeID: "raft:member-b", Incarnation: "root-set-b", Epoch: authorityManifest.Source.Epoch, CertificateFingerprint: strings.Repeat("b", 64)},
		{NodeID: "member-c", Address: "127.0.0.1:24003", PeerNodeID: "raft:member-c", Incarnation: "root-set-c", Epoch: authorityManifest.Source.Epoch, CertificateFingerprint: strings.Repeat("c", 64)},
	}
	target, err = NewHashiCorpTargetManifest(authorityManifest, authorityManifest.Source.ClusterID, "root-set-group", 4, authorityManifest.Source.Epoch, members, time.Date(2026, 12, 3, 8, 0, 1, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	return root, source, authorityManifest, target
}
