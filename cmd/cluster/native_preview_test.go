package clusterruntime

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils"
)

func nativePreviewTestCut() NativeMigrationCut {
	return NativeMigrationCut{
		ClusterID: "cluster-a", NodeID: "meta-1", Incarnation: "inc-a", Epoch: 3,
		Last: 11, Committed: 11, Applied: 11,
		HeadHash: strings.Repeat("a", 64), AuthorityDigest: strings.Repeat("b", 64),
	}
}

func TestPreviewNativeMigrationMatchesStoppedPlanWithoutSourceLock(t *testing.T) {
	directory := t.TempDir()
	source := filepath.Join(directory, "domain.db")
	payload := make([]byte, 8192)
	for i := range payload {
		payload[i] = byte(i*13 + 7)
	}
	if err := os.WriteFile(source, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	cut := nativePreviewTestCut()
	specs := []NativeMigrationDomainSpec{{Name: "domain", SourcePath: source, Target: "domain.db", Applied: 11}}
	release, err := utils.LockState(source)
	if err != nil {
		t.Fatalf("hold the stopped-source lock: %v", err)
	}
	preview, raw, err := PreviewNativeMigration(cut, specs, time.Unix(1_800_000_000, 0))
	if err != nil {
		t.Fatalf("preview under an exclusive source lock: %v", err)
	}
	if preview.MigrationID == "" || len(raw) == 0 || preview.Source != cut || len(preview.Domains) != 1 {
		t.Fatalf("preview did not produce a canonical manifest: %+v", preview)
	}
	manifestPath := filepath.Join(directory, "native-migration.json")
	if _, err := PlanNativeMigration(manifestPath, cut, specs, time.Unix(1_800_000_001, 0)); err == nil {
		t.Fatal("stopped-source plan accepted a source still owned by another process")
	}
	release()
	plan, err := PlanNativeMigration(manifestPath, cut, specs, time.Unix(1_800_000_002, 0))
	if err != nil {
		t.Fatalf("stopped-source plan: %v", err)
	}
	if plan.MigrationID != preview.MigrationID {
		t.Fatalf("stopped plan id %s differs from the live preview id %s", plan.MigrationID, preview.MigrationID)
	}
	if plan.Source != preview.Source || len(plan.Domains) != len(preview.Domains) ||
		plan.Domains[0].SHA256 != preview.Domains[0].SHA256 || plan.Domains[0].Size != preview.Domains[0].Size ||
		plan.Domains[0].Mode != preview.Domains[0].Mode {
		t.Fatalf("stopped plan did not reproduce the previewed native record: %+v vs %+v", plan.Domains, preview.Domains)
	}
	mutated := append([]byte(nil), payload...)
	mutated[0] ^= 0xff
	if err := os.WriteFile(source, mutated, 0o600); err != nil {
		t.Fatal(err)
	}
	changed, _, err := PreviewNativeMigration(cut, specs, time.Unix(1_800_000_003, 0))
	if err != nil {
		t.Fatal(err)
	}
	if changed.MigrationID == preview.MigrationID {
		t.Fatal("preview identity ignored a byte mutation")
	}
	if _, err := PlanNativeMigration(manifestPath, cut, specs, time.Unix(1_800_000_004, 0)); err == nil {
		t.Fatal("stopped plan silently replaced an existing different native identity")
	}
}

func TestPreviewNativeMigrationRejectsNonCanonicalRecords(t *testing.T) {
	directory := t.TempDir()
	source := filepath.Join(directory, "domain.db")
	if err := os.WriteFile(source, []byte("data"), 0o600); err != nil {
		t.Fatal(err)
	}
	cut := nativePreviewTestCut()
	cases := map[string][]NativeMigrationDomainSpec{
		"duplicate name": {
			{Name: "domain", SourcePath: source, Target: "a.db", Applied: 11},
			{Name: "domain", SourcePath: source, Target: "b.db", Applied: 11},
		},
		"duplicate target": {
			{Name: "a", SourcePath: source, Target: "same.db", Applied: 11},
			{Name: "b", SourcePath: source, Target: "same.db", Applied: 11},
		},
		"escaping target": {{Name: "a", SourcePath: source, Target: "../escape.db", Applied: 11}},
		"watermark ahead": {{Name: "a", SourcePath: source, Target: "a.db", Applied: 12}},
	}
	for name, specs := range cases {
		t.Run(name, func(t *testing.T) {
			if _, _, err := PreviewNativeMigration(cut, specs, time.Unix(1_800_000_000, 0)); err == nil {
				t.Fatal("invalid native preview record was accepted")
			}
		})
	}
	link := filepath.Join(directory, "link.db")
	if err := os.Symlink(source, link); err != nil {
		t.Fatal(err)
	}
	if _, _, err := PreviewNativeMigration(cut, []NativeMigrationDomainSpec{{Name: "a", SourcePath: link, Target: "a.db", Applied: 11}}, time.Unix(1_800_000_000, 0)); err == nil {
		t.Fatal("symlinked native preview source was accepted")
	}
}

func TestPublishMigrationSnapshotDomainIsNoReplaceAndIdempotent(t *testing.T) {
	directory := t.TempDir()
	output := filepath.Join(directory, "writerlease.snapshot.json")
	payload := []byte(`{"version":1,"domains":["writerlease"]}`)
	if err := publishMigrationSnapshotDomain(output, payload); err != nil {
		t.Fatal(err)
	}
	info, err := os.Lstat(output)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
		t.Fatalf("materialized domain info=%+v err=%v", info, err)
	}
	if err := publishMigrationSnapshotDomain(output, payload); err != nil {
		t.Fatalf("identical replay was not idempotent: %v", err)
	}
	if err := publishMigrationSnapshotDomain(output, []byte(`{"version":1,"domains":["other"]}`)); err == nil {
		t.Fatal("different payload replaced an existing materialized domain")
	}
	got, err := os.ReadFile(output)
	if err != nil || string(got) != string(payload) {
		t.Fatalf("materialized domain changed: %q err=%v", got, err)
	}
	link := filepath.Join(directory, "link.json")
	if err := os.Symlink(output, link); err != nil {
		t.Fatal(err)
	}
	if err := publishMigrationSnapshotDomain(link, payload); err == nil {
		t.Fatal("symlinked materialized domain path was accepted")
	}
}
