package server

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/utils"
)

func writeNativeDomainDocument(t *testing.T, path, name, source, target string, applied uint64) {
	t.Helper()
	type record struct {
		Name       string `json:"name"`
		SourcePath string `json:"source_path"`
		Target     string `json:"target"`
		Applied    uint64 `json:"applied"`
	}
	raw, err := json.Marshal(struct {
		Format        string   `json:"format"`
		FormatVersion uint32   `json:"format_version"`
		Domains       []record `json:"domains"`
	}{
		Format: clusterruntime.NativeMigrationDomainSpecFormat, FormatVersion: clusterruntime.NativeMigrationDomainSpecVersion,
		Domains: []record{{Name: name, SourcePath: source, Target: target, Applied: applied}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestMigrationNativePlanCLIUsesStoppedSource drives the operator CLI against
// the stopped weighted fixture used by the conversion test. The published
// manifest must reproduce the same migration ID for the same cut and domain
// bytes, independent of the operator-owned timestamp.
func TestMigrationNativePlanCLIUsesStoppedSource(t *testing.T) {
	f := newAuthorityConversionFixture(t)
	domains := filepath.Join(f.root, "native-domains.json")
	writeNativeDomainDocument(t, domains, "domain", filepath.Join(f.root, "native", "domain.db"), "domain.db", 1)
	manifest := filepath.Join(f.root, "native-cli-plan.json")
	command := &Command{}
	args := []string{"plan", "--authority-source", f.source, "--destination-engine", "hashicorp-raft",
		"--destination-version", "1", "--domains", domains, "--manifest", manifest,
		"--created-at", "2026-12-08T06:00:00Z"}
	if err := command.Init(append([]string{"migration-native"}, args...)...); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := command.migrationNative.run(time.Time{}, &output); err != nil {
		t.Fatalf("run migration-native plan: %v", err)
	}
	var summary struct {
		Action         string `json:"action"`
		MigrationID    string `json:"migration_id"`
		Phase          string `json:"phase"`
		ManifestSHA256 string `json:"manifest_sha256"`
		Domains        []struct {
			Name    string `json:"name"`
			Applied uint64 `json:"applied"`
		} `json:"domains"`
	}
	if err := json.Unmarshal(output.Bytes(), &summary); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	if summary.Action != "plan" || summary.MigrationID != f.native.MigrationID || summary.Phase != "prepared" ||
		summary.ManifestSHA256 == "" || len(summary.Domains) != 1 || summary.Domains[0].Name != "domain" {
		t.Fatalf("unexpected plan summary: %+v (fixture native %s)", summary, f.native.MigrationID)
	}
	raw, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatal(err)
	}
	var published clusterruntime.NativeMigrationManifest
	if err := json.Unmarshal(raw, &published); err != nil {
		t.Fatal(err)
	}
	if published.MigrationID != f.native.MigrationID || published.CreatedAt != "2026-12-08T06:00:00Z" || published.Phase != "prepared" {
		t.Fatalf("published manifest differs: %+v", published)
	}
}

// TestMigrationNativePlanRefusesOwnedSource proves the operator ordering gate:
// a source database still owned by a serving/planning process cannot be
// planned, and the CLI leaves no manifest behind.
func TestMigrationNativePlanRefusesOwnedSource(t *testing.T) {
	f := newAuthorityConversionFixture(t)
	domains := filepath.Join(f.root, "native-domains.json")
	source := filepath.Join(f.root, "native", "domain.db")
	writeNativeDomainDocument(t, domains, "domain", source, "domain.db", 1)
	release, err := utils.LockState(source)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	manifest := filepath.Join(f.root, "native-locked.json")
	c := &migrationNativeCommand{action: "plan", authoritySource: f.source, destinationEngine: "hashicorp-raft",
		destinationVersion: 1, domains: domains, manifest: manifest, createdAt: "2026-12-08T07:00:00Z"}
	err = c.run(time.Time{}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "owned by another process") {
		t.Fatalf("owned source was accepted: %v", err)
	}
	if _, statErr := os.Lstat(manifest); !os.IsNotExist(statErr) {
		t.Fatalf("locked source left a manifest: %v", statErr)
	}
}

func TestNativeDomainDocumentRejectsMalformedInput(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "domain.db")
	if err := os.WriteFile(source, []byte("bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	cases := map[string]string{
		"duplicate name":  `{"format":"compactfs-native-migration-domains","format_version":1,"domains":[{"name":"a","source_path":"` + source + `","target":"a.db","applied":1},{"name":"a","source_path":"` + source + `","target":"b.db","applied":1}]}`,
		"unknown field":   `{"format":"compactfs-native-migration-domains","format_version":1,"domains":[{"name":"a","source_path":"` + source + `","target":"a.db","applied":1,"extra":true}]}`,
		"escaping target": `{"format":"compactfs-native-migration-domains","format_version":1,"domains":[{"name":"a","source_path":"` + source + `","target":"../a.db","applied":1}]}`,
		"wrong version":   `{"format":"compactfs-native-migration-domains","format_version":2,"domains":[{"name":"a","source_path":"` + source + `","target":"a.db","applied":1}]}`,
	}
	for name, document := range cases {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(root, strings.ReplaceAll(name, " ", "-")+".json")
			if err := os.WriteFile(path, []byte(document), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := clusterruntime.LoadNativeMigrationDomainSpecs(path); err == nil {
				t.Fatalf("malformed document was accepted: %s", document)
			}
		})
	}
}
