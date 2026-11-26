package authority

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type transferIdempotenceFixture struct {
	target             HashiCorpTargetManifest
	inventory          HashiCorpTargetStateInventory
	manifestPath       string
	sourceInventory    string
	publishedInventory string
	sources            map[string]string
	destinations       map[string]string
}

func newTransferIdempotenceFixture(t *testing.T) transferIdempotenceFixture {
	t.Helper()
	source, _, _ := newMigrationFixture(t)
	created := time.Date(2026, 11, 25, 17, 20, 1, 0, time.UTC)
	manifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, created)
	if err != nil {
		t.Fatal(err)
	}
	target, err := NewHashiCorpTargetManifest(manifest, manifest.Source.ClusterID, "transfer-time", 14, manifest.Source.Epoch, targetManifestMembers(), created.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	f := transferIdempotenceFixture{
		target: target, manifestPath: filepath.Join(root, "target.json"),
		sourceInventory: filepath.Join(root, "source.json"), publishedInventory: filepath.Join(root, "published.json"),
		sources: make(map[string]string), destinations: make(map[string]string),
	}
	if err := PublishHashiCorpTargetManifest(f.manifestPath, target); err != nil {
		t.Fatal(err)
	}
	for _, member := range target.Members {
		f.sources[member.NodeID] = filepath.Join(root, "source", member.NodeID)
		f.destinations[member.NodeID] = filepath.Join(root, "destination", member.NodeID)
		writeInventoryStateMember(t, f.sources[member.NodeID], target, member)
	}
	f.inventory, err = InspectHashiCorpTargetState(target, f.sources, created.Add(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(f.inventory)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f.sourceInventory, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return f
}

func readTransferInventoryBytes(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestPublishHashiCorpInventoryIgnoresObservationTimeOnly(t *testing.T) {
	f := newTransferIdempotenceFixture(t)
	if err := PublishHashiCorpTargetStateInventory(f.publishedInventory, f.target, f.inventory); err != nil {
		t.Fatal(err)
	}
	before := readTransferInventoryBytes(t, f.publishedInventory)
	beforeInfo, err := os.Stat(f.publishedInventory)
	if err != nil {
		t.Fatal(err)
	}
	later := f.inventory
	created, _ := time.Parse(time.RFC3339, later.CreatedAt)
	later.CreatedAt = created.Add(time.Second).Format(time.RFC3339)
	if err := PublishHashiCorpTargetStateInventory(f.publishedInventory, f.target, later); err != nil {
		t.Fatalf("same state observed one second later was refused: %v", err)
	}
	afterInfo, err := os.Stat(f.publishedInventory)
	if err != nil || !os.SameFile(beforeInfo, afterInfo) || !bytes.Equal(before, readTransferInventoryBytes(t, f.publishedInventory)) {
		t.Fatalf("idempotent publish replaced or rewrote the original record: %v", err)
	}
	for _, test := range []struct {
		name string
		edit func(*HashiCorpTargetStateInventory)
	}{
		{"snapshot file count", func(i *HashiCorpTargetStateInventory) { i.Members[0].SnapshotFiles++ }},
		{"snapshot byte count", func(i *HashiCorpTargetStateInventory) { i.Members[0].SnapshotBytes++ }},
		{"raft bytes digest", func(i *HashiCorpTargetStateInventory) {
			r := &i.Members[0]
			r.RaftStoreSHA256 = strings.Repeat("a", 64)
			r.StateSHA256 = combinedStateDigest(r.IdentitySHA256, r.RaftStoreSHA256, r.BootstrapSHA256, r.SnapshotsSHA256)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			changed := later
			changed.Members = append([]HashiCorpTargetStateRecord(nil), later.Members...)
			test.edit(&changed)
			if err := ValidateHashiCorpTargetStateInventory(f.target, changed); err != nil {
				t.Fatalf("fixture must reach existing-state comparison: %v", err)
			}
			if err := PublishHashiCorpTargetStateInventory(f.publishedInventory, f.target, changed); !errors.Is(err, ErrMigrationMismatch) {
				t.Fatalf("changed member was accepted: %v", err)
			}
			if !bytes.Equal(before, readTransferInventoryBytes(t, f.publishedInventory)) {
				t.Fatal("rejected member change rewrote published evidence")
			}
		})
	}
}

func TestExecuteHashiCorpTransferReturnsExistingCanonicalInventory(t *testing.T) {
	f := newTransferIdempotenceFixture(t)
	prepared, err := MaterializeHashiCorpTargetState(f.target, f.sources, f.destinations)
	if err != nil {
		t.Fatal(err)
	}
	// Use a fixed observation time, rather than sleeping across a wall-clock
	// second. Execute's fresh materializer observes the same member bytes now.
	prepared.CreatedAt = f.inventory.CreatedAt
	if err := PublishHashiCorpTargetStateInventory(f.publishedInventory, f.target, prepared); err != nil {
		t.Fatal(err)
	}
	before := readTransferInventoryBytes(t, f.publishedInventory)
	got, err := ExecuteHashiCorpTargetStateMigration(f.manifestPath, f.sourceInventory, f.sources, f.destinations, f.publishedInventory)
	if err != nil {
		t.Fatalf("retry of unchanged transfer was refused: %v", err)
	}
	gotRaw, err := json.Marshal(got)
	if err != nil || !bytes.Equal(gotRaw, before) || !bytes.Equal(before, readTransferInventoryBytes(t, f.publishedInventory)) {
		t.Fatalf("Execute did not return the unchanged published canonical record: %v", err)
	}
	loaded, err := LoadHashiCorpTargetStateInventory(f.publishedInventory, f.target)
	if err != nil || loaded.CreatedAt != got.CreatedAt {
		t.Fatalf("returned and published observation times differ: returned=%s loaded=%s err=%v", got.CreatedAt, loaded.CreatedAt, err)
	}
}
