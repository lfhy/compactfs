package clusterruntime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	authority "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
)

// This is a real non-empty weighted Authority journal and public offline
// planner/executor composition. Its native callback is a test-owned synced
// file, not the Meta namespace store or a full operator migration.
func TestPlanNativeMigrationFromRealNonEmptyWeightedAuthority(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	nativeSource := filepath.Join(root, "namespace.native")
	var applied atomic.Uint64
	a, err := authority.Open(authority.Config{Directory: source, ClusterID: "native-headhash-real", NodeID: "source-meta", PeerNodeID: "raft:native-headhash-real", Incarnation: "native-headhash-incarnation", Epoch: 17, Role: authority.Leader, Engine: authority.EngineWeightedRaft, EngineVersion: authority.EngineVersionV1, Weighted: true, ReplicationTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := a.Register("namespace", func(ctx context.Context, seq uint64, payload []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		f, err := os.OpenFile(nativeSource, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
		if err != nil {
			return err
		}
		_, writeErr := f.Write(payload)
		err = errors.Join(writeErr, f.Sync(), f.Close())
		if err == nil {
			applied.Store(seq)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("namespace", func(context.Context) (uint64, error) { return applied.Load(), nil }); err != nil {
		t.Fatal(err)
	}
	raftCfg := raft.Config{Directory: filepath.Join(source, "raft"), ClusterID: "native-headhash-real", NodeID: "source-meta", Members: []raft.Member{{ID: "source-meta", Weight: 1, Priority: 100}}, ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
	if err := raft.Initialize(raftCfg); err != nil {
		t.Fatal(err)
	}
	if err := a.StartWeightedRaft(t.Context(), raftCfg, func(context.Context, authority.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !a.Status().Active && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !a.Status().Active {
		t.Fatalf("weighted Authority did not activate: %+v", a.Status())
	}
	payload := []byte(`{"native":"synced-at-authority-cut"}`)
	result, err := a.Commit(t.Context(), "namespace", payload)
	if err != nil {
		t.Fatal(err)
	}
	status := a.Status()
	if result.Sequence != 1 || status.Last != 1 || status.Committed != 1 || status.Applied != 1 || applied.Load() != 1 || len(status.HeadHash) != 32 {
		t.Fatalf("unexpected real committed/native cut: result=%+v status=%+v native=%d", result, status, applied.Load())
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	manifest, err := authority.PlanAuthorityMigrationTo(source, authority.EngineHashiCorpRaft, time.Date(2026, 12, 3, 5, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Source.HeadHash != status.HeadHash {
		t.Fatal("public Authority planner changed the journal head hash")
	}
	t.Logf("real weighted Commit seq=%d head_hash=%s length=%d native_applied=%d", result.Sequence, status.HeadHash, len(status.HeadHash), applied.Load())
	nativeManifestPath := filepath.Join(root, "native-migration.json")
	planned, err := PlanNativeMigrationFromAuthority(nativeManifestPath, source, manifest.Destination, []NativeMigrationDomainSpec{{Name: "namespace", SourcePath: nativeSource, Target: "namespace.native", Applied: applied.Load()}}, time.Date(2026, 12, 3, 5, 0, 1, 0, time.UTC))
	if err != nil {
		t.Fatalf("public native planner rejected actual non-empty weighted head hash %q (length=%d): %v", status.HeadHash, len(status.HeadHash), err)
	}
	if planned.Source.HeadHash != status.HeadHash || planned.Source.AuthorityDigest != manifest.SourceDigest {
		t.Fatalf("native plan changed exact Authority cut: %+v", planned.Source)
	}
	destination := filepath.Join(root, "native-destination")
	installed, err := ExecuteNativeMigration(nativeManifestPath, destination)
	if err != nil {
		t.Fatal(err)
	}
	if installed.MigrationID != planned.MigrationID || installed.Source != planned.Source {
		t.Fatal("native executor changed migration identity or exact source cut")
	}
	actual, err := os.ReadFile(filepath.Join(destination, "namespace.native"))
	if err != nil {
		t.Fatal(err)
	}
	if string(actual) != string(payload) {
		t.Fatalf("native destination content=%q want=%q", actual, payload)
	}
	loaded, err := readNativeMigrationManifest(nativeManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Source != planned.Source {
		t.Fatal("manifest reopen changed the exact native cut")
	}
	changed := planned.Source
	changed.HeadHash = strings.Repeat("0", 32)
	if changed.HeadHash == planned.Source.HeadHash {
		changed.HeadHash = strings.Repeat("1", 32)
	}
	if err := ValidateNativeMigrationCutAgainstAuthorityManifest(changed, manifest, manifest.Destination); !errors.Is(err, ErrNativeMigration) {
		t.Fatalf("different well-shaped 32-character head hash was accepted: %v", err)
	}
}

func TestNativeMigrationCutHeadHashCompatibility(t *testing.T) {
	for _, tc := range []struct {
		name, head  string
		zero, valid bool
	}{
		{name: "current-xxh3-128", head: strings.Repeat("a", 32), valid: true},
		{name: "legacy-64", head: strings.Repeat("b", 64), valid: true},
		{name: "empty-cut", head: "", zero: true, valid: true},
		{name: "nonempty-cut-missing-head", head: ""},
		{name: "empty-cut-with-current-head", head: strings.Repeat("a", 32), zero: true},
		{name: "empty-cut-with-legacy-head", head: strings.Repeat("b", 64), zero: true},
		{name: "short31", head: strings.Repeat("a", 31)},
		{name: "long33", head: strings.Repeat("a", 33)},
		{name: "short63", head: strings.Repeat("b", 63)},
		{name: "long65", head: strings.Repeat("b", 65)},
		{name: "uppercase32", head: strings.Repeat("A", 32)},
		{name: "uppercase64", head: strings.Repeat("B", 64)},
		{name: "nonhex32", head: strings.Repeat("g", 32)},
		{name: "nonhex64", head: strings.Repeat("g", 64)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cut := testNativeCut()
			cut.HeadHash = tc.head
			if tc.zero {
				cut.Last = 0
				cut.Committed = 0
				cut.Applied = 0
			}
			err := validateNativeCut(cut)
			if (err == nil) != tc.valid {
				t.Fatalf("head=%q zero=%t valid=%t err=%v", tc.head, tc.zero, tc.valid, err)
			}
		})
	}
	for _, digest := range []string{"", strings.Repeat("a", 32), strings.Repeat("a", 63), strings.Repeat("a", 65), strings.Repeat("A", 64), strings.Repeat("g", 64)} {
		t.Run("authority-digest-"+digest, func(t *testing.T) {
			cut := testNativeCut()
			cut.AuthorityDigest = digest
			if err := validateNativeCut(cut); !errors.Is(err, ErrNativeMigration) {
				t.Fatalf("invalid AuthorityDigest=%q accepted: %v", digest, err)
			}
		})
	}
}
