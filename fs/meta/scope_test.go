package meta

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	fsformat "github.com/lfhy/compactfs/fs/format"
)

type asyncDurableScopeEngine struct{ Engine }

func (*asyncDurableScopeEngine) UpdateAsync(context.Context, func(Tx) error) error { return nil }
func (*asyncDurableScopeEngine) DurableReplicatedCommit() bool                     { return true }

func TestScopeDoesNotForwardDurableCapabilityPastAsyncUpdater(t *testing.T) {
	base := NewMemoryEngine()
	defer base.Close()
	view, err := Scope(&asyncDurableScopeEngine{Engine: base}, "async-durable")
	if err != nil {
		t.Fatal(err)
	}
	capability, ok := view.(DurableReplicatedCommitter)
	if !ok {
		t.Fatal("scope does not expose the conservative capability decision")
	}
	if capability.DurableReplicatedCommit() {
		t.Fatal("scope forwarded durable commit while hiding an asynchronous updater")
	}
}

func TestScopedNamespacesKeepInodesDirectoriesAndVolumeIDsIndependent(t *testing.T) {
	for _, kind := range []string{"memory", EngineBolt, EnginePebble, EngineNative} {
		t.Run(kind, func(t *testing.T) {
			var base Engine
			var err error
			switch kind {
			case "memory":
				base = NewMemoryEngine()
			case EngineBolt, EnginePebble, EngineNative:
				base, err = Open(Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: kind, CacheBytes: 8 << 20})
			default:
				t.Fatalf("unknown metadata engine %q", kind)
			}
			if err != nil {
				t.Fatal(err)
			}
			defer base.Close()
			ctx := context.Background()
			if err := EnsureNamespaces(ctx, base, map[string]string{"root": "", "team-a": "a", "team-b": "ab"}); err != nil {
				t.Fatal(err)
			}
			if _, err := OpenNamespace(ctx, base); err == nil {
				t.Fatal("single-volume open accepted a shared namespace database")
			}
			seen := map[string]bool{}
			for _, id := range []string{"", "a", "ab"} {
				view, err := Scope(base, id)
				if err != nil {
					t.Fatal(err)
				}
				ns, err := OpenNamespace(ctx, view)
				if err != nil {
					t.Fatal(err)
				}
				if seen[ns.VolumeID()] {
					t.Fatal("scoped volumes share an ID")
				}
				seen[ns.VolumeID()] = true
				entry, err := ns.Create(ctx, 1, "same-name", KindFile, 0600, 0, 0)
				if err != nil || entry.Inode != 2 {
					t.Fatalf("independent inode allocator: %+v %v", entry, err)
				}
				if _, err := ns.Create(ctx, 1, "only-"+id, KindFile, 0600, 0, 0); err != nil {
					t.Fatal(err)
				}
				if err := view.Close(); err != nil {
					t.Fatal(err)
				}
			}
			for _, id := range []string{"", "a", "ab"} {
				view, _ := Scope(base, id)
				ns, err := OpenNamespace(ctx, view)
				if err != nil {
					t.Fatal(err)
				}
				entries, err := ns.ReadDirPage(ctx, 1, "", 20)
				if err != nil || len(entries) != 2 {
					t.Fatalf("scoped pagination: entries=%+v err=%v", entries, err)
				}
				for _, other := range []string{"", "a", "ab"} {
					if other != id {
						if _, err := ns.Lookup(1, "only-"+other); !errors.Is(err, ErrNotFound) {
							t.Fatalf("scope %q observed %q: %v", id, other, err)
						}
					}
				}
				if _, ok := view.(AsyncUpdater); ok {
					t.Fatal("scope exposes asynchronous writes around replication")
				}
			}
		})
	}
}

func TestNamespaceCatalogRetainsOmissionsAndRejectsRebindingAtomically(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryEngine()
	defer base.Close()
	if err := EnsureNamespaces(ctx, base, map[string]string{"team-a": "a"}); err != nil {
		t.Fatal(err)
	}
	if err := EnsureNamespaces(ctx, base, map[string]string{"team-b": "b"}); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"": "", "team-a": "a", "team-b": "b"}
	for _, invalid := range []map[string]string{{"team-a": "new"}, {"other": "a"}, {"root": "bad"}, {"": "bad"}, {"same-a": "same", "same-b": "same"}} {
		if err := EnsureNamespaces(ctx, base, invalid); err == nil {
			t.Fatalf("accepted invalid/rebound catalog: %v", invalid)
		}
		got, err := ReadNamespaces(ctx, base)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("failed catalog update changed prior identities: %v %v", got, err)
		}
	}
}

func TestInspectBoltNamespaceRejectsUncataloguedBuckets(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "shared.db")
	base, err := OpenBolt(path, BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	format, _ := fsformat.New(4096)
	for _, id := range []string{"", "orphan"} {
		view, _ := Scope(base, id)
		if _, err := OpenNamespace(ctx, view); err != nil {
			t.Fatal(err)
		}
		if _, err := EnsureFormat(ctx, view, format); err != nil {
			t.Fatal(err)
		}
	}
	if err := base.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectBoltNamespace(ctx, path, ""); err == nil {
		t.Fatal("snapshot silently omitted uncatalogued namespace")
	}
}

func TestTrustedCatalogRenamePreservesStableScopeAcrossReopen(t *testing.T) {
	ctx := context.Background()
	filename := filepath.Join(t.TempDir(), "catalog.db")
	base, err := OpenBolt(filename, BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err = EnsureNamespaces(ctx, base, map[string]string{"team-a": "stable-a"}); err != nil {
		t.Fatal(err)
	}
	scope, _ := Scope(base, "stable-a")
	if err = scope.Update(ctx, func(tx Tx) error { return tx.Put([]byte("account-data"), []byte("key"), []byte("preserved")) }); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"": "", "renamed": "stable-a"}
	if err = ReconcileNamespaces(ctx, base, want); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []map[string]string{{"renamed": "replacement"}, {"": ""}, {"x": "stable-a", "y": "stable-a"}} {
		if err = ReconcileNamespaces(ctx, base, invalid); err == nil {
			t.Fatalf("accepted lost or duplicated identity: %v", invalid)
		}
	}
	if err = base.Close(); err != nil {
		t.Fatal(err)
	}
	base, err = OpenBolt(filename, BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	if names, err := ReadNamespaces(ctx, base); err != nil || !reflect.DeepEqual(names, want) {
		t.Fatalf("renamed catalog = %v, %v", names, err)
	}
	scope, _ = Scope(base, "stable-a")
	if err = scope.View(ctx, func(tx ReadTx) error {
		value, err := tx.Get([]byte("account-data"), []byte("key"))
		if err == nil && string(value) != "preserved" {
			t.Fatalf("renaming changed scope data: %q", value)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}
