package backup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/chunk"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	bolt "go.etcd.io/bbolt"
)

func scopedBackupFixture(t *testing.T) *backupFixture {
	t.Helper()
	f := newBackupFixture(t)
	ctx := context.Background()
	engine := f.source.Namespace.(meta.Engine)
	if err := meta.EnsureNamespaces(ctx, engine, map[string]string{"team-a": "a", "team-b": "b"}); err != nil {
		t.Fatal(err)
	}
	f.source.Namespaces = []Namespace{{VolumeID: f.storage.VolumeID(), Format: f.storage.Format()}}
	for _, id := range []string{"a", "b"} {
		view, err := meta.Scope(engine, id)
		if err != nil {
			t.Fatal(err)
		}
		ns, err := meta.OpenNamespace(ctx, view)
		if err != nil {
			t.Fatal(err)
		}
		store, err := f.index[0].Scope(id)
		if err != nil {
			t.Fatal(err)
		}
		storage, err := core.New(core.Config{Namespace: ns, Chunks: &chunk.Store{Backend: store, Codec: codec.Raw{}}, ChunkSize: 64 << 10, Workers: 2, Read: &core.ReadConfig{Workers: 2}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = storage.Close() })
		file, err := storage.CreateData(ctx, 1, "snapshot-data", 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = file.Close(ctx) })
		// Equal paths, inode numbers and content must remain independent in both
		// metadata and placement. The shared physical snapshot contains all three.
		if _, err := file.WriteAt(ctx, f.want, 0); err != nil {
			t.Fatal(err)
		}
		if err := file.Sync(ctx, true); err != nil {
			t.Fatal(err)
		}
		f.source.Namespaces = append(f.source.Namespaces, Namespace{Name: "team-" + id, ID: id, VolumeID: storage.VolumeID(), Format: storage.Format()})
	}
	return f
}

func TestScopedCheckpointContainsAndRestoresEveryNamespace(t *testing.T) {
	f := scopedBackupFixture(t)
	ctx := context.Background()
	info, err := f.store.Create(ctx, f.source)
	if err != nil {
		t.Fatal(err)
	}
	if info.Manifest.Version != NamespaceVersion || len(info.Manifest.Header.Namespaces) != 3 || len(info.Manifest.Images) != 3 {
		t.Fatalf("scoped checkpoint shape: %+v", info.Manifest)
	}
	counts := map[string]int{}
	for _, root := range info.Manifest.Objects {
		id, _, err := clusterstore.UnscopeKey(root.Key)
		if err != nil || root.Record.Descriptor.NamespaceID != id {
			t.Fatalf("unscoped object root: %+v %v", root, err)
		}
		counts[id]++
	}
	if len(counts) != 3 || counts[""] != counts["a"] || counts["a"] != counts["b"] {
		t.Fatalf("equal content crossed namespace placement boundaries: %v", counts)
	}
	destination := filepath.Join(f.root, "all-namespaces-restored")
	restored, err := f.store.Restore(ctx, info.Key, destination, restoreOptions(f))
	if err != nil {
		t.Fatal(err)
	}
	if restored.Version != NamespaceVersion || !reflect.DeepEqual(restored.Header.Namespaces, info.Manifest.Header.Namespaces) {
		t.Fatal("restore lost namespace identities")
	}
	if _, err := meta.InspectBoltFile(ctx, filepath.Join(destination, "namespace.db")); err == nil {
		t.Fatal("legacy single-volume maintenance accepted a shared namespace image")
	}
	for _, ns := range restored.Header.Namespaces {
		inspection, err := meta.InspectBoltNamespace(ctx, filepath.Join(destination, "namespace.db"), ns.ID)
		if err != nil || inspection.VolumeID != ns.VolumeID || inspection.Format != ns.Format || len(inspection.References) == 0 {
			t.Fatalf("restored namespace %q: %+v %v", ns.ID, inspection, err)
		}
	}
	// Re-labeling a v2 archive as v1 must not let a legacy implementation treat
	// the default namespace as the complete contents of the shared snapshot.
	manifest := info.Manifest
	manifest.Version = Version
	encoded, _ := json.Marshal(manifest)
	key := filepath.ToSlash(filepath.Dir(info.Key)) + "/manifest-" + chunk.Hash(encoded) + ".json"
	if err := f.archives.Put(ctx, key, bytes.NewReader(encoded), int64(len(encoded))); err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.Load(ctx, key); err == nil {
		t.Fatal("multi-namespace archive accepted a legacy version marker")
	}
}

func TestScopedCheckpointRejectsOmittedNamespaceAndForeignPlacement(t *testing.T) {
	f := scopedBackupFixture(t)
	ctx := context.Background()
	for _, tc := range []string{"omitted namespace", "legacy header", "foreign placement", "missing scoped placement"} {
		t.Run(tc, func(t *testing.T) {
			source := SourceFunc(func(ctx context.Context, dir string) (Checkpoint, error) {
				c, err := f.source.Capture(ctx, dir)
				if err != nil {
					return c, err
				}
				switch tc {
				case "omitted namespace":
					c.Header.Namespaces = c.Header.Namespaces[:2]
				case "legacy header":
					c.Header.Namespaces = nil
				default:
					db, err := bolt.Open(c.PlacementPath, 0600, nil)
					if err != nil {
						return c, err
					}
					err = db.Update(func(tx *bolt.Tx) error {
						bucket := tx.Bucket([]byte("objects-v1"))
						if bucket == nil {
							return errors.New("test placement image has no object bucket")
						}
						cursor := bucket.Cursor()
						for key, data := cursor.First(); key != nil; key, data = cursor.Next() {
							id, _, err := clusterstore.UnscopeKey(string(key))
							if err != nil {
								return err
							}
							if id != "a" {
								continue
							}
							if tc == "missing scoped placement" {
								return bucket.Delete(key)
							}
							var record clusterstore.Record
							if err := json.Unmarshal(data, &record); err != nil {
								return err
							}
							record.Descriptor.NamespaceID = "b"
							record.Descriptor.ObjectID = record.Descriptor.ID()
							encoded, err := json.Marshal(record)
							if err != nil {
								return err
							}
							return bucket.Put(key, encoded)
						}
						return errors.New("test image contained no scoped placement")
					})
					return c, errors.Join(err, db.Close())
				}
				return c, nil
			})
			if _, err := f.store.Create(ctx, source); err == nil {
				t.Fatalf("published invalid namespace checkpoint: %s", tc)
			}
		})
	}
	if infos, err := f.store.List(ctx); err != nil || len(infos) != 0 {
		t.Fatalf("invalid namespace checkpoint became discoverable: %d %v", len(infos), err)
	}
}

func TestScopedCheckpointRejectsHiddenRawAndHistoryDependencies(t *testing.T) {
	for _, kind := range []string{"staged", "history journal"} {
		t.Run(kind, func(t *testing.T) {
			f := scopedBackupFixture(t)
			ctx := context.Background()
			view, err := meta.Scope(f.source.Namespace.(meta.Engine), "b")
			if err != nil {
				t.Fatal(err)
			}
			ns, err := meta.OpenNamespace(ctx, view)
			if err != nil {
				t.Fatal(err)
			}
			if kind == "staged" {
				entry, err := ns.Lookup(1, "snapshot-data")
				if err != nil {
					t.Fatal(err)
				}
				_, err = ns.Modify(ctx, entry.Inode, func(entry *meta.Entry) error {
					entry.Chunks[0].Codec = chunk.StagedCodec
					entry.Chunks[0].DataVolumeID, entry.Chunks[0].EncodedHash = "", ""
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
			} else if err := ns.Store().BeginHistoryJournal(ctx, [16]byte{1}); err != nil {
				t.Fatal(err)
			}
			if _, err := f.store.Create(ctx, f.source); err == nil {
				t.Fatalf("checkpoint ignored nondefault namespace %s dependency", kind)
			}
		})
	}
}
