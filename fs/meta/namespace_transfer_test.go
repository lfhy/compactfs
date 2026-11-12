package meta

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	fsformat "github.com/lfhy/compactfs/fs/format"
)

func TestNamespaceImagePreservesHistoryAndExtensionsWithoutForeignScopes(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "current.db")
	engine, err := OpenBolt(path, BoltOptions{SyncPolicy: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	if err = EnsureNamespaces(ctx, engine, map[string]string{"team-a": "a", "team-aa": "aa"}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"", "a", "aa"} {
		view, err := Scope(engine, id)
		if err != nil {
			t.Fatal(err)
		}
		namespace, err := OpenNamespace(ctx, view)
		if err != nil {
			t.Fatal(err)
		}
		format, _ := fsformat.New(64 << 10)
		if _, err = EnsureFormat(ctx, view, format); err != nil {
			t.Fatal(err)
		}
		entry, err := namespace.Create(ctx, 1, "file", KindFile, 0600, 1, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := namespace.SetXattr(ctx, entry.Inode, "user.scope/\xff", []byte(id), 0); err != nil {
			t.Fatal(err)
		}
		entry, err = namespace.Get(entry.Inode)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = namespace.Store().RecordHistory(ctx, []HistoryVersion{{Operation: "unlink", Path: "/file", Entry: entry}}, HistoryRetention{}); err != nil {
			t.Fatal(err)
		}
		if err = view.Update(ctx, func(tx Tx) error {
			if err := tx.Put(backupProtectionLifecycleBucket, []byte("old-pin"), []byte("pending")); err != nil {
				return err
			}
			if err := tx.Put(backupProtectionBucket, []byte("old-pin/object"), []byte("old-descriptor")); err != nil {
				return err
			}
			return tx.Put([]byte("extension-v1"), []byte("owner"), []byte("old-"+id))
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err = engine.Close(); err != nil {
		t.Fatal(err)
	}
	selected := filepath.Join(t.TempDir(), "selected.db")
	if _, err = ExportNamespaceImage(ctx, path, "a", selected); err != nil {
		t.Fatal(err)
	}
	image, err := OpenBolt(selected, BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	namespace, err := OpenNamespace(ctx, image)
	if err != nil {
		t.Fatal(err)
	}
	history, err := namespace.Store().ListHistory(ctx, HistoryQuery{Limit: 10})
	if err != nil || len(history) != 1 {
		t.Fatalf("history omitted %+v %v", history, err)
	}
	assertXattrValue(t, namespace, history[0].Entry.Inode, "user.scope/\xff", []byte("a"))
	if string(history[0].Entry.Xattrs["user.scope/\xff"]) != "a" {
		t.Fatal("scope image history lost xattrs")
	}
	image.View(ctx, func(tx ReadTx) error {
		owner, err := tx.Get([]byte("extension-v1"), []byte("owner"))
		if err != nil || string(owner) != "old-a" {
			t.Fatalf("extension %s %v", owner, err)
		}
		return nil
	})
	if err = image.Close(); err != nil {
		t.Fatal(err)
	}
	engine, err = OpenBolt(path, BoltOptions{SyncPolicy: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "aa"} {
		view, _ := Scope(engine, id)
		if err = view.Update(ctx, func(tx Tx) error {
			if err := tx.Put(backupProtectionLifecycleBucket, []byte("old-pin"), []byte("published")); err != nil {
				return err
			}
			if err := tx.Put(backupProtectionLifecycleBucket, []byte("new-pin"), []byte("new-binding")); err != nil {
				return err
			}
			if err := tx.Put(backupProtectionBucket, []byte("new-pin/object"), []byte("new-descriptor")); err != nil {
				return err
			}
			return tx.Put([]byte("extension-v1"), []byte("owner"), []byte("new-"+id))
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err = engine.Close(); err != nil {
		t.Fatal(err)
	}
	payloads, err := NamespaceReplacementMutations(ctx, path, selected, "a", 1<<20, 4<<10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = NamespaceReplacementMutations(ctx, path, selected, "a", 1024, 1024); err == nil {
		t.Fatal("namespace replacement ignored memory bound")
	}
	destination := filepath.Join(t.TempDir(), "merged.db")
	bytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(destination, bytes, 0600); err != nil {
		t.Fatal(err)
	}
	merged, err := OpenBolt(destination, BoltOptions{SyncPolicy: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	defer merged.Close()
	for index, payload := range payloads {
		if err = ApplyReplication(ctx, merged, "namespace", uint64(index+1), payload); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{"a", "aa"} {
		view, _ := Scope(merged, id)
		ns, err := OpenNamespace(ctx, view)
		if err != nil {
			t.Fatal(err)
		}
		entry, err := ns.LookupAttr(1, "file")
		if err != nil {
			t.Fatal(err)
		}
		assertXattrValue(t, ns, entry.Inode, "user.scope/\xff", []byte(id))
		view.View(ctx, func(tx ReadTx) error {
			for key, want := range map[string]string{"old-pin": "published", "new-pin": "new-binding"} {
				got, err := tx.Get(backupProtectionLifecycleBucket, []byte(key))
				if err != nil || string(got) != want {
					t.Fatalf("scope %s rewound operational lifecycle %s: %s, %v", id, key, got, err)
				}
			}
			for _, pin := range []string{"old-pin/object", "new-pin/object"} {
				if _, err := tx.Get(backupProtectionBucket, []byte(pin)); err != nil {
					t.Fatalf("operational protection %s lost in %s", pin, id)
				}
			}
			value, err := tx.Get([]byte("extension-v1"), []byte("owner"))
			want := "new-aa"
			if id == "a" {
				want = "old-a"
			}
			if err != nil || string(value) != want {
				t.Fatalf("scope %s lost isolation: %s %v", id, value, err)
			}
			return nil
		})
	}
	conflict, err := OpenBolt(path, BoltOptions{SyncPolicy: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	conflictScope, _ := Scope(conflict, "a")
	if err = conflictScope.Update(ctx, func(tx Tx) error {
		return tx.Put(backupProtectionBucket, []byte("old-pin/object"), []byte("conflicting-descriptor"))
	}); err != nil {
		t.Fatal(err)
	}
	if err = conflict.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = NamespaceReplacementMutations(ctx, path, selected, "a", 1<<20, 4<<10); err == nil {
		t.Fatal("conflicting operational backup pin accepted")
	}
}
