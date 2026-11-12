package meta

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	fsformat "github.com/lfhy/compactfs/fs/format"
)

func TestHardlinkSnapshotAndBackupAcrossEngines(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			options := hardlinkMetadataOptions(t, kind)
			engine, ns := openHardlinkMetadata(t, options)
			format, err := fsformat.New(4096)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := EnsureFormat(ctx, engine, format); err != nil {
				t.Fatal(err)
			}
			left := createHardlinkEntry(t, ns, 1, "left", KindDirectory)
			right := createHardlinkEntry(t, ns, 1, "right", KindDirectory)
			subdir := createHardlinkEntry(t, ns, left.Inode, "subdir", KindDirectory)
			file := createHardlinkEntry(t, ns, left.Inode, "original", KindFile)
			objects := backend.NewMemory()
			first, last := bytes.Repeat([]byte{0xa7}, 4096), []byte("last short backend chunk")
			refs := make([]chunk.Ref, 3)
			for index, data := range map[int][]byte{0: first, 2: last} {
				ref := chunk.Ref{Hash: chunk.Hash(data), Codec: "raw", RawSize: int64(len(data)), StoredSize: int64(len(data))}
				key, err := chunk.Key(ref.Hash)
				if err != nil {
					t.Fatal(err)
				}
				if err := objects.Put(ctx, key, bytes.NewReader(data), int64(len(data))); err != nil {
					t.Fatal(err)
				}
				refs[index] = ref
			}
			file.Size, file.Chunks, file.Mode, file.UID, file.GID = int64(8192+len(last)), refs, 0o640, 12001, 12002
			file.ModTime = time.Unix(1700000000, 123456789).UTC()
			if err := ns.Update(ctx, file); err != nil {
				t.Fatal(err)
			}
			for _, name := range []Dentry{{right.Inode, "alias", file.Inode}, {1, "root-alias", file.Inode}} {
				if _, err := ns.Link(ctx, name.Inode, name.Parent, name.Name); err != nil {
					t.Fatal(err)
				}
			}
			want := ns.Snapshot()
			assertHardlinkDentries(t, want, []Dentry{
				{1, "left", left.Inode}, {1, "right", right.Inode}, {1, "root-alias", file.Inode},
				{left.Inode, "original", file.Inode}, {left.Inode, "subdir", subdir.Inode}, {right.Inode, "alias", file.Inode},
			})
			assertHardlinkNlink(t, ns, 1, 4)
			assertHardlinkNlink(t, ns, left.Inode, 3)
			assertHardlinkNlink(t, ns, right.Inode, 2)
			assertHardlinkNlink(t, ns, file.Inode, 3)
			if err := want.Validate(); err != nil {
				t.Fatal(err)
			}
			volumeID := ns.VolumeID()
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}
			engine, ns = openHardlinkMetadata(t, options)
			assertHardlinkSnapshot(t, ns.Snapshot(), want)
			assertHardlinkAliases(t, ns, want, file.Inode)

			// Nlink belongs to the dentry index. A full snapshot roundtrip must
			// retain every alias and derive counts rather than trusting the field.
			image := cloneSnapshot(want)
			for inode, entry := range image.Entries {
				entry.Nlink = 123456
				image.Entries[inode] = entry
			}
			roundtripEngine, _ := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
			if err := (&EngineStore{Engine: roundtripEngine}).Save(ctx, image); err != nil {
				t.Fatal(err)
			}
			if err := roundtripEngine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			roundtrip, err := OpenNamespace(ctx, roundtripEngine)
			if err != nil {
				t.Fatal(err)
			}
			assertHardlinkSnapshot(t, roundtrip.Snapshot(), want)
			assertHardlinkAliases(t, roundtrip, want, file.Inode)

			backup, err := (BackupStore{Backend: objects, VolumeID: volumeID, TempDir: t.TempDir()}).Create(ctx, engine.(Snapshotter))
			if err != nil {
				t.Fatal(err)
			}
			other := EnginePebble
			if kind == EnginePebble {
				other = EngineBolt
			}
			destination := hardlinkMetadataOptions(t, other)
			if _, err := RestoreBackup(ctx, objects, backup, destination); err != nil {
				t.Fatal(err)
			}
			_, restored := openHardlinkMetadata(t, destination)
			if restored.VolumeID() != volumeID {
				t.Fatal("backup restore changed the volume ID")
			}
			assertHardlinkSnapshot(t, restored.Snapshot(), want)
			assertHardlinkAliases(t, restored, want, file.Inode)
		})
	}
}

func TestHardlinkCanonicalUnlinkAndDirectoryCounts(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			options := hardlinkMetadataOptions(t, kind)
			engine, ns := openHardlinkMetadata(t, options)
			assertHardlinkNlink(t, ns, 1, 2)
			left := createHardlinkEntry(t, ns, 1, "left", KindDirectory)
			right := createHardlinkEntry(t, ns, 1, "right", KindDirectory)
			subdir := createHardlinkEntry(t, ns, left.Inode, "subdir", KindDirectory)
			assertHardlinkNlink(t, ns, 1, 4)
			assertHardlinkNlink(t, ns, left.Inode, 3)
			assertHardlinkNlink(t, ns, right.Inode, 2)
			if _, err := ns.Link(ctx, subdir.Inode, right.Inode, "directory-alias"); !errors.Is(err, ErrLinkDirectory) {
				t.Fatalf("directory link: %v", err)
			}
			if removed, err := ns.RenameEntry(ctx, left.Inode, "subdir", right.Inode, "moved-dir"); err != nil || removed.Inode != 0 {
				t.Fatalf("move directory: retired=%+v err=%v", removed, err)
			}
			assertHardlinkNlink(t, ns, left.Inode, 2)
			assertHardlinkNlink(t, ns, right.Inode, 3)
			assertHardlinkNlink(t, ns, subdir.Inode, 2)
			if removed, err := ns.Unlink(ctx, right.Inode, "moved-dir", UnlinkAny); err != nil || removed.Inode != subdir.Inode || removed.Nlink != 0 {
				t.Fatalf("remove directory: retired=%+v err=%v", removed, err)
			}
			assertHardlinkNlink(t, ns, right.Inode, 2)
			file := createHardlinkEntry(t, ns, left.Inode, "original", KindFile)
			file.Size, file.Chunks = 9, []chunk.Ref{{Hash: chunk.Hash([]byte("some data")), Codec: "raw", RawSize: 9, StoredSize: 9}}
			file.Mode, file.UID, file.GID, file.ModTime = 0o640, 12001, 12002, time.Unix(1700000000, 1).UTC()
			if err := ns.Update(ctx, file); err != nil {
				t.Fatal(err)
			}
			stale := cloneEntry(file)
			for _, name := range []Dentry{{left.Inode, "second", file.Inode}, {right.Inode, "alias", file.Inode}} {
				if _, err := ns.Link(ctx, name.Inode, name.Parent, name.Name); err != nil {
					t.Fatal(err)
				}
			}
			before := ns.Snapshot()
			if removed, err := ns.RenameEntry(ctx, left.Inode, "original", right.Inode, "alias"); err != nil || removed.Inode != 0 {
				t.Fatalf("same-inode rename: retired=%+v err=%v", removed, err)
			}
			assertHardlinkSnapshot(t, ns.Snapshot(), before)
			if removed, err := ns.Unlink(ctx, left.Inode, "original", UnlinkAny); err != nil || removed.Inode != 0 {
				t.Fatalf("canonical unlink retired a live inode: %+v %v", removed, err)
			}
			assertHardlinkNameMissing(t, ns, left.Inode, "original")
			canonical, err := ns.Get(file.Inode)
			if err != nil || canonical.Parent != left.Inode || canonical.Name != "second" || canonical.Nlink != 2 || canonical.Mode != file.Mode || canonical.UID != file.UID || canonical.GID != file.GID || canonical.Size != file.Size || !reflect.DeepEqual(canonical.Chunks, file.Chunks) {
				t.Fatalf("canonical unlink changed data/attributes: %+v %v", canonical, err)
			}
			// A pre-unlink manifest may still be published by an old I/O handle.
			// Only its data/attributes can change; its stale name and count cannot.
			stale.Mode, stale.ModTime, stale.Nlink = 0o604, stale.ModTime.Add(time.Second), 999
			if err := ns.Update(ctx, stale); err != nil {
				t.Fatal(err)
			}
			assertHardlinkNameMissing(t, ns, left.Inode, "original")
			for _, name := range []Dentry{{left.Inode, "second", file.Inode}, {right.Inode, "alias", file.Inode}} {
				got, err := ns.Lookup(name.Parent, name.Name)
				if err != nil || got.Parent != name.Parent || got.Name != name.Name || got.Nlink != 2 || got.Mode != stale.Mode || !got.ModTime.Equal(stale.ModTime) || !reflect.DeepEqual(got.Chunks, file.Chunks) {
					t.Fatalf("remaining alias after stale update: %+v %v", got, err)
				}
			}
			if removed, err := ns.Unlink(ctx, left.Inode, "second", UnlinkAny); err != nil || removed.Inode != 0 {
				t.Fatalf("non-final unlink retired data: %+v %v", removed, err)
			}
			assertHardlinkNlink(t, ns, file.Inode, 1)
			assertHardlinkNlink(t, ns, left.Inode, 2)
			assertHardlinkNlink(t, ns, right.Inode, 2)
			assertHardlinkChunkRecords(t, engine, file.Inode, 1)
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}
			engine, ns = openHardlinkMetadata(t, options)
			assertHardlinkNameMissing(t, ns, left.Inode, "original")
			assertHardlinkNameMissing(t, ns, left.Inode, "second")
			got, err := ns.Lookup(right.Inode, "alias")
			if err != nil || got.Nlink != 1 || got.Mode != stale.Mode || !reflect.DeepEqual(got.Chunks, file.Chunks) {
				t.Fatalf("remaining alias did not survive reopen: %+v %v", got, err)
			}
			removed, err := ns.Unlink(ctx, right.Inode, "alias", UnlinkAny)
			if err != nil || removed.Inode != file.Inode || removed.Nlink != 0 || removed.Mode != stale.Mode || !reflect.DeepEqual(removed.Chunks, file.Chunks) {
				t.Fatalf("final unlink did not retire the full inode: %+v %v", removed, err)
			}
			if _, err := ns.Get(file.Inode); !errors.Is(err, ErrNotFound) {
				t.Fatalf("final unlink kept the inode: %v", err)
			}
			assertHardlinkChunkRecords(t, engine, file.Inode, 0)
			if err := ns.Update(ctx, stale); !errors.Is(err, ErrNotFound) {
				t.Fatalf("stale update recreated an unlinked inode: %v", err)
			}
			for _, name := range []string{"left", "right"} {
				if _, err := ns.Unlink(ctx, 1, name, UnlinkAny); err != nil {
					t.Fatal(err)
				}
			}
			assertHardlinkNlink(t, ns, 1, 2)
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			persisted, err := ns.Store().Load(ctx)
			if err != nil || len(persisted.Entries) != 1 || len(persisted.Dentries) != 0 || persisted.Entries[1].Nlink != 2 {
				t.Fatalf("final persistent namespace: %+v %v", persisted, err)
			}
		})
	}
}

// The wrapper hides AsyncUpdater so failure is returned at the native commit
// boundary. The real engine executes every KV edit and then rolls it all back.
type hardlinkRollbackEngine struct {
	Engine
	fail      bool
	mutations int
	err       error
}

type hardlinkCountingTx struct {
	Tx
	mutations *int
}

func (tx hardlinkCountingTx) Put(bucket, key, value []byte) error {
	*tx.mutations++
	return tx.Tx.Put(bucket, key, value)
}

func (tx hardlinkCountingTx) Delete(bucket, key []byte) error {
	*tx.mutations++
	return tx.Tx.Delete(bucket, key)
}

func (engine *hardlinkRollbackEngine) Update(ctx context.Context, mutate func(Tx) error) error {
	return engine.Engine.Update(ctx, func(tx Tx) error {
		if err := mutate(hardlinkCountingTx{tx, &engine.mutations}); err != nil {
			return err
		}
		if engine.fail {
			return engine.err
		}
		return nil
	})
}

func TestHardlinkFailedTransactionsPreserveRAMAndNativeState(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			options := hardlinkMetadataOptions(t, kind)
			engine, ns := openHardlinkMetadata(t, options)
			left := createHardlinkEntry(t, ns, 1, "left", KindDirectory)
			right := createHardlinkEntry(t, ns, 1, "right", KindDirectory)
			subdir := createHardlinkEntry(t, ns, left.Inode, "subdir", KindDirectory)
			file := createHardlinkEntry(t, ns, left.Inode, "original", KindFile)
			victim := createHardlinkEntry(t, ns, right.Inode, "victim", KindFile)
			single := createHardlinkEntry(t, ns, right.Inode, "single", KindFile)
			for _, entry := range []*Entry{&file, &victim, &single} {
				entry.Size, entry.Chunks = 4, []chunk.Ref{{Hash: chunk.Hash([]byte("data")), Codec: "raw", RawSize: 4, StoredSize: 4}}
				if err := ns.Update(ctx, *entry); err != nil {
					t.Fatal(err)
				}
			}
			for _, name := range []Dentry{{right.Inode, "alias", file.Inode}, {left.Inode, "victim-alias", victim.Inode}} {
				if _, err := ns.Link(ctx, name.Inode, name.Parent, name.Name); err != nil {
					t.Fatal(err)
				}
			}
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			before := ns.Snapshot()
			guard := &hardlinkRollbackEngine{Engine: engine, fail: true, err: errors.New("injected hardlink transaction rollback")}
			ns.store.Engine = guard
			for _, test := range []struct {
				name string
				run  func() error
			}{
				{"link", func() error { _, err := ns.Link(ctx, file.Inode, right.Inode, "new-alias"); return err }},
				{"unlink-canonical", func() error { _, err := ns.Unlink(ctx, left.Inode, "original", UnlinkAny); return err }},
				{"unlink-last-with-chunks", func() error { _, err := ns.Unlink(ctx, right.Inode, "single", UnlinkAny); return err }},
				{"unlink-directory", func() error { _, err := ns.Unlink(ctx, left.Inode, "subdir", UnlinkAny); return err }},
				{"rename-cross-directory", func() error { _, err := ns.RenameEntry(ctx, left.Inode, "original", right.Inode, "moved"); return err }},
				{"rename-replace-live-target", func() error { _, err := ns.RenameEntry(ctx, left.Inode, "original", right.Inode, "victim"); return err }},
				{"rename-replace-last-with-chunks", func() error { _, err := ns.RenameEntry(ctx, left.Inode, "original", right.Inode, "single"); return err }},
			} {
				t.Run(test.name, func(t *testing.T) {
					guard.mutations = 0
					if err := test.run(); !errors.Is(err, guard.err) || guard.mutations == 0 {
						t.Fatalf("mutation did not execute and roll back native writes: mutations=%d err=%v", guard.mutations, err)
					}
					assertHardlinkSnapshot(t, ns.Snapshot(), before)
					persisted, err := (&EngineStore{Engine: engine}).Load(ctx)
					if err != nil {
						t.Fatal(err)
					}
					assertHardlinkSnapshot(t, persisted, before)
				})
			}
			guard.mutations = 0
			if _, err := ns.RenameEntry(ctx, left.Inode, "original", right.Inode, "alias"); err != nil || guard.mutations != 0 {
				t.Fatalf("same-inode rename must not mutate a transaction: mutations=%d err=%v", guard.mutations, err)
			}
			assertHardlinkSnapshot(t, ns.Snapshot(), before)
			guard.fail = false
			for _, test := range []struct {
				name string
				want error
				run  func() error
			}{
				{"directory-link", ErrLinkDirectory, func() error { _, err := ns.Link(ctx, left.Inode, right.Inode, "dir-link"); return err }},
				{"duplicate-link", ErrExists, func() error { _, err := ns.Link(ctx, file.Inode, right.Inode, "alias"); return err }},
				{"missing-inode", ErrNotFound, func() error { _, err := ns.Link(ctx, 9999, right.Inode, "absent"); return err }},
				{"file-parent", ErrNotDirectory, func() error { _, err := ns.Link(ctx, file.Inode, victim.Inode, "not-a-child"); return err }},
				{"missing-unlink", ErrNotFound, func() error { _, err := ns.Unlink(ctx, right.Inode, "absent", UnlinkAny); return err }},
				{"nonempty-directory", ErrNotEmpty, func() error { _, err := ns.Unlink(ctx, 1, "left", UnlinkAny); return err }},
				{"directory-cycle", ErrInvalidMove, func() error { _, err := ns.RenameEntry(ctx, 1, "left", subdir.Inode, "cycle"); return err }},
				{"replace-directory", ErrIsDirectory, func() error { _, err := ns.RenameEntry(ctx, left.Inode, "original", left.Inode, "subdir"); return err }},
				{"replace-file-with-directory", ErrNotDirectory, func() error { _, err := ns.RenameEntry(ctx, left.Inode, "subdir", right.Inode, "victim"); return err }},
			} {
				t.Run(test.name, func(t *testing.T) {
					if err := test.run(); !errors.Is(err, test.want) {
						t.Fatalf("error=%v want=%v", err, test.want)
					}
					assertHardlinkSnapshot(t, ns.Snapshot(), before)
					persisted, err := (&EngineStore{Engine: engine}).Load(ctx)
					if err != nil {
						t.Fatal(err)
					}
					assertHardlinkSnapshot(t, persisted, before)
				})
			}
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}
			_, reopened := openHardlinkMetadata(t, options)
			assertHardlinkSnapshot(t, reopened.Snapshot(), before)
		})
	}
}

func hardlinkMetadataOptions(t *testing.T, kind string) Options {
	t.Helper()
	return Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: kind, CacheBytes: 8 << 20, SyncPolicy: SyncAlways}
}

func openHardlinkMetadata(t *testing.T, options Options) (Engine, *Namespace) {
	t.Helper()
	engine, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	ns, err := OpenNamespace(context.Background(), engine)
	if err != nil {
		t.Fatal(err)
	}
	return engine, ns
}

func createHardlinkEntry(t *testing.T, ns *Namespace, parent uint64, name string, kind Kind) Entry {
	t.Helper()
	entry, err := ns.Create(context.Background(), parent, name, kind, 0o750, 12, 34)
	if err != nil {
		t.Fatal(err)
	}
	return entry
}

func assertHardlinkSnapshot(t *testing.T, got, want Snapshot) {
	t.Helper()
	// Decoding and the RAM API may represent an empty chunk manifest as an
	// empty slice or nil. Clone both through the same semantic representation.
	got, want = cloneSnapshot(got), cloneSnapshot(want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("namespace snapshot changed: got=%+v want=%+v", got, want)
	}
}

func assertHardlinkDentries(t *testing.T, snapshot Snapshot, want []Dentry) {
	t.Helper()
	remaining := make(map[Dentry]bool, len(want))
	for _, dentry := range want {
		remaining[dentry] = true
	}
	if snapshot.Dentries == nil || len(snapshot.Dentries) != len(want) {
		t.Fatalf("snapshot omitted names: got=%v want=%v", snapshot.Dentries, want)
	}
	for _, dentry := range snapshot.Dentries {
		if !remaining[dentry] {
			t.Fatalf("unexpected or duplicate snapshot name: %+v", dentry)
		}
		delete(remaining, dentry)
	}
	if len(remaining) != 0 {
		t.Fatalf("snapshot omitted aliases: %v", remaining)
	}
}

func assertHardlinkNlink(t *testing.T, ns *Namespace, inode uint64, count uint32) {
	t.Helper()
	entry, err := ns.Get(inode)
	if err != nil || entry.Nlink != count {
		t.Fatalf("inode %d: nlink=%d want=%d err=%v", inode, entry.Nlink, count, err)
	}
}

func assertHardlinkAliases(t *testing.T, ns *Namespace, want Snapshot, inode uint64) {
	t.Helper()
	expected := want.Entries[inode]
	for _, dentry := range want.Dentries {
		if dentry.Inode != inode {
			continue
		}
		got, err := ns.Lookup(dentry.Parent, dentry.Name)
		expected.Parent, expected.Name = dentry.Parent, dentry.Name
		if err != nil || !reflect.DeepEqual(got, expected) {
			t.Fatalf("alias %d/%s: got=%+v want=%+v err=%v", dentry.Parent, dentry.Name, got, expected, err)
		}
		attributes, err := ns.LookupAttr(dentry.Parent, dentry.Name)
		if err != nil || attributes.Inode != inode || attributes.Nlink != expected.Nlink || attributes.Parent != dentry.Parent || attributes.Name != dentry.Name || len(attributes.Chunks) != 0 {
			t.Fatalf("alias attribute lookup: %+v %v", attributes, err)
		}
	}
}

func assertHardlinkNameMissing(t *testing.T, ns *Namespace, parent uint64, name string) {
	t.Helper()
	if _, err := ns.Lookup(parent, name); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted name %d/%s reappeared: %v", parent, name, err)
	}
	entries, err := ns.List(parent)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name == name {
			t.Fatalf("deleted name %d/%s remains in directory", parent, name)
		}
	}
}

func assertHardlinkChunkRecords(t *testing.T, engine Engine, inode uint64, want int) {
	t.Helper()
	if syncer, ok := engine.(Syncer); ok {
		if err := syncer.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	count := 0
	if err := engine.View(context.Background(), func(tx ReadTx) error {
		return tx.ForEach([]byte(chunksBucket), inodeKey(inode), func(_, _ []byte) error { count++; return nil })
	}); err != nil {
		t.Fatal(err)
	}
	if count != want {
		t.Fatalf("inode %d chunk records=%d want=%d", inode, count, want)
	}
}
