package meta

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	fsformat "github.com/lfhy/compactfs/fs/format"
)

func TestRetainedOrphanKeepsTimestampOrderUntilFinalReap(t *testing.T) {
	ctx := context.Background()
	for _, engineKind := range []string{EngineBolt, EnginePebble} {
		for _, replace := range []bool{false, true} {
			name := "unlink"
			if replace {
				name = "replace"
			}
			t.Run(engineKind+"/"+name, func(t *testing.T) {
				engine, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, engineKind))
				left := createHardlinkEntry(t, ns, 1, "left", KindDirectory)
				right := createHardlinkEntry(t, ns, 1, "right", KindDirectory)
				source := createHardlinkEntry(t, ns, left.Inode, "source", KindFile)
				target := createHardlinkEntry(t, ns, right.Inode, "target", KindFile)
				old := ns.ReplayWriteStamp(time.Unix(100, 7).UTC(), time.Unix(101, 8).UTC())
				if replace {
					if _, err := ns.RenameEntryRetained(ctx, left.Inode, "source", right.Inode, "target"); err != nil {
						t.Fatal(err)
					}
				} else if _, err := ns.UnlinkRetained(ctx, right.Inode, "target", UnlinkAny); err != nil {
					t.Fatal(err)
				}
				detached, err := ns.Get(target.Inode)
				if err != nil || detached.Nlink != 0 || !detached.ChangeTime.After(target.ChangeTime) || !detached.ModTime.Equal(target.ModTime) || !detached.AccessTime.Equal(target.AccessTime) {
					t.Fatalf("detached timestamps: %+v %v", detached, err)
				}
				if ns.timeOrders[target.Inode].change <= old.order {
					t.Fatal("last unlink lost the retained inode timestamp fence")
				}
				if _, err := ns.UpdateFileChunk(ctx, target.Inode, FileChunkUpdate{Size: 0, Count: 0, Index: -1, WriteStamp: old}); err != nil {
					t.Fatal(err)
				}
				after, _ := ns.Get(target.Inode)
				if !after.ChangeTime.Equal(detached.ChangeTime) || !after.ModTime.Equal(old.ModTime) {
					t.Fatalf("old in-flight write undid unlink ctime: %+v", after)
				}
				afterRight, _ := ns.Get(right.Inode)
				if !afterRight.ModTime.After(right.ModTime) || !afterRight.ChangeTime.Equal(detached.ChangeTime) {
					t.Fatal("retained unlink omitted parent timestamp update")
				}
				if replace {
					afterLeft, _ := ns.Get(left.Inode)
					afterSource, _ := ns.Get(source.Inode)
					if !afterLeft.ModTime.After(left.ModTime) || !afterLeft.ModTime.Equal(afterRight.ModTime) || !afterSource.ChangeTime.Equal(detached.ChangeTime) {
						t.Fatal("retained replacement omitted source or second-parent times")
					}
				}
				if err := engine.(Syncer).Sync(ctx); err != nil {
					t.Fatal(err)
				}
				persisted, err := (&EngineStore{Engine: engine}).Load(ctx)
				if err != nil {
					t.Fatal(err)
				}
				assertHardlinkSnapshot(t, persisted, ns.Snapshot())
				if _, err := ns.ReapOrphan(ctx, target.Inode); err != nil {
					t.Fatal(err)
				}
				if _, exists := ns.timeOrders[target.Inode]; exists {
					t.Fatal("final reap retained timestamp order state")
				}
			})
		}
	}
}

func TestOrphanPersistsWithoutNamesAndTransfersAcrossEngines(t *testing.T) {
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
			parent := createHardlinkEntry(t, ns, 1, "parent", KindDirectory)
			file := createHardlinkEntry(t, ns, parent.Inode, "file", KindFile)
			file.Size = 4
			file.Chunks = []chunk.Ref{{Hash: chunk.Hash([]byte("data")), Codec: "raw", RawSize: 4, StoredSize: 4}}
			if err := ns.Update(ctx, file); err != nil {
				t.Fatal(err)
			}
			if removed, err := ns.UnlinkRetained(ctx, parent.Inode, "file", UnlinkAny); err != nil || removed.Inode != file.Inode {
				t.Fatalf("detach: %+v %v", removed, err)
			}
			if _, err := ns.Unlink(ctx, 1, "parent", UnlinkAny); err != nil {
				t.Fatal(err)
			}
			replacement := createHardlinkEntry(t, ns, 1, "parent", KindFile)
			if got, err := ns.Path(file.Inode); err != nil || got != "/parent/file" {
				t.Fatalf("detached historical path: %q %v", got, err)
			}
			if e, err := ns.Get(file.Inode); err != nil || e.Nlink != 0 || len(e.Chunks) != 1 {
				t.Fatalf("detached inode: %+v %v", e, err)
			}
			if _, err := ns.UnlinkInode(ctx, file.Inode); !errors.Is(err, ErrNotFound) {
				t.Fatalf("canonical unlink of orphan: %v", err)
			}
			if _, err := ns.RenameReplace(ctx, file.Inode, 1, "new-name"); !errors.Is(err, ErrNotFound) {
				t.Fatalf("canonical rename of orphan: %v", err)
			}
			if _, err := ns.Link(ctx, file.Inode, 1, "new-link"); !errors.Is(err, ErrNotFound) {
				t.Fatalf("link of orphan: %v", err)
			}
			if err := ns.Snapshot().Validate(); err != nil {
				t.Fatal(err)
			}
			before := ns.Snapshot()
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}
			engine, ns = openHardlinkMetadata(t, options)
			assertHardlinkSnapshot(t, ns.Snapshot(), before)
			// Snapshot/inspection retain orphan chunk roots even without a reachable name.
			image := filepath.Join(t.TempDir(), "orphan.db")
			if _, err := Export(ctx, engine.(Snapshotter), image); err != nil {
				t.Fatal(err)
			}
			inspection, err := InspectBoltFile(ctx, image)
			if err != nil || len(inspection.References) != 1 || inspection.References[0] != file.Chunks[0] {
				t.Fatalf("orphan roots omitted: %+v %v", inspection, err)
			}
			other := EnginePebble
			if kind == EnginePebble {
				other = EngineBolt
			}
			destination := hardlinkMetadataOptions(t, other)
			if err := Import(ctx, image, destination); err != nil {
				t.Fatal(err)
			}
			_, restored := openHardlinkMetadata(t, destination)
			assertHardlinkSnapshot(t, restored.Snapshot(), before)
			// Save is used by snapshot rewrites; it must not add a canonical dentry.
			savedEngine, _ := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
			if err := (&EngineStore{Engine: savedEngine}).Save(ctx, before); err != nil {
				t.Fatal(err)
			}
			saved, err := OpenNamespace(ctx, savedEngine)
			if err != nil {
				t.Fatal(err)
			}
			assertHardlinkSnapshot(t, saved.Snapshot(), before)
			if retired, err := ns.ReapOrphan(ctx, file.Inode); err != nil || retired.Inode != file.Inode || len(retired.Chunks) != 1 {
				t.Fatalf("reap: %+v %v", retired, err)
			}
			got, err := ns.Lookup(1, "parent")
			if err != nil || got.Inode != replacement.Inode {
				t.Fatalf("reaper touched reused name: %+v %v", got, err)
			}
			if _, err := ns.Get(file.Inode); !errors.Is(err, ErrNotFound) {
				t.Fatalf("orphan survived reaping: %v", err)
			}
			assertHardlinkChunkRecords(t, engine, file.Inode, 0)
			// Empty marker removal also survives a native reopen.
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}
			_, ns = openHardlinkMetadata(t, options)
			if len(ns.OrphanInodes()) != 0 {
				t.Fatal("reaped marker persisted")
			}
		})
	}
}

func TestOrphanTopologyRollbackIsAtomic(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			engine, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
			source := createHardlinkEntry(t, ns, 1, "source", KindFile)
			target := createHardlinkEntry(t, ns, 1, "target", KindFile)
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			guard := &hardlinkRollbackEngine{Engine: engine, fail: true, err: errors.New("orphan transaction rollback")}
			ns.store.Engine = guard
			before := ns.Snapshot()
			for _, run := range []func() error{
				func() error { _, err := ns.UnlinkRetained(ctx, 1, "target", UnlinkAny); return err },
				func() error { _, err := ns.RenameEntryRetained(ctx, 1, "source", 1, "target"); return err },
			} {
				if err := run(); !errors.Is(err, guard.err) {
					t.Fatalf("detach did not fail: %v", err)
				}
				assertHardlinkSnapshot(t, ns.Snapshot(), before)
				persisted, err := (&EngineStore{Engine: engine}).Load(ctx)
				if err != nil {
					t.Fatal(err)
				}
				assertHardlinkSnapshot(t, persisted, before)
			}
			guard.fail = false
			if _, err := ns.RenameEntryRetained(ctx, 1, "source", 1, "target"); err != nil {
				t.Fatal(err)
			}
			before = ns.Snapshot()
			guard.fail = true
			if _, err := ns.ReapOrphan(ctx, target.Inode); !errors.Is(err, guard.err) {
				t.Fatalf("reap did not fail: %v", err)
			}
			assertHardlinkSnapshot(t, ns.Snapshot(), before)
			persisted, err := (&EngineStore{Engine: engine}).Load(ctx)
			if err != nil {
				t.Fatal(err)
			}
			assertHardlinkSnapshot(t, persisted, before)
			guard.fail = false
			if _, err := ns.ReapOrphan(ctx, target.Inode); err != nil {
				t.Fatal(err)
			}
			if got, err := ns.Lookup(1, "target"); err != nil || got.Inode != source.Inode {
				t.Fatalf("replacement lost after reap: %+v %v", got, err)
			}
		})
	}
}
