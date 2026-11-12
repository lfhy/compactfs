package meta

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestExchangeTimestampsAreAtomicAndFenceDelayedWrites(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		for _, sameParent := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/same-parent=%t", kind, sameParent), func(t *testing.T) {
				engine, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
				left := createHardlinkEntry(t, ns, 1, "left", KindDirectory)
				right := left
				if !sameParent {
					right = createHardlinkEntry(t, ns, 1, "right", KindDirectory)
				}
				source := createHardlinkEntry(t, ns, left.Inode, "source", KindFile)
				target := createHardlinkEntry(t, ns, right.Inode, "target", KindDirectory)
				beforeLeft, _ := ns.Get(left.Inode)
				beforeRight, _ := ns.Get(right.Inode)
				pending := ns.ReplayWriteStamp(time.Unix(100, 3).UTC(), time.Unix(101, 4).UTC())
				if _, err := ns.RenameEntryFlags(ctx, left.Inode, "source", right.Inode, "target", RenameExchange); err != nil {
					t.Fatal(err)
				}
				afterSource, _ := ns.Get(source.Inode)
				afterTarget, _ := ns.Get(target.Inode)
				afterLeft, _ := ns.Get(left.Inode)
				afterRight, _ := ns.Get(right.Inode)
				if !afterSource.ChangeTime.After(source.ChangeTime) || !afterSource.ChangeTime.Equal(afterTarget.ChangeTime) || !afterSource.ModTime.Equal(source.ModTime) || !afterTarget.ModTime.Equal(target.ModTime) || !afterSource.AccessTime.Equal(source.AccessTime) || !afterTarget.AccessTime.Equal(target.AccessTime) {
					t.Fatal("exchange changed wrong inode timestamp fields")
				}
				if !afterLeft.ModTime.After(beforeLeft.ModTime) || !afterRight.ModTime.After(beforeRight.ModTime) || !afterLeft.ModTime.Equal(afterRight.ModTime) || !afterLeft.ChangeTime.Equal(afterSource.ChangeTime) || !afterRight.ChangeTime.Equal(afterSource.ChangeTime) {
					t.Fatal("exchange did not atomically update both parent directories")
				}
				if _, err := ns.UpdateFileChunk(ctx, source.Inode, FileChunkUpdate{Size: 0, Count: 0, Index: -1, WriteStamp: pending}); err != nil {
					t.Fatal(err)
				}
				afterPublish, _ := ns.Get(source.Inode)
				if !afterPublish.ChangeTime.Equal(afterSource.ChangeTime) || !afterPublish.ModTime.Equal(pending.ModTime) {
					t.Fatal("old data publication rolled back exchange ctime")
				}
				if err := engine.(Syncer).Sync(ctx); err != nil {
					t.Fatal(err)
				}
				persisted, err := (&EngineStore{Engine: engine}).Load(ctx)
				if err != nil {
					t.Fatal(err)
				}
				assertHardlinkSnapshot(t, persisted, ns.Snapshot())
			})
		}
	}
}

func TestRejectedExchangeDoesNotPublishTimestampFence(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			engine, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
			source := createHardlinkEntry(t, ns, 1, "source", KindFile)
			createHardlinkEntry(t, ns, 1, "target", KindFile)
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			pending := ns.ReplayWriteStamp(time.Unix(100, 3).UTC(), time.Unix(101, 4).UTC())
			before := ns.Snapshot()
			guard := &hardlinkRollbackEngine{Engine: engine, fail: true, err: errors.New("exchange timestamp rollback")}
			ns.store.Engine = guard
			if _, err := ns.RenameEntryFlags(ctx, 1, "source", 1, "target", RenameExchange); !errors.Is(err, guard.err) {
				t.Fatal(err)
			}
			assertHardlinkSnapshot(t, ns.Snapshot(), before)
			ns.store.Engine = engine
			if _, err := ns.UpdateFileChunk(ctx, source.Inode, FileChunkUpdate{Size: 0, Count: 0, Index: -1, WriteStamp: pending}); err != nil {
				t.Fatal(err)
			}
			after, _ := ns.Get(source.Inode)
			if !after.ChangeTime.Equal(pending.ChangeTime) || !after.ModTime.Equal(pending.ModTime) {
				t.Fatal("failed exchange fenced a valid older pending write")
			}
		})
	}
}

func TestRenameNoReplaceChecksExistenceBeforeAliasOrType(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			_, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
			dir := createHardlinkEntry(t, ns, 1, "dir", KindDirectory)
			sub := createHardlinkEntry(t, ns, dir.Inode, "sub", KindDirectory)
			file := createHardlinkEntry(t, ns, 1, "file", KindFile)
			if _, err := ns.Link(ctx, file.Inode, 1, "alias"); err != nil {
				t.Fatal(err)
			}
			before := ns.Snapshot()
			for _, pair := range []struct {
				p  uint64
				n  string
				np uint64
				nn string
			}{{1, "file", 1, "alias"}, {1, "file", 1, "file"}, {1, "file", 1, "dir"}, {1, "dir", 1, "file"}, {1, "dir", dir.Inode, "sub"}} {
				if _, err := ns.RenameEntryFlags(ctx, pair.p, pair.n, pair.np, pair.nn, RenameNoReplace); !errors.Is(err, ErrExists) {
					t.Fatalf("noreplace %+v: %v", pair, err)
				}
				assertHardlinkSnapshot(t, ns.Snapshot(), before)
			}
			if _, err := ns.RenameEntryFlags(ctx, 1, "missing", 1, "file", RenameNoReplace); !errors.Is(err, ErrNotFound) {
				t.Fatal(err)
			}
			if _, err := ns.RenameEntryFlags(ctx, 1, "dir", sub.Inode, "cycle", RenameNoReplace); !errors.Is(err, ErrInvalidMove) {
				t.Fatal(err)
			}
			if _, err := ns.RenameEntryFlags(ctx, 1, "file", dir.Inode, "moved", RenameNoReplace); err != nil {
				t.Fatal(err)
			}
			if got, err := ns.Lookup(dir.Inode, "moved"); err != nil || got.Inode != file.Inode || got.Nlink != 2 {
				t.Fatalf("noreplace new name: %+v %v", got, err)
			}
		})
	}
}

func TestExchangePreservesTypesSubtreesAliasesAndReopens(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		for _, sourceKind := range []Kind{KindFile, KindDirectory, KindSocket, KindFIFO} {
			for _, targetKind := range []Kind{KindFile, KindDirectory} {
				t.Run(fmt.Sprintf("%s/%d-%d", kind, sourceKind, targetKind), func(t *testing.T) {
					options := hardlinkMetadataOptions(t, kind)
					engine, ns := openHardlinkMetadata(t, options)
					left := createHardlinkEntry(t, ns, 1, "left", KindDirectory)
					right := createHardlinkEntry(t, ns, 1, "right", KindDirectory)
					source := createHardlinkEntry(t, ns, left.Inode, "source", sourceKind)
					target := createHardlinkEntry(t, ns, right.Inode, "target", targetKind)
					if sourceKind == KindDirectory {
						createHardlinkEntry(t, ns, source.Inode, "src-child", KindFile)
					} else {
						if _, err := ns.Link(ctx, source.Inode, 1, "src-alias"); err != nil {
							t.Fatal(err)
						}
					}
					if targetKind == KindDirectory {
						createHardlinkEntry(t, ns, target.Inode, "dst-child", KindFile)
					} else {
						if _, err := ns.Link(ctx, target.Inode, 1, "dst-alias"); err != nil {
							t.Fatal(err)
						}
					}
					if _, err := ns.RenameEntryFlags(ctx, left.Inode, "source", right.Inode, "target", RenameExchange); err != nil {
						t.Fatal(err)
					}
					for _, want := range []Dentry{{left.Inode, "source", target.Inode}, {right.Inode, "target", source.Inode}} {
						if got, err := ns.Lookup(want.Parent, want.Name); err != nil || got.Inode != want.Inode {
							t.Fatalf("exchange name %+v: %+v %v", want, got, err)
						}
					}
					if sourceKind == KindDirectory {
						if _, err := ns.Lookup(source.Inode, "src-child"); err != nil {
							t.Fatal(err)
						}
					}
					if targetKind == KindDirectory {
						if _, err := ns.Lookup(target.Inode, "dst-child"); err != nil {
							t.Fatal(err)
						}
					}
					if len(ns.OrphanInodes()) != 0 {
						t.Fatal("exchange detached an inode")
					}
					if err := ns.Snapshot().Validate(); err != nil {
						t.Fatal(err)
					}
					snapshot := ns.Snapshot()
					if err := engine.Close(); err != nil {
						t.Fatal(err)
					}
					_, ns = openHardlinkMetadata(t, options)
					assertHardlinkSnapshot(t, ns.Snapshot(), snapshot)
				})
			}
		}
	}
}

func TestExchangeRejectsBothDirectoryCycleDirectionsAndRollsBack(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			engine, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
			parent := createHardlinkEntry(t, ns, 1, "parent", KindDirectory)
			child := createHardlinkEntry(t, ns, parent.Inode, "child", KindDirectory)
			file := createHardlinkEntry(t, ns, child.Inode, "file", KindFile)
			other := createHardlinkEntry(t, ns, 1, "other", KindFile)
			if _, err := ns.Link(ctx, other.Inode, 1, "alias"); err != nil {
				t.Fatal(err)
			}
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			before := ns.Snapshot()
			for _, pair := range []struct {
				p  uint64
				n  string
				np uint64
				nn string
			}{{1, "parent", parent.Inode, "child"}, {parent.Inode, "child", 1, "parent"}, {1, "parent", child.Inode, "file"}, {child.Inode, "file", 1, "parent"}} {
				if _, err := ns.RenameEntryFlags(ctx, pair.p, pair.n, pair.np, pair.nn, RenameExchange); !errors.Is(err, ErrInvalidMove) {
					t.Fatalf("exchange cycle %+v: %v", pair, err)
				}
				assertHardlinkSnapshot(t, ns.Snapshot(), before)
			}
			for _, flags := range []RenameFlags{3, 4, 1 << 31} {
				if _, err := ns.RenameEntryFlags(ctx, 1, "other", 1, "parent", flags); !errors.Is(err, ErrRenameFlags) {
					t.Fatal(err)
				}
			}
			if _, err := ns.RenameEntryFlags(ctx, 1, "other", 1, "missing", RenameExchange); !errors.Is(err, ErrNotFound) {
				t.Fatal(err)
			}
			if _, err := ns.RenameEntryFlags(ctx, 1, "other", file.Inode, "bad-parent", RenameExchange); !errors.Is(err, ErrNotDirectory) {
				t.Fatal(err)
			}
			guard := &hardlinkRollbackEngine{Engine: engine, fail: true, err: errors.New("exchange rollback")}
			ns.store.Engine = guard
			if _, err := ns.RenameEntryFlags(ctx, 1, "other", 1, "alias", RenameExchange); err != nil || guard.mutations != 0 {
				t.Fatalf("same-inode exchange touched engine: %d %v", guard.mutations, err)
			}
			if _, err := ns.RenameEntryFlags(ctx, 1, "parent", 1, "other", RenameExchange); !errors.Is(err, guard.err) || guard.mutations == 0 {
				t.Fatalf("exchange rollback: %d %v", guard.mutations, err)
			}
			if _, err := ns.RenameEntryFlags(ctx, 1, "other", parent.Inode, "new-name", RenameNoReplace); !errors.Is(err, guard.err) {
				t.Fatalf("no replace rollback: %v", err)
			}
			assertHardlinkSnapshot(t, ns.Snapshot(), before)
			persisted, err := (&EngineStore{Engine: engine}).Load(ctx)
			if err != nil {
				t.Fatal(err)
			}
			assertHardlinkSnapshot(t, persisted, before)
		})
	}
}

func TestExchangeHasOneRAMAndNativeVisibilityPoint(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			engine, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
			source := createHardlinkEntry(t, ns, 1, "source", KindFile)
			target := createHardlinkEntry(t, ns, 1, "target", KindFile)
			var wg sync.WaitGroup
			errorsSeen := make(chan error, 2)
			wg.Add(2)
			go func() {
				defer wg.Done()
				for range 100 {
					if _, err := ns.RenameEntryFlags(ctx, 1, "source", 1, "target", RenameExchange); err != nil {
						errorsSeen <- err
						return
					}
				}
			}()
			go func() {
				defer wg.Done()
				for range 100 {
					snapshot := ns.Snapshot()
					if err := snapshot.Validate(); err != nil {
						errorsSeen <- err
						return
					}
					ids := make(map[uint64]bool)
					for _, d := range snapshot.Dentries {
						ids[d.Inode] = true
					}
					if !ids[source.Inode] || !ids[target.Inode] || len(ids) != 2 {
						errorsSeen <- errors.New("partial exchange visible")
						return
					}
				}
			}()
			wg.Wait()
			close(errorsSeen)
			for err := range errorsSeen {
				t.Fatal(err)
			}
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			persisted, err := (&EngineStore{Engine: engine}).Load(ctx)
			if err != nil {
				t.Fatal(err)
			}
			assertHardlinkSnapshot(t, persisted, ns.Snapshot())
		})
	}
}
