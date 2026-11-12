package meta

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
)

func enableChanges(t *testing.T, ns *Namespace, capacity int) ChangeCursor {
	t.Helper()
	cursor, err := ns.EnableChangeJournal(capacity)
	if err != nil {
		t.Fatal(err)
	}
	return cursor
}

func assertChangeBatch(t *testing.T, ns *Namespace, after *ChangeCursor, inodes []uint64, names ...DentryChange) ChangeBatch {
	t.Helper()
	page, err := ns.ReadChanges(*after, MaxChangeReadLimit)
	if err != nil || page.Reset || len(page.Batches) != 1 || page.Next != page.Head || page.Next.Sequence != after.Sequence+1 {
		t.Fatalf("expected one complete publication after %+v: %+v %v", *after, page, err)
	}
	batch := page.Batches[0]
	if len(batch.Inodes) != len(inodes) || !reflect.DeepEqual(batch.Dentries, names) {
		t.Fatalf("unexpected invalidation set: %+v; IDs %v names %+v", batch, inodes, names)
	}
	for _, inode := range inodes {
		found := false
		for _, invalidation := range batch.Inodes {
			found = found || invalidation.Inode == inode
		}
		if !found {
			t.Fatalf("missing invalidation of inode %d: %+v", inode, batch)
		}
	}
	*after = page.Next
	return batch
}

func assertNoChanges(t *testing.T, ns *Namespace, after ChangeCursor) {
	t.Helper()
	page, err := ns.ReadChanges(after, MaxChangeReadLimit)
	if err != nil || page.Reset || len(page.Batches) != 0 || page.Head != after || page.Next != after {
		t.Fatalf("unexpected publication: %+v %v", page, err)
	}
}

func TestChangeJournalDisabledAndBoundedInputs(t *testing.T) {
	ns, err := OpenNamespace(context.Background(), NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	file := createHardlinkEntry(t, ns, 1, "file", KindFile)
	if ns.changes != nil {
		t.Fatal("journal enabled by default")
	}
	entry, cursor, err := ns.GetAttrSnapshot(file.Inode)
	if err != nil || cursor != (ChangeCursor{}) || entry.Chunks != nil {
		t.Fatal(entry, cursor, err)
	}
	page, err := ns.ReadChanges(cursor, 1)
	if !errors.Is(err, ErrChangeJournalDisabled) || !page.Reset {
		t.Fatal(page, err)
	}
	for _, capacity := range []int{-1, 0, MaxChangeJournalCapacity + 1} {
		if _, err := ns.EnableChangeJournal(capacity); err == nil || ns.changes != nil {
			t.Fatalf("accepted capacity %d", capacity)
		}
	}
	for _, limit := range []int{-1, 0, MaxChangeReadLimit + 1} {
		if _, err := ns.ReadChanges(cursor, limit); err == nil {
			t.Fatalf("accepted read limit %d", limit)
		}
	}
	// The disabled publication hook and point snapshot must not allocate,
	// including a large manifest that the snapshot must not copy.
	ns.mu.Lock()
	large := ns.snapshot.Entries[file.Inode]
	large.Chunks = make([]chunk.Ref, 10000)
	ns.snapshot.Entries[file.Inode] = large
	ns.mu.Unlock()
	if allocs := testing.AllocsPerRun(100, func() {
		ns.mu.Lock()
		ns.recordChangeLocked(true, Dentry{Parent: 1, Name: "file"}, Dentry{}, 1, file.Inode)
		ns.mu.Unlock()
		_, _, _ = ns.GetAttrSnapshot(file.Inode)
		_, _, _ = ns.LookupAttrSnapshot(1, "file")
	}); allocs != 0 {
		t.Fatalf("disabled journal/point snapshots allocated: %v", allocs)
	}
	if ns.changes != nil {
		t.Fatal("disabled hook created journal")
	}
}

func TestChangeJournalResetPaginationAndOwnership(t *testing.T) {
	ctx := context.Background()
	ns, err := OpenNamespace(ctx, NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	start := enableChanges(t, ns, 2)
	if same := enableChanges(t, ns, 2); same != start {
		t.Fatal("same-capacity enable reset cursor")
	}
	first := createHardlinkEntry(t, ns, 1, "first", KindFile)
	_, firstCursor, _ := ns.GetAttrSnapshot(first.Inode)
	second := createHardlinkEntry(t, ns, 1, "second", KindFile)
	page, err := ns.ReadChanges(start, 1)
	if err != nil || page.Reset || len(page.Batches) != 1 || page.Next != firstCursor || page.Next == page.Head {
		t.Fatal(page, err)
	}
	// Returned arrays cannot mutate the retained ring.
	page.Batches[0].Inodes[0].Inode = 999
	page.Batches[0].Dentries[0].Name = "corrupt"
	again, err := ns.ReadChanges(start, 1)
	if err != nil || again.Batches[0].Inodes[0].Inode == 999 || again.Batches[0].Dentries[0].Name != "first" {
		t.Fatal(again, err)
	}
	tail, err := ns.ReadChanges(again.Next, 1)
	if err != nil || tail.Reset || len(tail.Batches) != 1 || tail.Next != tail.Head || tail.Batches[0].Dentries[0].Name != "second" {
		t.Fatal(tail, err)
	}
	createHardlinkEntry(t, ns, 1, "third", KindFile)
	overflow, err := ns.ReadChanges(start, 1)
	if err != nil || !overflow.Reset || len(overflow.Batches) != 0 || overflow.Next != overflow.Head {
		t.Fatal(overflow, err)
	}
	retained, err := ns.ReadChanges(firstCursor, 2)
	if err != nil || retained.Reset || len(retained.Batches) != 2 {
		t.Fatal(retained, err)
	}
	future := retained.Head
	future.Sequence++
	if page, err := ns.ReadChanges(future, 1); err != nil || !page.Reset {
		t.Fatal(page, err)
	}
	other, err := OpenNamespace(ctx, NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	foreign := enableChanges(t, other, 2)
	if page, err := ns.ReadChanges(foreign, 1); err != nil || !page.Reset {
		t.Fatal("foreign namespace cursor accepted", page, err)
	}
	replaced := enableChanges(t, ns, 3)
	if replaced.Incarnation == retained.Head.Incarnation || replaced.Sequence != 0 {
		t.Fatal("capacity change retained incarnation", replaced)
	}
	if page, err := ns.ReadChanges(retained.Head, 1); err != nil || !page.Reset {
		t.Fatal(page, err)
	}
	ns.DisableChangeJournal()
	if ns.changes != nil {
		t.Fatal("disable retained ring")
	}
	if reenabled := enableChanges(t, ns, 3); reenabled.Incarnation == replaced.Incarnation {
		t.Fatal("enable after disable reused incarnation")
	}
	// Names longer than the journal bound remain valid metadata names. They
	// force RESET instead of retaining an unbounded payload in a fixed ring.
	_, beforeLong, _ := ns.GetAttrSnapshot(second.Inode)
	createHardlinkEntry(t, ns, 1, strings.Repeat("x", MaxChangeNameBytes+1), KindFile)
	if page, err := ns.ReadChanges(beforeLong, 1); err != nil || !page.Reset || page.Head.Generation == beforeLong.Generation {
		t.Fatal("long name was retained instead of resetting", page, err)
	}
	ns.mu.RLock()
	for _, record := range ns.changes.records {
		if record.dentryCount != 0 || record.inodeCount != 0 {
			t.Fatal("reset retained records")
		}
	}
	ns.mu.RUnlock()
}

func TestChangeJournalAllLivePublicationsAcrossEngines(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			_, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
			cursor := enableChanges(t, ns, 64)
			left := createHardlinkEntry(t, ns, 1, "left", KindDirectory)
			assertChangeBatch(t, ns, &cursor, []uint64{1, left.Inode}, DentryChange{1, "left"})
			right := createHardlinkEntry(t, ns, 1, "right", KindDirectory)
			assertChangeBatch(t, ns, &cursor, []uint64{1, right.Inode}, DentryChange{1, "right"})
			file := createHardlinkEntry(t, ns, left.Inode, "file", KindFile)
			assertChangeBatch(t, ns, &cursor, []uint64{left.Inode, file.Inode}, DentryChange{left.Inode, "file"})
			mode := uint32(0o600)
			if _, err := ns.UpdateAttributes(ctx, file.Inode, AttributeUpdate{Mode: &mode}); err != nil {
				t.Fatal(err)
			}
			attrs := assertChangeBatch(t, ns, &cursor, []uint64{file.Inode})
			if attrs.Inodes[0].Content || attrs.Inodes[0].Removed {
				t.Fatal("attribute update marked content or removed", attrs)
			}
			first := chunk.Ref{Hash: chunk.Hash([]byte("first")), Codec: "raw", RawSize: 4, StoredSize: 4}
			second := chunk.Ref{Hash: chunk.Hash([]byte("second")), Codec: "raw", RawSize: 4, StoredSize: 4}
			file, _ = ns.Get(file.Inode)
			file.Size, file.Chunks = 4, []chunk.Ref{first}
			if err := ns.Update(ctx, file); err != nil {
				t.Fatal(err)
			}
			if batch := assertChangeBatch(t, ns, &cursor, []uint64{file.Inode}); !batch.Inodes[0].Content {
				t.Fatal("Update omitted content invalidation")
			}
			if _, err := ns.Modify(ctx, file.Inode, func(entry *Entry) error { entry.Size = 8; return nil }); err != nil {
				t.Fatal(err)
			}
			assertChangeBatch(t, ns, &cursor, []uint64{file.Inode})
			if _, err := ns.UpdateFileChunk(ctx, file.Inode, FileChunkUpdate{Size: 8, Count: 2, Index: 1, Ref: first}); err != nil {
				t.Fatal(err)
			}
			assertChangeBatch(t, ns, &cursor, []uint64{file.Inode})
			if changed, err := ns.ReplaceChunk(ctx, file.Inode, 1, first, second); err != nil || !changed {
				t.Fatal(changed, err)
			}
			if batch := assertChangeBatch(t, ns, &cursor, []uint64{file.Inode}); !batch.Inodes[0].Content {
				t.Fatal("background CAS omitted content invalidation")
			}
			if _, err := ns.ClearChunks(ctx, file.Inode, 0, 1); err != nil {
				t.Fatal(err)
			}
			assertChangeBatch(t, ns, &cursor, []uint64{file.Inode})
			if _, err := ns.UpdateFileChunk(ctx, file.Inode, FileChunkUpdate{Size: 0, Count: 0, Index: -1}); err != nil {
				t.Fatal(err)
			}
			assertChangeBatch(t, ns, &cursor, []uint64{file.Inode})
			if _, err := ns.Link(ctx, file.Inode, right.Inode, "alias"); err != nil {
				t.Fatal(err)
			}
			assertChangeBatch(t, ns, &cursor, []uint64{file.Inode, right.Inode}, DentryChange{right.Inode, "alias"})
			if _, err := ns.RenameEntry(ctx, left.Inode, "file", right.Inode, "moved"); err != nil {
				t.Fatal(err)
			}
			assertChangeBatch(t, ns, &cursor, []uint64{file.Inode, left.Inode, right.Inode}, DentryChange{left.Inode, "file"}, DentryChange{right.Inode, "moved"})
			target := createHardlinkEntry(t, ns, left.Inode, "target", KindFile)
			assertChangeBatch(t, ns, &cursor, []uint64{target.Inode, left.Inode}, DentryChange{left.Inode, "target"})
			if _, err := ns.RenameEntryFlags(ctx, right.Inode, "moved", left.Inode, "target", RenameExchange); err != nil {
				t.Fatal(err)
			}
			assertChangeBatch(t, ns, &cursor, []uint64{file.Inode, target.Inode, left.Inode, right.Inode}, DentryChange{right.Inode, "moved"}, DentryChange{left.Inode, "target"})
			if _, err := ns.RenameEntryFlags(ctx, left.Inode, "target", left.Inode, "noreplace", RenameNoReplace); err != nil {
				t.Fatal(err)
			}
			assertChangeBatch(t, ns, &cursor, []uint64{file.Inode, left.Inode}, DentryChange{left.Inode, "target"}, DentryChange{left.Inode, "noreplace"})
			if _, err := ns.Unlink(ctx, right.Inode, "alias", UnlinkAny); err != nil {
				t.Fatal(err)
			}
			assertChangeBatch(t, ns, &cursor, []uint64{file.Inode, right.Inode}, DentryChange{right.Inode, "alias"})
			if _, err := ns.UnlinkRetained(ctx, left.Inode, "noreplace", UnlinkAny); err != nil {
				t.Fatal(err)
			}
			orphan := assertChangeBatch(t, ns, &cursor, []uint64{file.Inode, left.Inode}, DentryChange{left.Inode, "noreplace"})
			for _, invalidation := range orphan.Inodes {
				if invalidation.Removed {
					t.Fatal("retained orphan marked removed", orphan)
				}
			}
			if _, err := ns.ReapOrphan(ctx, file.Inode); err != nil {
				t.Fatal(err)
			}
			if retired := assertChangeBatch(t, ns, &cursor, []uint64{file.Inode}); !retired.Inodes[0].Removed {
				t.Fatal("final orphan retirement omitted removed flag")
			}
			source, _ := ns.Get(target.Inode)
			restored, displaced, err := ns.RestoreEntry(ctx, source, right.Inode, "moved", true)
			if err != nil || displaced.Inode != target.Inode {
				t.Fatal(restored, displaced, err)
			}
			assertChangeBatch(t, ns, &cursor, []uint64{restored.Inode, displaced.Inode, right.Inode}, DentryChange{right.Inode, "moved"})
			if _, err := ns.Unlink(ctx, right.Inode, "moved", UnlinkAny); err != nil {
				t.Fatal(err)
			}
			assertChangeBatch(t, ns, &cursor, []uint64{restored.Inode, right.Inode}, DentryChange{right.Inode, "moved"})
			// Symlink/device creation uses the same complete publication hook.
			symlink, err := ns.Symlink(ctx, left.Inode, "link", "dest", 1, 2)
			if err != nil {
				t.Fatal(err)
			}
			assertChangeBatch(t, ns, &cursor, []uint64{symlink.Inode, left.Inode}, DentryChange{left.Inode, "link"})
			device, err := ns.CreateDevice(ctx, right.Inode, "device", KindCharDevice, 0o600, 1, 2, 0)
			if err != nil {
				t.Fatal(err)
			}
			assertChangeBatch(t, ns, &cursor, []uint64{device.Inode, right.Inode}, DentryChange{right.Inode, "device"})
		})
	}
}

func TestChangeJournalConcurrentSnapshotAndExchange(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			_, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
			first := createHardlinkEntry(t, ns, 1, "first", KindFile)
			second := createHardlinkEntry(t, ns, 1, "second", KindFile)
			start := enableChanges(t, ns, 128)
			var wg sync.WaitGroup
			wg.Add(1)
			done := make(chan struct{})
			go func() {
				defer wg.Done()
				defer close(done)
				for i := 0; i < 80; i++ {
					if _, err := ns.RenameEntryFlags(ctx, 1, "first", 1, "second", RenameExchange); err != nil {
						t.Error(err)
						return
					}
				}
			}()
			defer wg.Wait()
			for {
				entry, cursor, err := ns.LookupAttrSnapshot(1, "first")
				if err != nil || cursor.Incarnation != start.Incarnation || cursor.Generation != start.Generation {
					t.Fatal(entry, cursor, err)
				}
				want := first.Inode
				if cursor.Sequence%2 != 0 {
					want = second.Inode
				}
				if entry.Inode != want || entry.Name != "first" || entry.Parent != 1 || entry.Chunks != nil {
					t.Fatalf("name snapshot and cursor span publications: %+v %+v", entry, cursor)
				}
				page, pageCursor, err := ns.ReadDirPageSnapshot(ctx, 1, "", 8)
				if err != nil || len(page) != 2 {
					t.Fatal(page, err)
				}
				want = first.Inode
				if pageCursor.Sequence%2 != 0 {
					want = second.Inode
				}
				if page[0].Inode != want || page[0].Name != "first" || page[1].Inode == want || page[1].Name != "second" {
					t.Fatalf("directory page and cursor span publications: %+v %+v", page, pageCursor)
				}
				select {
				case <-done:
					wg.Wait()
					changes, err := ns.ReadChanges(start, 128)
					if err != nil || changes.Reset || len(changes.Batches) != 80 {
						t.Fatal(changes, err)
					}
					for _, batch := range changes.Batches {
						if len(batch.Inodes) != 3 || len(batch.Dentries) != 2 {
							t.Fatal("split/partial exchange event", batch)
						}
					}
					return
				default:
				}
			}
		})
	}
}

func TestChangeJournalNativeAcceptanceAndRollback(t *testing.T) {
	for _, kind := range []string{EngineBolt, EnginePebble} {
		for _, operation := range []string{"attributes", "file-chunk", "replace-chunk", "modify"} {
			for _, outcome := range []string{"commit", "rollback", "cancel"} {
				t.Run(kind+"/"+operation+"/"+outcome, func(t *testing.T) {
					engine, _ := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
					fixture := readerProgressState(t, engine, operation)
					start := enableChanges(t, fixture.ns, 4)
					gate := newMetadataCommitGate(t)
					defer gate.unblock()
					failure := errors.New("native journal test rollback")
					if outcome == "rollback" {
						gate.fail = failure
					}
					fixture.ns.store.Engine = &pausedMetadataEngine{Engine: engine, gate: gate}
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					finished := make(chan error, 1)
					go func() { finished <- fixture.change(ctx) }()
					<-gate.entered
					// Native edits have run, but neither the new RAM image nor its
					// cursor may become visible before transaction acceptance.
					before, cursor, err := fixture.ns.GetAttrSnapshot(fixture.file.Inode)
					want := fixture.file
					want.Chunks = nil
					if err != nil || cursor != start || !reflect.DeepEqual(before, want) {
						t.Fatal(before, cursor, err)
					}
					assertNoChanges(t, fixture.ns, start)
					if outcome == "cancel" {
						cancel()
						failure = context.Canceled
					} else {
						gate.unblock()
					}
					err = <-finished
					gate.unblock()
					if outcome == "commit" {
						if err != nil {
							t.Fatal(err)
						}
						assertChangeBatch(t, fixture.ns, &start, []uint64{fixture.file.Inode})
					} else {
						if !errors.Is(err, failure) {
							t.Fatal(err)
						}
						assertNoChanges(t, fixture.ns, start)
						assertMetadataEntry(t, fixture.ns, fixture.file)
					}
					fixture.ns.store.Engine = engine
					if err := engine.(Syncer).Sync(context.Background()); err != nil {
						t.Fatal(err)
					}
					persisted, err := (&EngineStore{Engine: engine}).Load(context.Background())
					if err != nil {
						t.Fatal(err)
					}
					assertHardlinkSnapshot(t, fixture.ns.Snapshot(), persisted)
				})
			}
		}
	}
}

func TestChangeJournalFullQueueAdmission(t *testing.T) {
	for _, operation := range []string{"attributes", "file-chunk", "replace-chunk", "modify"} {
		for _, outcome := range []string{"accept", "cancel"} {
			t.Run(operation+"/"+outcome, func(t *testing.T) {
				engine := directoryEngine(t, "bolt").(*BoltEngine)
				fixture := readerProgressState(t, engine, operation)
				start := enableChanges(t, fixture.ns, 4)
				gate := newMetadataCommitGate(t)
				defer gate.unblock()
				if err := engine.UpdateAsync(context.Background(), func(Tx) error {
					close(gate.entered)
					<-gate.release
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				<-gate.entered
				for range cap(engine.updates) {
					if err := engine.UpdateAsync(context.Background(), func(Tx) error { return nil }); err != nil {
						t.Fatal(err)
					}
				}
				observed := &observedMetadataQueue{BoltEngine: engine, entered: make(chan struct{})}
				fixture.ns.store.Engine = observed
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				finished := make(chan error, 1)
				go func() { finished <- fixture.change(ctx) }()
				<-observed.entered
				before, cursor, err := fixture.ns.GetAttrSnapshot(fixture.file.Inode)
				want := fixture.file
				want.Chunks = nil
				if err != nil || cursor != start || !reflect.DeepEqual(before, want) {
					t.Fatal(before, cursor, err)
				}
				assertNoChanges(t, fixture.ns, start)
				if outcome == "cancel" {
					cancel()
					if err := <-finished; !errors.Is(err, context.Canceled) {
						t.Fatal(err)
					}
					assertNoChanges(t, fixture.ns, start)
					gate.unblock()
				} else {
					gate.unblock()
					if err := <-finished; err != nil {
						t.Fatal(err)
					}
					assertChangeBatch(t, fixture.ns, &start, []uint64{fixture.file.Inode})
				}
				if err := engine.Barrier(context.Background()); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestChangeJournalRejectedAndNoopMutations(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			engine, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
			file := createHardlinkEntry(t, ns, 1, "file", KindFile)
			alias, err := ns.Link(ctx, file.Inode, 1, "alias")
			if err != nil {
				t.Fatal(err)
			}
			start := enableChanges(t, ns, 8)
			// Issuing and merging a foreground stamp is not an accepted
			// Namespace publication. Pending core-visible size/times need their
			// own eventual invalidation source in a future network subscription.
			pending, err := ns.AttrWithWrite(file.Inode, 8192, ns.NewWriteStamp())
			if err != nil || pending.Size != 8192 {
				t.Fatal(pending, err)
			}
			accepted, acceptedCursor, err := ns.GetAttrSnapshot(file.Inode)
			if err != nil || accepted.Size != 0 || acceptedCursor != start {
				t.Fatal("pending write leaked into accepted snapshot", accepted, acceptedCursor, err)
			}
			if _, err := ns.UpdateAttributes(ctx, file.Inode, AttributeUpdate{}); err != nil {
				t.Fatal(err)
			}
			if _, err := ns.ClearChunks(ctx, file.Inode, 0, 1); err != nil {
				t.Fatal(err)
			}
			if ok, err := ns.ReplaceChunk(ctx, file.Inode, 0, chunk.Ref{}, chunk.Ref{}); err != nil || ok {
				t.Fatal(ok, err)
			}
			if _, err := ns.ReapOrphan(ctx, file.Inode); err != nil {
				t.Fatal(err)
			}
			if _, err := ns.RenameEntry(ctx, 1, "file", 1, "file"); err != nil {
				t.Fatal(err)
			}
			if _, err := ns.RenameEntry(ctx, 1, "file", 1, "alias"); err != nil {
				t.Fatal(err)
			}
			if _, err := ns.RenameEntryFlags(ctx, 1, "file", 1, "alias", RenameExchange); err != nil {
				t.Fatal(err)
			}
			if _, err := ns.RenameEntryFlags(ctx, 1, "file", 1, "alias", RenameNoReplace); !errors.Is(err, ErrExists) {
				t.Fatal(err)
			}
			failure := errors.New("callback rejected")
			if _, err := ns.Modify(ctx, file.Inode, func(*Entry) error { return failure }); !errors.Is(err, failure) {
				t.Fatal(err)
			}
			assertNoChanges(t, ns, start)
			before := ns.Snapshot()
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			guard := &hardlinkRollbackEngine{Engine: engine, fail: true, err: failure}
			ns.store.Engine = guard
			for _, mutate := range []func() error{
				func() error { _, err := ns.Create(ctx, 1, "new", KindFile, 0o600, 1, 2); return err },
				func() error {
					_, err := ns.Create(ctx, 1, strings.Repeat("x", MaxChangeNameBytes+1), KindFile, 0o600, 1, 2)
					return err
				},
				func() error { _, err := ns.Link(ctx, file.Inode, 1, "new"); return err },
				func() error { _, err := ns.Unlink(ctx, 1, "alias", UnlinkAny); return err },
				func() error { _, err := ns.RenameEntry(ctx, 1, "file", 1, "new"); return err },
				func() error { _, _, err := ns.RestoreEntry(ctx, alias, 1, "file", true); return err },
			} {
				if err := mutate(); !errors.Is(err, failure) {
					t.Fatal(err)
				}
				assertNoChanges(t, ns, start)
			}
			// Failed Create may consume an allocator reservation, but no live
			// inode/dentry/attribute image or cursor is published.
			after := ns.Snapshot()
			after.NextInode = before.NextInode
			assertHardlinkSnapshot(t, after, before)
			ns.store.Engine = engine
			rejected := &rejectingAttributeAsyncEngine{Engine: engine, failure: failure}
			ns.store.Engine = rejected
			mode := uint32(0o600)
			if _, err := ns.UpdateAttributes(ctx, file.Inode, AttributeUpdate{Mode: &mode}); !errors.Is(err, failure) || !rejected.called {
				t.Fatal(err)
			}
			assertNoChanges(t, ns, start)
			ns.store.Engine = engine
		})
	}
}

type rejectedChangeLoad struct {
	Engine
	err error
}

func (engine rejectedChangeLoad) View(context.Context, func(ReadTx) error) error { return engine.err }

func TestChangeJournalLoadAndReopenReset(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			options := hardlinkMetadataOptions(t, kind)
			engine, ns := openHardlinkMetadata(t, options)
			start := enableChanges(t, ns, 4)
			file := createHardlinkEntry(t, ns, 1, "file", KindFile)
			assertChangeBatch(t, ns, &start, []uint64{1, file.Inode}, DentryChange{1, "file"})
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			failure := errors.New("native load rejected")
			ns.store.Engine = rejectedChangeLoad{Engine: engine, err: failure}
			if err := ns.Load(ctx); !errors.Is(err, failure) {
				t.Fatal(err)
			}
			assertNoChanges(t, ns, start)
			ns.store.Engine = engine
			if err := ns.Load(ctx); err != nil {
				t.Fatal(err)
			}
			page, err := ns.ReadChanges(start, 4)
			if err != nil || !page.Reset || page.Head.Incarnation != start.Incarnation || page.Head.Generation != start.Generation+1 || page.Head.Sequence != 0 {
				t.Fatal(page, err)
			}
			attr, cursor, err := ns.GetAttrSnapshot(file.Inode)
			if err != nil || attr.Inode != file.Inode || attr.Chunks != nil || cursor != page.Head {
				t.Fatal(attr, cursor, err)
			}
			missing, negative, err := ns.LookupAttrSnapshot(1, "missing")
			if !errors.Is(err, ErrNotFound) || missing.Inode != 0 || negative != cursor {
				t.Fatal(missing, negative, err)
			}
			_, negative, err = ns.GetAttrSnapshot(999)
			if !errors.Is(err, ErrNotFound) || negative != cursor {
				t.Fatal(negative, err)
			}
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}
			_, reopened := openHardlinkMetadata(t, options)
			if reopened.changes != nil {
				t.Fatal("ephemeral journal persisted")
			}
			newCursor := enableChanges(t, reopened, 4)
			if newCursor.Incarnation == cursor.Incarnation {
				t.Fatal("reopened namespace reused incarnation")
			}
			if page, err := reopened.ReadChanges(cursor, 4); err != nil || !page.Reset {
				t.Fatal(page, err)
			}
		})
	}
}

func TestChangeJournalSequenceResetAndBoundedAppendAllocation(t *testing.T) {
	ns, err := OpenNamespace(context.Background(), NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	start := enableChanges(t, ns, 8)
	if allocs := testing.AllocsPerRun(100, func() {
		ns.mu.Lock()
		ns.recordChangeLocked(true, Dentry{}, Dentry{}, 1)
		ns.mu.Unlock()
	}); allocs != 0 {
		t.Fatalf("enabled inode publication allocated: %v", allocs)
	}
	ns.mu.Lock()
	ns.changes.sequence = ^uint64(0)
	ns.recordChangeLocked(true, Dentry{}, Dentry{}, 1)
	ns.mu.Unlock()
	_, head, err := ns.GetAttrSnapshot(1)
	if err != nil || head.Incarnation != start.Incarnation || head.Generation != start.Generation+1 || head.Sequence != 1 {
		t.Fatal(head, err)
	}
	if page, err := ns.ReadChanges(start, 8); err != nil || !page.Reset {
		t.Fatal(page, err)
	}
	resetStart := head
	resetStart.Sequence = 0
	page, err := ns.ReadChanges(resetStart, 8)
	if err != nil || page.Reset || len(page.Batches) != 1 || page.Batches[0].Cursor != head {
		t.Fatal(page, err)
	}
}

func TestChangeJournalTopologyAcceptance(t *testing.T) {
	for _, kind := range []string{EngineBolt, EnginePebble} {
		for _, operation := range topologyProgressOperations {
			for _, outcome := range []string{"commit", "rollback", "cancel"} {
				t.Run(kind+"/"+operation+"/"+outcome, func(t *testing.T) {
					engine, _ := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
					fixture := topologyProgressState(t, engine, operation)
					start := enableChanges(t, fixture.ns, 4)
					gate := newMetadataCommitGate(t)
					defer gate.unblock()
					failure := errors.New("journal topology rollback")
					if outcome == "rollback" {
						gate.fail = failure
					}
					fixture.ns.store.Engine = &pausedMetadataEngine{Engine: engine, gate: gate}
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					finished := make(chan error, 1)
					go func() { finished <- fixture.change(ctx) }()
					<-gate.entered
					for inode, old := range fixture.before.Entries {
						entry, cursor, err := fixture.ns.GetAttrSnapshot(inode)
						old.Chunks = nil
						if err != nil || cursor != start || !reflect.DeepEqual(entry, old) {
							t.Fatal("snapshot/cursor published before engine accepted", entry, cursor, err)
						}
					}
					assertNoChanges(t, fixture.ns, start)
					if outcome == "cancel" {
						cancel()
						failure = context.Canceled
					} else {
						gate.unblock()
					}
					err := <-finished
					gate.unblock()
					if outcome != "commit" {
						if !errors.Is(err, failure) {
							t.Fatal(err)
						}
						assertNoChanges(t, fixture.ns, start)
						assertTopologySnapshot(t, fixture.ns.Snapshot(), fixture.before)
						return
					}
					if err != nil {
						t.Fatal(err)
					}
					page, err := fixture.ns.ReadChanges(start, 4)
					if err != nil || page.Reset || len(page.Batches) != 1 || page.Next != page.Head || page.Head.Sequence != start.Sequence+1 {
						t.Fatal(page, err)
					}
					assertPublicationInvalidation(t, fixture.before, fixture.ns.Snapshot(), page.Batches[0])
				})
			}
		}
	}
}

func assertPublicationInvalidation(t *testing.T, before, after Snapshot, batch ChangeBatch) {
	t.Helper()
	if len(batch.Inodes) > maxChangeInodes || len(batch.Dentries) > maxChangeDentries {
		t.Fatal("unbounded publication", batch)
	}
	changed := make(map[uint64]bool)
	for inode, previous := range before.Entries {
		current, exists := after.Entries[inode]
		previous.Chunks, current.Chunks = nil, nil
		if !exists || !reflect.DeepEqual(previous, current) {
			changed[inode] = true
		}
	}
	for inode := range after.Entries {
		if _, exists := before.Entries[inode]; !exists {
			changed[inode] = true
		}
	}
	for _, invalidation := range batch.Inodes {
		_, present := after.Entries[invalidation.Inode]
		if invalidation.Removed == present {
			t.Fatal("incorrect inode retirement state", invalidation)
		}
		delete(changed, invalidation.Inode)
	}
	if len(changed) != 0 {
		t.Fatal("publication omitted changed inode attributes", changed, batch)
	}
	previousNames := make(map[DentryChange]uint64)
	currentNames := make(map[DentryChange]uint64)
	for _, dentry := range before.Dentries {
		previousNames[DentryChange{dentry.Parent, dentry.Name}] = dentry.Inode
	}
	for _, dentry := range after.Dentries {
		currentNames[DentryChange{dentry.Parent, dentry.Name}] = dentry.Inode
	}
	changedNames := make(map[DentryChange]bool)
	for name, inode := range previousNames {
		if currentNames[name] != inode {
			changedNames[name] = true
		}
	}
	for name, inode := range currentNames {
		if previousNames[name] != inode {
			changedNames[name] = true
		}
	}
	for _, name := range batch.Dentries {
		delete(changedNames, name)
	}
	if len(changedNames) != 0 {
		t.Fatal("publication omitted actual changed dentries", changedNames, batch)
	}
}

func TestChangeJournalDirectoryMoveInvalidatesParentMapping(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			_, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
			left := createHardlinkEntry(t, ns, 1, "left", KindDirectory)
			right := createHardlinkEntry(t, ns, 1, "right", KindDirectory)
			directory := createHardlinkEntry(t, ns, left.Inode, "directory", KindDirectory)
			cursor := enableChanges(t, ns, 4)
			if _, err := ns.RenameEntry(ctx, left.Inode, "directory", right.Inode, "moved"); err != nil {
				t.Fatal(err)
			}
			batch := assertChangeBatch(t, ns, &cursor, []uint64{directory.Inode, left.Inode, right.Inode}, DentryChange{left.Inode, "directory"}, DentryChange{right.Inode, "moved"})
			for _, inode := range batch.Inodes {
				if !inode.Content {
					t.Fatal("directory publication must invalidate derived names/pages/parent mapping", batch)
				}
			}
			parent, parentCursor, err := ns.LookupAttrSnapshot(directory.Inode, "..")
			if err != nil || parent.Inode != right.Inode || parentCursor != cursor {
				t.Fatal(parent, parentCursor, err)
			}
			_, negativeCursor, err := ns.LookupAttrSnapshot(left.Inode, "directory")
			if !errors.Is(err, ErrNotFound) || negativeCursor != cursor {
				t.Fatal(negativeCursor, err)
			}
		})
	}
}
