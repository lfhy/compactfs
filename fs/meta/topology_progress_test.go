package meta

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
)

var topologyProgressOperations = []string{"link", "unlink", "unlink-alias", "unlink-retained", "rename", "rename-retained", "exchange", "reap", "restore", "update", "clear-chunks"}

type topologyProgressFixture struct {
	ns     *Namespace
	before Snapshot
	orders map[uint64]inodeTimeOrder
	change func(context.Context) error
}

func assertTopologySnapshot(t *testing.T, got, want Snapshot) {
	t.Helper()
	// An emptied in-memory orphan map and a reopened absent bucket are the
	// same topology, just as empty/nil chunk slices are the same manifest.
	if len(got.Orphans) == 0 {
		got.Orphans = nil
	}
	if len(want.Orphans) == 0 {
		want.Orphans = nil
	}
	assertHardlinkSnapshot(t, got, want)
}

func topologyProgressState(t *testing.T, engine Engine, operation string) topologyProgressFixture {
	t.Helper()
	ctx := context.Background()
	ns, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	left := createHardlinkEntry(t, ns, 1, "left", KindDirectory)
	right := createHardlinkEntry(t, ns, 1, "right", KindDirectory)
	source := createHardlinkEntry(t, ns, left.Inode, "source", KindFile)
	createHardlinkEntry(t, ns, right.Inode, "target", KindFile)
	createHardlinkEntry(t, ns, 1, "unrelated", KindFile)
	ref := chunk.Ref{Hash: chunk.Hash([]byte("virtual-reference")), RawSize: 4096, StoredSize: 4096, Codec: "raw"}
	source.Size, source.Chunks = 8192, []chunk.Ref{ref, ref}
	if err := ns.Update(ctx, source); err != nil {
		t.Fatal(err)
	}
	var change func(context.Context) error
	switch operation {
	case "clear-chunks":
		change = func(ctx context.Context) error { _, err := ns.ClearChunks(ctx, source.Inode, 0, 1); return err }
	case "update":
		updated := cloneEntry(source)
		updated.Mode, updated.Size, updated.Chunks = 0o640, 4096, updated.Chunks[:1]
		updated.Parent, updated.Name, updated.Nlink = right.Inode, "stale-name", 99
		change = func(ctx context.Context) error { return ns.Update(ctx, updated) }
	case "link":
		change = func(ctx context.Context) error {
			_, err := ns.Link(ctx, source.Inode, right.Inode, "alias")
			return err
		}
	case "unlink":
		change = func(ctx context.Context) error { _, err := ns.Unlink(ctx, left.Inode, "source", UnlinkAny); return err }
	case "unlink-alias":
		if _, err := ns.Link(ctx, source.Inode, right.Inode, "alias"); err != nil {
			t.Fatal(err)
		}
		change = func(ctx context.Context) error { _, err := ns.UnlinkInode(ctx, source.Inode); return err }
	case "unlink-retained":
		change = func(ctx context.Context) error { _, err := ns.UnlinkInodeRetained(ctx, source.Inode); return err }
	case "rename":
		change = func(ctx context.Context) error {
			_, err := ns.RenameEntry(ctx, left.Inode, "source", right.Inode, "target")
			return err
		}
	case "rename-retained":
		change = func(ctx context.Context) error {
			_, err := ns.RenameReplaceRetained(ctx, source.Inode, right.Inode, "target")
			return err
		}
	case "exchange":
		change = func(ctx context.Context) error {
			_, err := ns.RenameEntryFlags(ctx, left.Inode, "source", right.Inode, "target", RenameExchange)
			return err
		}
	case "reap":
		if _, err := ns.UnlinkRetained(ctx, left.Inode, "source", UnlinkAny); err != nil {
			t.Fatal(err)
		}
		change = func(ctx context.Context) error { _, err := ns.ReapOrphan(ctx, source.Inode); return err }
	case "restore":
		change = func(ctx context.Context) error {
			_, _, err := ns.RestoreEntry(ctx, source, right.Inode, "target", true)
			return err
		}
	default:
		t.Fatal(operation)
	}
	if syncer, ok := engine.(Syncer); ok {
		if err := syncer.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	orders := make(map[uint64]inodeTimeOrder, len(ns.timeOrders))
	for inode, order := range ns.timeOrders {
		orders[inode] = order
	}
	return topologyProgressFixture{ns: ns, before: ns.Snapshot(), orders: orders, change: change}
}

// All RAM reads must finish while storage is paused. Snapshot checks names,
// orphans, parent links, timestamps, manifest references and allocator together.
func assertTopologyReadersProgress(t *testing.T, f topologyProgressFixture) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		if err := directoryPagesMatchSnapshot(f.ns, f.before); err != nil {
			done <- err
			return
		}
		if got := f.ns.Snapshot(); !reflect.DeepEqual(got, f.before) {
			done <- errors.New("partial topology visible before acceptance")
			return
		}
		f.ns.mu.RLock()
		sameOrders := reflect.DeepEqual(f.ns.timeOrders, f.orders)
		f.ns.mu.RUnlock()
		if !sameOrders {
			done <- errors.New("timestamp order published before acceptance")
			return
		}
		for inode, want := range f.before.Entries {
			want.Chunks = nil
			got, _, err := f.ns.GetChunk(inode, -1)
			if err != nil || !reflect.DeepEqual(got, want) {
				done <- fmt.Errorf("old inode attributes: inode=%d got=%+v want=%+v err=%v", inode, got, want, err)
				return
			}
		}
		for _, d := range f.before.Dentries {
			want := f.before.Entries[d.Inode]
			want.Parent, want.Name, want.Chunks = d.Parent, d.Name, nil
			got, err := f.ns.LookupAttr(d.Parent, d.Name)
			if err != nil || !reflect.DeepEqual(got, want) {
				done <- fmt.Errorf("old dentry %d/%s changed: %v", d.Parent, d.Name, err)
				return
			}
			if want.Kind == KindDirectory {
				parent, err := f.ns.LookupAttr(want.Inode, "..")
				if err != nil || parent.Inode != want.Parent {
					done <- fmt.Errorf("old directory parent changed: %v", err)
					return
				}
			}
			if _, err := f.ns.LookupAttr(d.Parent, "not-yet-created"); !errors.Is(err, ErrNotFound) {
				done <- fmt.Errorf("negative lookup: %v", err)
				return
			}
		}
		if _, err := f.ns.Get(f.before.NextInode); !errors.Is(err, ErrNotFound) {
			done <- fmt.Errorf("new inode published early: %v", err)
			return
		}
		done <- nil
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("RAM topology readers blocked behind engine acceptance")
	}
}

// Observe both async admission and the restore provenance barrier. RestoreEntry
// reaches Barrier before UpdateAsync when the real Bolt queue is already full.
type observedTopologyQueue struct {
	*BoltEngine
	gate *metadataCommitGate
}

func (e *observedTopologyQueue) entered() {
	select {
	case <-e.gate.entered:
	default:
		close(e.gate.entered)
	}
}
func (e *observedTopologyQueue) UpdateAsync(ctx context.Context, fn func(Tx) error) error {
	e.entered()
	return e.BoltEngine.UpdateAsync(ctx, fn)
}
func (e *observedTopologyQueue) Update(ctx context.Context, fn func(Tx) error) error {
	e.entered()
	return e.BoltEngine.Update(ctx, fn)
}
func (e *observedTopologyQueue) Barrier(ctx context.Context) error {
	e.entered()
	return e.BoltEngine.Barrier(ctx)
}

func TestTopologyReadersProgressDuringNativeCommit(t *testing.T) {
	for _, kind := range []string{EngineBolt, EnginePebble} {
		for _, operation := range topologyProgressOperations {
			for _, outcome := range []string{"commit", "rollback", "cancel"} {
				t.Run(kind+"/"+operation+"/"+outcome, func(t *testing.T) {
					options := hardlinkMetadataOptions(t, kind)
					options.SyncPolicy = SyncNever
					engine, err := Open(options)
					if err != nil {
						t.Fatal(err)
					}
					defer func() { _ = engine.Close() }()
					f := topologyProgressState(t, engine, operation)
					gate := newMetadataCommitGate(t)
					defer gate.unblock()
					injected := errors.New("reject prepared topology")
					if outcome == "rollback" {
						gate.fail = injected
					}
					f.ns.store.Engine = &pausedMetadataEngine{Engine: engine, gate: gate}
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					finished := make(chan error, 1)
					go func() { finished <- f.change(ctx) }()
					<-gate.entered
					assertTopologyReadersProgress(t, f)
					if outcome == "cancel" {
						cancel()
						injected = context.Canceled
					} else {
						gate.unblock()
					}
					err = <-finished
					gate.unblock()
					if outcome == "commit" {
						if err != nil {
							t.Fatal(err)
						}
						if reflect.DeepEqual(f.ns.Snapshot(), f.before) {
							t.Fatal("accepted topology did not publish")
						}
					} else {
						if !errors.Is(err, injected) {
							t.Fatalf("rejected topology: %v", err)
						}
						assertHardlinkSnapshot(t, f.ns.Snapshot(), f.before)
					}
					if err := f.ns.Snapshot().Validate(); err != nil {
						t.Fatal(err)
					}
					want := f.ns.Snapshot()
					assertDirectoryIndex(t, f.ns)
					if err := engine.(Syncer).Sync(context.Background()); err != nil {
						t.Fatal(err)
					}
					if err := engine.Close(); err != nil {
						t.Fatal(err)
					}
					engine, err = Open(options)
					if err != nil {
						t.Fatal(err)
					}
					reopened, err := OpenNamespace(context.Background(), engine)
					if err != nil {
						t.Fatal(err)
					}
					assertTopologySnapshot(t, reopened.Snapshot(), want)
					assertDirectoryIndex(t, reopened)
				})
			}
		}
	}
}

func TestTopologyReadersProgressWithFullBoltQueue(t *testing.T) {
	for _, operation := range topologyProgressOperations {
		for _, outcome := range []string{"commit", "cancel"} {
			t.Run(operation+"/"+outcome, func(t *testing.T) {
				engine := directoryEngine(t, "bolt").(*BoltEngine)
				f := topologyProgressState(t, engine, operation)
				gate := newMetadataCommitGate(t)
				defer gate.unblock()
				if err := engine.UpdateAsync(context.Background(), func(Tx) error { close(gate.entered); <-gate.release; return nil }); err != nil {
					t.Fatal(err)
				}
				<-gate.entered
				if cap(engine.updates) != 512 {
					t.Fatalf("unexpected queue capacity %d", cap(engine.updates))
				}
				for range cap(engine.updates) {
					if err := engine.UpdateAsync(context.Background(), func(Tx) error { return nil }); err != nil {
						t.Fatal(err)
					}
				}
				admission := newMetadataCommitGate(t)
				f.ns.store.Engine = &observedTopologyQueue{BoltEngine: engine, gate: admission}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				finished := make(chan error, 1)
				go func() { finished <- f.change(ctx) }()
				<-admission.entered
				assertTopologyReadersProgress(t, f)
				if outcome == "cancel" {
					cancel()
					if err := <-finished; !errors.Is(err, context.Canceled) {
						t.Fatalf("admission cancellation: %v", err)
					}
					assertHardlinkSnapshot(t, f.ns.Snapshot(), f.before)
					gate.unblock()
				} else {
					gate.unblock()
					if err := <-finished; err != nil {
						t.Fatal(err)
					}
				}
				want := f.ns.Snapshot()
				assertDirectoryIndex(t, f.ns)
				if err := want.Validate(); err != nil {
					t.Fatal(err)
				}
				if err := engine.Barrier(context.Background()); err != nil {
					t.Fatal(err)
				}
				reopened, err := OpenNamespace(context.Background(), engine)
				if err != nil {
					t.Fatal(err)
				}
				assertTopologySnapshot(t, reopened.Snapshot(), want)
				assertDirectoryIndex(t, reopened)
			})
		}
	}
}

func TestTopologyWaitKeepsMutationGate(t *testing.T) {
	for _, operation := range topologyProgressOperations {
		t.Run(operation, func(t *testing.T) {
			engine := NewMemoryEngine()
			defer engine.Close()
			f := topologyProgressState(t, engine, operation)
			gate := newMetadataCommitGate(t)
			defer gate.unblock()
			guard := &pausedMetadataEngine{Engine: engine, gate: gate, otherUpdate: make(chan struct{}, 1)}
			f.ns.store.Engine = guard
			finished := make(chan error, 1)
			go func() { finished <- f.change(context.Background()) }()
			<-gate.entered
			if f.ns.mutationMu.TryRLock() {
				f.ns.mutationMu.RUnlock()
				t.Fatal("prepared topology released the exclusive mutation gate")
			}
			second := make(chan error, 1)
			go func() { _, err := f.ns.Create(context.Background(), 1, "after", KindFile, 0600, 0, 0); second <- err }()
			select {
			case <-guard.otherUpdate:
				t.Fatal("concurrent create bypassed prepared topology")
			default:
			}
			assertTopologyReadersProgress(t, f)
			gate.unblock()
			if err := <-finished; err != nil {
				t.Fatal(err)
			}
			if err := <-second; err != nil {
				t.Fatal(err)
			}
			if err := f.ns.Snapshot().Validate(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
