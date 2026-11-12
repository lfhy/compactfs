package meta

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

// Hide AsyncUpdater to observe or reject real transactions before publication.
type createObservedEngine struct {
	Engine
	gets, puts map[string]int
	putCount   int
	failAt     int
	failure    error
	getFailure error
	cancel     context.CancelFunc
}

type createObservedTx struct {
	Tx
	owner *createObservedEngine
}

func (tx createObservedTx) Get(bucket, key []byte) ([]byte, error) {
	tx.owner.gets[string(bucket)]++
	if string(bucket) == stateBucket && tx.owner.getFailure != nil {
		if tx.owner.cancel != nil {
			tx.owner.cancel()
			return nil, context.Canceled
		}
		return nil, tx.owner.getFailure
	}
	return tx.Tx.Get(bucket, key)
}

func (tx createObservedTx) Put(bucket, key, value []byte) error {
	tx.owner.puts[string(bucket)]++
	tx.owner.putCount++
	if err := tx.Tx.Put(bucket, key, value); err != nil {
		return err
	}
	if tx.owner.putCount == tx.owner.failAt {
		if tx.owner.cancel != nil {
			tx.owner.cancel()
			return context.Canceled
		}
		return tx.owner.failure
	}
	return nil
}

func (e *createObservedEngine) Update(ctx context.Context, mutate func(Tx) error) error {
	e.gets, e.puts, e.putCount = make(map[string]int), make(map[string]int), 0
	return e.Engine.Update(ctx, func(tx Tx) error { return mutate(createObservedTx{tx, e}) })
}

func openCreateTestNamespace(t *testing.T, kind string) (*Namespace, Engine) {
	t.Helper()
	engine, err := Open(Options{Engine: kind, Path: filepath.Join(t.TempDir(), "metadata"), SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := engine.Close(); err != nil {
			t.Error(err)
		}
	})
	ns, err := OpenNamespace(context.Background(), engine)
	if err != nil {
		t.Fatal(err)
	}
	return ns, engine
}

func TestNamespaceCreatePreparedTransaction(t *testing.T) {
	ctx := context.Background()
	for _, engineKind := range []string{EngineBolt, EnginePebble, EngineNative} {
		t.Run(engineKind, func(t *testing.T) {
			ns, engine := openCreateTestNamespace(t, engineKind)
			dir := createHardlinkEntry(t, ns, 1, "parent", KindDirectory)
			if err := ns.SetXattr(ctx, dir.Inode, "user.parent", []byte{0xff, 0, 1}, 0); err != nil {
				t.Fatal(err)
			}
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			guard := &createObservedEngine{Engine: engine}
			ns.store.Engine = guard
			for _, parent := range []uint64{1, dir.Inode} {
				for _, kind := range []Kind{KindFile, KindDirectory, KindSocket, KindFIFO, KindSymlink, KindCharDevice, KindBlockDevice} {
					name := fmt.Sprintf("kind-%d-", kind) + "\xff"
					before, err := ns.Get(parent)
					if err != nil {
						t.Fatal(err)
					}
					var entry Entry
					switch kind {
					case KindSymlink:
						entry, err = ns.Symlink(ctx, parent, name, "../raw-\xff", 12, 34)
					case KindCharDevice, KindBlockDevice:
						entry, err = ns.CreateDevice(ctx, parent, name, kind, 0640, 12, 34, 259)
					default:
						entry, err = ns.Create(ctx, parent, name, kind, 0640, 12, 34)
					}
					if err != nil {
						t.Fatal(err)
					}
					if !reflect.DeepEqual(guard.gets, map[string]int{stateBucket: 1}) || !reflect.DeepEqual(guard.puts, map[string]int{dentriesBucket: 1, entriesBucket: 2, stateBucket: 1}) {
						t.Fatalf("parent=%d kind=%d: gets=%v puts=%v", parent, kind, guard.gets, guard.puts)
					}
					after, err := ns.Get(parent)
					if err != nil || !after.ModTime.Equal(entry.ModTime) || !after.ChangeTime.Equal(entry.ChangeTime) || !after.AccessTime.Equal(before.AccessTime) || after.Mode != before.Mode || after.UID != before.UID || after.GID != before.GID || !reflect.DeepEqual(after.Xattrs, before.Xattrs) {
						t.Fatalf("parent attributes changed incorrectly: before=%+v after=%+v child=%+v err=%v", before, after, entry, err)
					}
					if entry.Kind != kind || entry.UID != 12 || entry.GID != 34 || !entry.AccessTime.Equal(entry.ModTime) || !entry.ChangeTime.Equal(entry.ModTime) {
						t.Fatalf("created attributes: %+v", entry)
					}
				}
			}
			persisted, err := (&EngineStore{Engine: engine}).Load(ctx)
			if err != nil {
				t.Fatal(err)
			}
			assertHardlinkSnapshot(t, persisted, ns.Snapshot())
		})
	}
}

func TestNamespaceCreatePreparedRollback(t *testing.T) {
	ctx := context.Background()
	for _, engineKind := range []string{EngineBolt, EnginePebble, EngineNative} {
		t.Run(engineKind, func(t *testing.T) {
			ns, engine := openCreateTestNamespace(t, engineKind)
			dir := createHardlinkEntry(t, ns, 1, "parent", KindDirectory)
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			cursor, err := ns.EnableChangeJournal(16)
			if err != nil {
				t.Fatal(err)
			}
			persistedBefore := ns.Snapshot()
			for _, failAt := range []int{1, 2, 3, 4, 0} {
				for _, canceled := range []bool{false, true} {
					before := ns.Snapshot()
					failure := errors.New("injected create write rollback")
					callCtx, cancel := context.WithCancel(ctx)
					guard := &createObservedEngine{Engine: engine, failAt: failAt, failure: failure}
					wantPuts := failAt
					if failAt == 0 {
						guard.getFailure, wantPuts = failure, 3
					}
					if canceled {
						guard.cancel, failure = cancel, context.Canceled
					}
					ns.store.Engine = guard
					entry, err := ns.Create(callCtx, dir.Inode, "rejected", KindDirectory, 0750, 12, 34)
					cancel()
					if !errors.Is(err, failure) || entry.Inode != 0 || guard.putCount != wantPuts {
						t.Fatalf("write=%d canceled=%t: entry=%+v count=%d err=%v", failAt, canceled, entry, guard.putCount, err)
					}
					after := ns.Snapshot()
					if after.NextInode != before.NextInode+1 {
						t.Fatal("failed create changed allocator reservation semantics")
					}
					after.NextInode = before.NextInode
					assertHardlinkSnapshot(t, after, before)
					assertNoChanges(t, ns, cursor)
					persisted, err := (&EngineStore{Engine: engine}).Load(ctx)
					if err != nil {
						t.Fatal(err)
					}
					assertHardlinkSnapshot(t, persisted, persistedBefore)
				}
			}
			before := ns.Snapshot()
			failure := errors.New("create queue admission rejected")
			rejected := &rejectingAttributeAsyncEngine{Engine: engine, failure: failure}
			ns.store.Engine = rejected
			if entry, err := ns.Create(ctx, dir.Inode, "not-accepted", KindFile, 0640, 12, 34); !errors.Is(err, failure) || entry.Inode != 0 || !rejected.called {
				t.Fatal("async admission failure was not preserved", entry, err, rejected.called)
			}
			after := ns.Snapshot()
			after.NextInode = before.NextInode
			assertHardlinkSnapshot(t, after, before)
			assertNoChanges(t, ns, cursor)
			ns.store.Engine = engine
		})
	}
}

func TestNamespaceCreatePreparedWaitKeepsOldRAMVisible(t *testing.T) {
	ctx := context.Background()
	for _, engineKind := range []string{EngineBolt, EnginePebble, EngineNative} {
		t.Run(engineKind, func(t *testing.T) {
			ns, engine := openCreateTestNamespace(t, engineKind)
			dir := createHardlinkEntry(t, ns, 1, "parent", KindDirectory)
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			before := ns.Snapshot()
			gate := newMetadataCommitGate(t)
			ns.store.Engine = &pausedMetadataEngine{Engine: engine, gate: gate}
			done := make(chan error, 1)
			go func() {
				_, err := ns.Create(ctx, dir.Inode, "not-published", KindDirectory, 0750, 12, 34)
				done <- err
			}()
			<-gate.entered
			if !ns.mu.TryRLock() {
				gate.unblock()
				<-done
				t.Fatal("create held RAM lock during engine acceptance")
			}
			ns.mu.RUnlock()
			during := ns.Snapshot()
			during.NextInode = before.NextInode // The allocator is reserved early.
			assertHardlinkSnapshot(t, during, before)
			if ns.dirLocks[dir.Inode&255].TryLock() {
				ns.dirLocks[dir.Inode&255].Unlock()
				t.Error("create released the parent serialization lock early")
			}
			if ns.mutationMu.TryLock() {
				ns.mutationMu.Unlock()
				t.Error("create stopped excluding structural mutations")
			}
			gate.unblock()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			entry, err := ns.LookupAttr(dir.Inode, "not-published")
			parent, parentErr := ns.Get(dir.Inode)
			if err != nil || parentErr != nil || parent.Nlink != dir.Nlink+1 || !parent.ChangeTime.Equal(entry.ChangeTime) {
				t.Fatal("create did not publish the complete new state", entry, parent, err, parentErr)
			}
		})
	}
}

// Delay accepted callbacks without copying them, like a busy asynchronous queue.
type createDelayedEngine struct {
	Engine
	accepted []func(Tx) error
}

func (e *createDelayedEngine) UpdateAsync(ctx context.Context, mutate func(Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.accepted = append(e.accepted, mutate)
	return nil
}

func TestNamespaceCreatePreparedAsyncOwnershipAndAllocator(t *testing.T) {
	ctx := context.Background()
	for _, engineKind := range []string{EngineBolt, EnginePebble, EngineNative} {
		t.Run(engineKind, func(t *testing.T) {
			ns, engine := openCreateTestNamespace(t, engineKind)
			left := createHardlinkEntry(t, ns, 1, "left", KindDirectory)
			right := createHardlinkEntry(t, ns, 1, "right", KindDirectory)
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			queue := &createDelayedEngine{Engine: engine}
			ns.store.Engine = queue
			callCtx, cancel := context.WithCancel(ctx)
			first := createHardlinkEntry(t, ns, left.Inode, "first", KindFile)
			second, err := ns.Create(callCtx, right.Inode, "second", KindFile, 0640, 12, 34)
			cancel() // Acceptance owns completion even after the caller is canceled.
			if err != nil || len(queue.accepted) != 2 {
				t.Fatal(err, len(queue.accepted))
			}
			want := ns.Snapshot()
			first.Mode, first.Name, first.ChangeTime = 0, "caller-mutated", time.Time{}
			second.Mode, second.Name, second.ChangeTime = 0, "caller-mutated", time.Time{}
			// Different directories can enqueue in reverse reservation order. The
			// callbacks must also remain idempotent when an engine retries them.
			if err := engine.Update(ctx, func(tx Tx) error {
				for _, index := range []int{1, 0, 1, 0} {
					if err := queue.accepted[index](tx); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			persisted, err := (&EngineStore{Engine: engine}).Load(ctx)
			if err != nil {
				t.Fatal(err)
			}
			assertHardlinkSnapshot(t, persisted, want)
		})
	}
}
