package replica

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/meta"
)

func homeEngineConfig() meta.HomeConfig {
	return meta.HomeConfig{Domain: "namespace", HomeIncarnation: "home-1", HomeEpoch: "epoch-1"}
}

func TestHomeEngineNamespaceReopenAndReplay(t *testing.T) {
	for _, kind := range []string{meta.EngineNative, meta.EngineBolt} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			options := meta.Options{Path: filepath.Join(t.TempDir(), "home"), Engine: kind, SyncPolicy: meta.SyncNever}
			open := func() *HomeEngine {
				base, err := meta.Open(options)
				if err != nil {
					t.Fatal(err)
				}
				e, err := NewHomeEngine(ctx, base, homeEngineConfig())
				if err != nil {
					_ = base.Close()
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = e.Close() })
				return e
			}
			e := open()
			if _, ok := any(e).(meta.AsyncUpdater); ok {
				t.Fatal("HomeEngine exposes asynchronous namespace publication")
			}
			ns, err := meta.OpenNamespace(ctx, e)
			if err != nil {
				t.Fatal(err)
			}
			directory, err := ns.Create(ctx, 1, "directory", meta.KindDirectory, 0o750, 17, 23)
			if err != nil {
				t.Fatal(err)
			}
			file, err := ns.Create(ctx, 1, "before", meta.KindFile, 0o640, 31, 37)
			if err != nil {
				t.Fatal(err)
			}
			removed, err := ns.Create(ctx, directory.Inode, "removed", meta.KindFile, 0o600, 41, 43)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ns.RenameEntry(ctx, 1, "before", directory.Inode, "after"); err != nil {
				t.Fatal(err)
			}
			if got, err := ns.Unlink(ctx, directory.Inode, "removed", meta.UnlinkNonDirectory); err != nil || got.Inode != removed.Inode {
				t.Fatalf("unlink inode=%d, err=%v", got.Inode, err)
			}
			want, volumeID := ns.Snapshot(), ns.VolumeID()
			if err := e.Close(); err != nil {
				t.Fatal(err)
			}
			e = open()
			ns, err = meta.OpenNamespace(ctx, e)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(ns.Snapshot(), want) || ns.VolumeID() != volumeID {
				t.Fatal("namespace changed after durable Home reopen")
			}
			if got, err := ns.Lookup(directory.Inode, "after"); err != nil || got.Inode != file.Inode {
				t.Fatalf("renamed inode=%d, err=%v", got.Inode, err)
			}
			outbox, err := meta.NewOutbox(e.Base(), homeEngineConfig().Domain)
			if err != nil {
				t.Fatal(err)
			}
			events, err := outbox.Read(ctx, 0, 100)
			if err != nil || len(events) != 7 {
				t.Fatalf("outbox contains %d events, want 7: %v", len(events), err)
			}
			follower, err := meta.Open(meta.Options{Path: filepath.Join(t.TempDir(), "follower"), Engine: kind, SyncPolicy: meta.SyncNever})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = follower.Close() })
			for i, event := range events {
				if event.Sequence != uint64(i+1) || event.HomeEpoch != homeEngineConfig().HomeEpoch {
					t.Fatalf("event %d has wrong Home position: %+v", i, event)
				}
				if err := meta.ApplyMutationEvent(ctx, follower, event); err != nil {
					t.Fatalf("apply event %d: %v", event.Sequence, err)
				}
				if err := meta.ApplyMutationEvent(ctx, follower, event); err != nil {
					t.Fatalf("retry event %d: %v", event.Sequence, err)
				}
				if err := outbox.Ack(ctx, "follower", event.Sequence, event.Hash); err != nil {
					t.Fatal(err)
				}
			}
			copyNS, err := meta.OpenNamespace(ctx, follower)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(copyNS.Snapshot(), want) || copyNS.VolumeID() != volumeID {
				t.Fatal("outbox replay did not reproduce the complete namespace")
			}
			if got, err := copyNS.Lookup(directory.Inode, "after"); err != nil || got.Inode != file.Inode {
				t.Fatalf("follower rename inode=%d, err=%v", got.Inode, err)
			}
			if _, err := copyNS.Lookup(directory.Inode, "removed"); !errors.Is(err, meta.ErrNotFound) {
				t.Fatalf("follower retained unlinked entry: %v", err)
			}
			if cursor, err := outbox.AckCursor(ctx, "follower"); err != nil || cursor != uint64(len(events)) {
				t.Fatalf("follower ack=%d err=%v", cursor, err)
			}
		})
	}
}

func TestHomeEngineSnapshotAndPosition(t *testing.T) {
	for _, kind := range []string{meta.EngineNative, meta.EngineBolt} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			base, err := meta.Open(meta.Options{Path: filepath.Join(t.TempDir(), "home"), Engine: kind, SyncPolicy: meta.SyncNever})
			if err != nil {
				t.Fatal(err)
			}
			e, err := NewHomeEngine(ctx, base, homeEngineConfig())
			if err != nil {
				_ = base.Close()
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = e.Close() })
			wantPosition := meta.MutationPosition{HomeIncarnation: homeEngineConfig().HomeIncarnation, HomeEpoch: homeEngineConfig().HomeEpoch}
			if got, err := e.Position(ctx); err != nil || got != wantPosition {
				t.Fatalf("initial position=%+v err=%v", got, err)
			}
			ns, err := meta.OpenNamespace(ctx, e)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ns.Create(ctx, 1, "snapshotted", meta.KindFile, 0o640, 17, 23); err != nil {
				t.Fatal(err)
			}
			wantPosition.Sequence = 3
			if got, err := e.Position(ctx); err != nil || got != wantPosition {
				t.Fatalf("post-mutation position=%+v err=%v", got, err)
			}
			sinkFailure := errors.New("snapshot destination failed")
			sink := &homeAdapterErrorWriter{err: sinkFailure}
			if err := e.Snapshot(ctx, sink); err == nil || sink.writes == 0 {
				t.Fatalf("snapshot destination failure: %v", err)
			}
			if got, err := e.Position(ctx); err != nil || got != wantPosition {
				t.Fatalf("destination failure poisoned Home: position=%+v err=%v", got, err)
			}
			var image bytes.Buffer
			if err := e.Snapshot(ctx, &image); err != nil {
				t.Fatal(err)
			}
			imagePath := filepath.Join(t.TempDir(), "snapshot.db")
			if err := os.WriteFile(imagePath, image.Bytes(), 0o600); err != nil {
				t.Fatal(err)
			}
			copyBase, err := meta.Open(meta.Options{Path: imagePath, Engine: meta.EngineBolt, SyncPolicy: meta.SyncNever})
			if err != nil {
				t.Fatal(err)
			}
			copyEngine, err := NewHomeEngine(ctx, copyBase, homeEngineConfig())
			if err != nil {
				_ = copyBase.Close()
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = copyEngine.Close() })
			copyNS, err := meta.OpenNamespace(ctx, copyEngine)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(copyNS.Snapshot(), ns.Snapshot()) || copyNS.VolumeID() != ns.VolumeID() {
				t.Fatal("snapshot lost namespace mutations")
			}
			if got, err := copyEngine.Position(ctx); err != nil || got != wantPosition {
				t.Fatalf("snapshot position=%+v err=%v", got, err)
			}
			outbox, err := meta.NewOutbox(copyEngine.Base(), homeEngineConfig().Domain)
			if err != nil {
				t.Fatal(err)
			}
			if events, err := outbox.Read(ctx, 0, 100); err != nil || len(events) != 3 {
				t.Fatalf("snapshot outbox contains %d events: %v", len(events), err)
			}
			if err := e.Close(); err != nil {
				t.Fatal(err)
			}
			if err := e.Snapshot(ctx, io.Discard); !errors.Is(err, meta.ErrHomeUnavailable) {
				t.Fatalf("snapshot after close: %v", err)
			}
			if _, err := e.Position(ctx); !errors.Is(err, meta.ErrHomeUnavailable) {
				t.Fatalf("position after close: %v", err)
			}
		})
	}
}

func TestHomeEngineSnapshotErrorDoesNotSyncOrPoison(t *testing.T) {
	ctx := context.Background()
	base := &homeAdapterTestEngine{MemoryEngine: meta.NewMemoryEngine()}
	failure := errors.New("snapshot unavailable")
	source := &homeAdapterSnapshotEngine{homeAdapterTestEngine: base, snapshot: func(context.Context, io.Writer) error { return failure }}
	e, err := NewHomeEngine(ctx, source, homeEngineConfig())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Close() })
	base.setSync(func(context.Context) error {
		t.Error("Snapshot added a source Sync")
		return errors.New("unexpected Sync")
	})
	if err := e.Snapshot(ctx, io.Discard); !errors.Is(err, failure) {
		t.Fatalf("snapshot failure: %v", err)
	}
	if err := e.View(ctx, func(meta.ReadTx) error { return nil }); err != nil {
		t.Fatalf("snapshot failure poisoned Home: %v", err)
	}
	if _, err := e.Position(ctx); err != nil {
		t.Fatalf("snapshot failure poisoned Home position: %v", err)
	}
}

func TestHomeEnginePublishesOnlyAfterDurability(t *testing.T) {
	for _, syncFails := range []bool{false, true} {
		t.Run(map[bool]string{false: "success", true: "failure"}[syncFails], func(t *testing.T) {
			ctx := context.Background()
			base := &homeAdapterTestEngine{MemoryEngine: meta.NewMemoryEngine()}
			e, err := NewHomeEngine(ctx, base, homeEngineConfig())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = e.Close() })
			ns, err := meta.OpenNamespace(ctx, e)
			if err != nil {
				t.Fatal(err)
			}
			entered, release := make(chan struct{}), make(chan struct{})
			releaseSync := sync.OnceFunc(func() { close(release) })
			defer releaseSync()
			var once sync.Once
			failure := errors.New("local durability failed")
			base.setSync(func(context.Context) error {
				once.Do(func() { close(entered) })
				<-release
				if syncFails {
					return failure
				}
				return nil
			})
			created := make(chan error, 1)
			go func() {
				_, err := ns.Create(ctx, 1, "pending", meta.KindFile, 0o600, 0, 0)
				created <- err
			}()
			awaitHomeSignal(t, entered)
			if _, err := ns.Lookup(1, "pending"); !errors.Is(err, meta.ErrNotFound) {
				t.Fatalf("namespace published before local Sync: %v", err)
			}
			barrier := make(chan error, 1)
			go func() { barrier <- e.Barrier(ctx) }()
			view := make(chan error, 1)
			go func() { view <- e.View(ctx, func(meta.ReadTx) error { return nil }) }()
			synced := make(chan error, 1)
			go func() { synced <- e.Sync(ctx) }()
			position := make(chan error, 1)
			go func() {
				_, err := e.Position(ctx)
				position <- err
			}()
			select {
			case err := <-barrier:
				t.Fatalf("barrier passed an incomplete durability check: %v", err)
			case err := <-view:
				t.Fatalf("view passed an incomplete durability check: %v", err)
			case err := <-synced:
				t.Fatalf("Sync passed an incomplete durability check: %v", err)
			case err := <-position:
				t.Fatalf("Position passed an incomplete durability check: %v", err)
			case <-time.After(20 * time.Millisecond):
			}
			base.setSync(nil)
			releaseSync()
			if err := <-created; syncFails && !errors.Is(err, failure) || !syncFails && err != nil {
				t.Fatalf("create err=%v, syncFails=%v", err, syncFails)
			}
			if err := <-barrier; syncFails && !errors.Is(err, failure) || !syncFails && err != nil {
				t.Fatalf("barrier err=%v, syncFails=%v", err, syncFails)
			}
			if err := <-view; syncFails && !errors.Is(err, failure) || !syncFails && err != nil {
				t.Fatalf("view err=%v, syncFails=%v", err, syncFails)
			}
			if err := <-synced; syncFails && !errors.Is(err, failure) || !syncFails && err != nil {
				t.Fatalf("Sync err=%v, syncFails=%v", err, syncFails)
			}
			if err := <-position; syncFails && !errors.Is(err, failure) || !syncFails && err != nil {
				t.Fatalf("Position err=%v, syncFails=%v", err, syncFails)
			}
			_, err = ns.Lookup(1, "pending")
			if syncFails {
				if !errors.Is(err, meta.ErrNotFound) {
					t.Fatalf("failed durability published namespace: %v", err)
				}
				assertHomePoison(t, e, failure)
			} else if err != nil {
				t.Fatalf("durable namespace was not published: %v", err)
			}
		})
	}
}

func TestHomeEngineRollbackSyncPoisonAndOwnership(t *testing.T) {
	ctx := context.Background()
	base := &homeAdapterTestEngine{MemoryEngine: meta.NewMemoryEngine()}
	if _, err := NewHomeEngine(ctx, base, meta.HomeConfig{}); !errors.Is(err, meta.ErrHomeWriter) {
		t.Fatalf("invalid config: %v", err)
	}
	if base.closeCount.Load() != 0 {
		t.Fatal("failed construction closed caller's engine")
	}
	initializeFailure := errors.New("initial Sync failed")
	base.setSync(func(context.Context) error { return initializeFailure })
	if _, err := NewHomeEngine(ctx, base, homeEngineConfig()); !errors.Is(err, initializeFailure) {
		t.Fatalf("initial Sync failure: %v", err)
	}
	if base.closeCount.Load() != 0 {
		t.Fatal("initial Sync failure transferred base ownership")
	}
	base.setSync(nil)
	e, err := NewHomeEngine(ctx, base, homeEngineConfig())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Close() })
	rollback := errors.New("rollback")
	if err := e.Update(ctx, func(tx meta.Tx) error {
		if err := tx.Put([]byte("extension"), []byte("key"), []byte("value")); err != nil {
			return err
		}
		return rollback
	}); !errors.Is(err, rollback) {
		t.Fatalf("rollback: %v", err)
	}
	if err := e.View(ctx, func(tx meta.ReadTx) error {
		_, err := tx.Get([]byte("extension"), []byte("key"))
		if !errors.Is(err, meta.ErrNotFound) {
			t.Fatalf("rolled back key remains: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatalf("rollback poisoned engine: %v", err)
	}
	if err := e.Update(ctx, func(tx meta.Tx) error {
		return tx.Put([]byte("extension"), []byte("key"), []byte("value"))
	}); err != nil {
		t.Fatalf("update after rollback: %v", err)
	}
	failure := errors.New("explicit Sync failed")
	base.setSync(func(context.Context) error { return failure })
	if err := e.Sync(ctx); !errors.Is(err, failure) {
		t.Fatalf("sync failure: %v", err)
	}
	assertHomePoison(t, e, failure)
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil || base.closeCount.Load() != 1 {
		t.Fatalf("Close err=%v calls=%d", err, base.closeCount.Load())
	}
	if err := e.View(ctx, func(meta.ReadTx) error { t.Fatal("view after close"); return nil }); !errors.Is(err, meta.ErrHomeUnavailable) {
		t.Fatalf("closed view: %v", err)
	}
}

func TestHomeEngineCloseWaitsForOperations(t *testing.T) {
	for _, operation := range []string{"view", "sync", "update", "snapshot"} {
		t.Run(operation, func(t *testing.T) {
			ctx := context.Background()
			base := &homeAdapterTestEngine{MemoryEngine: meta.NewMemoryEngine()}
			entered, release := make(chan struct{}), make(chan struct{})
			releaseOperation := sync.OnceFunc(func() { close(release) })
			defer releaseOperation()
			block := func(context.Context) error {
				close(entered)
				<-release
				if base.closeCount.Load() != 0 {
					return errors.New("base closed during admitted operation")
				}
				return nil
			}
			var engineBase meta.Engine = base
			if operation == "snapshot" {
				engineBase = &homeAdapterSnapshotEngine{homeAdapterTestEngine: base, snapshot: func(ctx context.Context, _ io.Writer) error { return block(ctx) }}
			}
			e, err := NewHomeEngine(ctx, engineBase, homeEngineConfig())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = e.Close() })
			if operation == "sync" || operation == "update" {
				base.setSync(block)
			}
			done := make(chan error, 1)
			go func() {
				switch operation {
				case "view":
					done <- e.View(ctx, func(meta.ReadTx) error { return block(ctx) })
				case "sync":
					done <- e.Sync(ctx)
				case "update":
					done <- e.Update(ctx, func(tx meta.Tx) error {
						return tx.Put([]byte("extension"), []byte("key"), []byte("value"))
					})
				case "snapshot":
					done <- e.Snapshot(ctx, io.Discard)
				}
			}()
			awaitHomeSignal(t, entered)
			closed := make(chan error, 1)
			go func() { closed <- e.Close() }()
			select {
			case err := <-closed:
				t.Fatalf("Close passed active operation: %v", err)
			case <-time.After(20 * time.Millisecond):
			}
			releaseOperation()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if err := <-closed; err != nil || base.closeCount.Load() != 1 {
				t.Fatalf("Close err=%v calls=%d", err, base.closeCount.Load())
			}
		})
	}
}

func assertHomePoison(t *testing.T, e *HomeEngine, cause error) {
	t.Helper()
	ctx := context.Background()
	for name, call := range map[string]func() error{
		"view": func() error { return e.View(ctx, func(meta.ReadTx) error { t.Error("poisoned view ran"); return nil }) },
		"update": func() error {
			return e.Update(ctx, func(meta.Tx) error { t.Error("poisoned mutation ran"); return nil })
		},
		"barrier":  func() error { return e.Barrier(ctx) },
		"sync":     func() error { return e.Sync(ctx) },
		"snapshot": func() error { return e.Snapshot(ctx, io.Discard) },
		"mutation snapshot": func() error {
			_, err := e.CaptureMutationSnapshot(ctx, io.Discard, meta.MutationSnapshotLimits{})
			return err
		},
		"position": func() error { _, err := e.Position(ctx); return err },
	} {
		if err := call(); !errors.Is(err, cause) || !errors.Is(err, meta.ErrHomeUnavailable) {
			t.Errorf("%s lost sticky failure: %v", name, err)
		}
	}
}

func awaitHomeSignal(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Home operation")
	}
}

type homeAdapterTestEngine struct {
	*meta.MemoryEngine
	mu         sync.Mutex
	syncFn     func(context.Context) error
	closeCount atomic.Int32
}

func (e *homeAdapterTestEngine) setSync(fn func(context.Context) error) {
	e.mu.Lock()
	e.syncFn = fn
	e.mu.Unlock()
}

func (e *homeAdapterTestEngine) Sync(ctx context.Context) error {
	e.mu.Lock()
	fn := e.syncFn
	e.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return ctx.Err()
}

func (e *homeAdapterTestEngine) Close() error {
	e.closeCount.Add(1)
	return e.MemoryEngine.Close()
}

type homeAdapterSnapshotEngine struct {
	*homeAdapterTestEngine
	snapshot func(context.Context, io.Writer) error
}

func (e *homeAdapterSnapshotEngine) Snapshot(ctx context.Context, w io.Writer) error {
	return e.snapshot(ctx, w)
}

type homeAdapterErrorWriter struct {
	err    error
	writes int
}

func (w *homeAdapterErrorWriter) Write([]byte) (int, error) {
	w.writes++
	return 0, w.err
}
