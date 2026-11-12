package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

type metadataGateAction struct {
	entered, resume   chan struct{}
	once              sync.Once
	observe, accepted func()
	failure           error
}

func newMetadataGateAction(t *testing.T, hold bool) *metadataGateAction {
	t.Helper()
	a := &metadataGateAction{entered: make(chan struct{}), resume: make(chan struct{})}
	if !hold {
		a.release()
	}
	t.Cleanup(a.release)
	return a
}
func (a *metadataGateAction) release() { a.once.Do(func() { close(a.resume) }) }
func (a *metadataGateAction) wait(t *testing.T) {
	t.Helper()
	select {
	case <-a.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("metadata admission gate not reached")
	}
}

type metadataGateEngine struct {
	meta.Engine
	mu   sync.Mutex
	next *metadataGateAction
}

func (e *metadataGateEngine) arm(a *metadataGateAction) { e.mu.Lock(); e.next = a; e.mu.Unlock() }
func (e *metadataGateEngine) apply(ctx context.Context, fn func(meta.Tx) error, async bool) error {
	e.mu.Lock()
	a := e.next
	e.next = nil
	e.mu.Unlock()
	if a != nil {
		if a.observe != nil {
			a.observe()
		}
		close(a.entered)
		select {
		case <-a.resume:
		case <-ctx.Done():
			return ctx.Err()
		}
		if a.failure != nil {
			return a.failure
		}
	}
	var err error
	if updater, ok := e.Engine.(meta.AsyncUpdater); async && ok {
		err = updater.UpdateAsync(ctx, fn)
	} else {
		err = e.Engine.Update(ctx, fn)
	}
	if err == nil && a != nil && a.accepted != nil {
		a.accepted()
	}
	return err
}
func (e *metadataGateEngine) Update(ctx context.Context, fn func(meta.Tx) error) error {
	return e.apply(ctx, fn, false)
}
func (e *metadataGateEngine) UpdateAsync(ctx context.Context, fn func(meta.Tx) error) error {
	return e.apply(ctx, fn, true)
}
func (e *metadataGateEngine) Sync(ctx context.Context) error { return e.Engine.(meta.Syncer).Sync(ctx) }
func (e *metadataGateEngine) Barrier(ctx context.Context) error {
	return e.Engine.(meta.Barrier).Barrier(ctx)
}

type metadataGateFixture struct {
	storage      *FileSystem
	engine       *metadataGateEngine
	objects      *metadataPublicationBackend
	options      meta.Options
	allowIOError bool
	cleanupSafe  bool
	close        func() error
}

func openMetadataGateFixture(t *testing.T, options meta.Options, objects *metadataPublicationBackend, fresh bool) *metadataGateFixture {
	t.Helper()
	base, err := meta.Open(options)
	if err != nil {
		t.Fatal(err)
	}
	if fresh {
		snapshot := meta.NewSnapshot()
		root := snapshot.Entries[1]
		// Only three empty inodes: file and collision share one fixed gate; other
		// uses the next gate. No4096-file setup or synthetic data workload is needed.
		for inode, name := range map[uint64]string{2: "file", 3: "other", 4098: "collision"} {
			entry := root
			entry.Inode = inode
			entry.Parent = 1
			entry.Name = name
			entry.Kind = meta.KindFile
			entry.Mode = 0600
			snapshot.Entries[inode] = entry
		}
		snapshot.NextInode = 4099
		if err := (&meta.EngineStore{Engine: base}).Save(t.Context(), snapshot); err != nil {
			_ = base.Close()
			t.Fatal(err)
		}
	}
	engine := &metadataGateEngine{Engine: base}
	ns, err := meta.OpenNamespace(t.Context(), engine)
	if err != nil {
		_ = base.Close()
		t.Fatal(err)
	}
	storage, err := New(Config{Namespace: ns, Chunks: &chunk.Store{Backend: objects, Codec: codec.Raw{}, MaxAttempts: 1}, ChunkSize: 4096, Workers: 1, WriteQueue: 4, Read: &ReadConfig{}})
	if err != nil {
		_ = base.Close()
		t.Fatal(err)
	}
	f := &metadataGateFixture{storage: storage, engine: engine, objects: objects, options: options, cleanupSafe: true}
	var once sync.Once
	var closeErr error
	f.close = func() error {
		if !f.cleanupSafe {
			return errors.New("core/engine retained because an owned goroutine did not join")
		}
		once.Do(func() { closeErr = errors.Join(storage.Close(), base.Close()) })
		return closeErr
	}
	t.Cleanup(func() {
		if err := f.close(); err != nil && !(f.allowIOError && errors.Is(err, syscall.EIO)) {
			t.Error(err)
		}
	})
	return f
}
func newMetadataGateFixture(t *testing.T, kind string) *metadataGateFixture {
	t.Helper()
	root, err := os.MkdirTemp("", "cpfs-metadata-gate-")
	if err != nil {
		t.Fatal(err)
	}
	var f *metadataGateFixture
	t.Cleanup(func() {
		if f != nil && !f.cleanupSafe {
			t.Logf("retaining borrowed test resources at %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Error(err)
		}
	})
	f = openMetadataGateFixture(t, meta.Options{Engine: kind, Path: filepath.Join(root, "metadata"), CacheBytes: 8 << 20}, &metadataPublicationBackend{Backend: backend.NewMemory()}, true)
	return f
}

// Cleanup runs serially in the test goroutine. After any join timeout no
// borrower, core, engine or backing directory is closed by later cleanups.
func (f *metadataGateFixture) unjoined(t *testing.T, borrower string) {
	t.Helper()
	f.cleanupSafe = false
	t.Errorf("%s did not join; retaining borrowed owners/core/engine", borrower)
}
func (f *metadataGateFixture) cleanupFile(t *testing.T, file *File) {
	t.Helper()
	t.Cleanup(func() {
		if f.cleanupSafe {
			if err := file.Close(context.Background()); err != nil {
				t.Error(err)
			}
		}
	})
}
func metadataGateHandle(f *FileSystem, inode uint64) (*Handle, int) {
	f.openMu.Lock()
	defer f.openMu.Unlock()
	h := f.openHandles[inode]
	if h == nil {
		return nil, 0
	}
	return h, h.refs
}
func assertMetadataGateNoOwners(t *testing.T, f *FileSystem) {
	t.Helper()
	f.openMu.Lock()
	defer f.openMu.Unlock()
	if len(f.openHandles) != 0 {
		t.Fatalf("shared Handle owners leaked: %d", len(f.openHandles))
	}
}

type metadataGateResult struct {
	entry meta.Entry
	err   error
}

func startMetadataGateSetAttr(t *testing.T, f *metadataGateFixture, a *metadataGateAction, ctx context.Context, inode uint64, update AttrUpdate) <-chan metadataGateResult {
	t.Helper()
	done := make(chan metadataGateResult, 1)
	joined := make(chan struct{})
	go func() {
		entry, err := f.storage.SetAttr(ctx, inode, update)
		done <- metadataGateResult{entry, err}
		close(joined)
	}()
	t.Cleanup(func() {
		a.release()
		select {
		case <-joined:
		case <-time.After(3 * time.Second):
			f.unjoined(t, "SetAttr goroutine")
		}
	})
	return done
}
func awaitMetadataGateSetAttr(t *testing.T, done <-chan metadataGateResult) metadataGateResult {
	t.Helper()
	select {
	case result := <-done:
		return result
	case <-time.After(3 * time.Second):
		t.Fatal("SetAttr did not finish")
		return metadataGateResult{}
	}
}
func waitMetadataGateCondition(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("metadata owner transition not observed")
		}
		runtime.Gosched()
	}
}

// This is a route assertion, not evidence of an old semantic failure: an
// engine observer sees the old temporary Handle and the new closed fast route.
func TestClosedMetadataGateAvoidsTemporaryHandle(t *testing.T) {
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		t.Run(kind, func(t *testing.T) {
			f := newMetadataGateFixture(t, kind)
			a := newMetadataGateAction(t, false)
			seen := false
			a.observe = func() { h, _ := metadataGateHandle(f.storage, 2); seen = h != nil }
			f.engine.arm(a)
			mode := uint32(0640)
			entry, err := f.storage.SetAttr(t.Context(), 2, AttrUpdate{Mode: &mode})
			if err != nil || entry.Mode != mode {
				t.Fatalf("SetAttr: %+v %v", entry, err)
			}
			if seen {
				t.Fatal("closed metadata setter registered a temporary Handle before engine acceptance")
			}
			assertMetadataGateNoOwners(t, f.storage)
		})
	}
}

func TestClosedMetadataGateFailureAndCancellation(t *testing.T) {
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		for _, variant := range []string{"reject", "cancel-before", "cancel-admission", "cancel-after-accept"} {
			t.Run(kind+"/"+variant, func(t *testing.T) {
				f := newMetadataGateFixture(t, kind)
				before, err := f.storage.GetAttr(t.Context(), 2)
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				a := newMetadataGateAction(t, false)
				observed := false
				a.observe = func() { observed = true }
				switch variant {
				case "reject":
					a.failure = syscall.EIO
				case "cancel-before":
					cancel()
				case "cancel-admission":
					a.observe = func() { observed = true; cancel() }
				case "cancel-after-accept":
					a.accepted = cancel
				}
				f.engine.arm(a)
				mode := uint32(0640)
				entry, err := f.storage.SetAttr(ctx, 2, AttrUpdate{Mode: &mode})
				if variant == "cancel-after-accept" {
					if err != nil || ctx.Err() == nil || entry.Mode != mode {
						t.Fatalf("accepted mutation became cancellation failure: entry=%+v err=%v ctx=%v", entry, err, ctx.Err())
					}
				} else {
					want := error(context.Canceled)
					if variant == "reject" {
						want = syscall.EIO
					}
					if !errors.Is(err, want) {
						t.Fatalf("error=%v want=%v", err, want)
					}
					after, getErr := f.storage.GetAttr(t.Context(), 2)
					if getErr != nil || !reflect.DeepEqual(after, before) {
						t.Fatalf("rejected setter published: before=%+v after=%+v err=%v", before, after, getErr)
					}
					if variant == "cancel-before" && observed {
						t.Fatal("pre-canceled request reached engine")
					}
				}
				assertMetadataGateNoOwners(t, f.storage)
				// Every exit must release its fixed gate, including rejected/pre-canceled.
				gate := &f.storage.openGates[2%uint64(len(f.storage.openGates))]
				if !gate.TryLock() {
					t.Fatal("completed setter retained its inode gate")
				}
				gate.Unlock()
				h, err := f.storage.Open(2)
				if err != nil {
					t.Fatal(err)
				}
				h.releaseReference()
				assertMetadataGateNoOwners(t, f.storage)
			})
		}
	}
}

func TestClosedMetadataGateOrdersOpenAndAllowsUnrelatedReaders(t *testing.T) {
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		t.Run(kind, func(t *testing.T) {
			f := newMetadataGateFixture(t, kind)
			a := newMetadataGateAction(t, true)
			f.engine.arm(a)
			mode := uint32(0640)
			changed := startMetadataGateSetAttr(t, f, a, t.Context(), 2, AttrUpdate{Mode: &mode})
			a.wait(t)
			gate := &f.storage.openGates[2%uint64(len(f.storage.openGates))]
			if gate.TryLock() {
				gate.Unlock()
				t.Fatal("setter did not hold its inode gate across admission")
			}
			if !f.storage.openMu.TryLock() {
				t.Fatal("setter retained global openMu across admission")
			}
			f.storage.openMu.Unlock()
			if !f.storage.topologyMu.TryLock() {
				t.Fatal("setter retained topology lock across admission")
			}
			f.storage.topologyMu.Unlock()
			type openResult struct {
				h   *Handle
				err error
			}
			opens := make(map[uint64]chan openResult)
			for _, inode := range []uint64{2, 4098, 3} {
				inode := inode
				done := make(chan openResult, 1)
				joined := make(chan struct{})
				started := make(chan struct{})
				var result openResult
				opens[inode] = done
				go func() { close(started); result.h, result.err = f.storage.Open(inode); done <- result; close(joined) }()
				<-started
				t.Cleanup(func() {
					a.release()
					select {
					case <-joined:
						if f.cleanupSafe && result.h != nil {
							result.h.releaseReference()
						}
					case <-time.After(3 * time.Second):
						f.unjoined(t, "Open goroutine")
					}
				})
			}
			var unrelated openResult
			select {
			case unrelated = <-opens[3]:
				if unrelated.err != nil {
					t.Fatal(unrelated.err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("unrelated Open blocked behind a different gate")
			}
			readers := make(chan error, 1)
			readersJoined := make(chan struct{})
			go func() {
				defer close(readersJoined)
				_, attrErr := f.storage.GetAttr(t.Context(), 2)
				_, lookupErr := f.storage.Lookup(t.Context(), 1, "file")
				_, dirErr := f.storage.ReadDirectory(t.Context(), 1, "", 4)
				readers <- errors.Join(attrErr, lookupErr, dirErr)
			}()
			t.Cleanup(func() {
				a.release()
				select {
				case <-readersJoined:
				case <-time.After(3 * time.Second):
					f.unjoined(t, "RAM readers")
				}
			})
			select {
			case err := <-readers:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("RAM readers blocked behind metadata admission")
			}
			for _, inode := range []uint64{2, 4098} {
				if h, _ := metadataGateHandle(f.storage, inode); h != nil {
					t.Fatalf("Open %d registered before closed setter acceptance", inode)
				}
				select {
				case <-opens[inode]:
					t.Fatalf("Open %d bypassed held gate", inode)
				default:
				}
			}
			a.release()
			result := awaitMetadataGateSetAttr(t, changed)
			if result.err != nil || result.entry.Mode != mode {
				t.Fatalf("setter: %+v %v", result.entry, result.err)
			}
			for _, inode := range []uint64{2, 4098} {
				select {
				case result := <-opens[inode]:
					if result.err != nil {
						t.Fatal(result.err)
					}
					result.h.releaseReference()
				case <-time.After(3 * time.Second):
					t.Fatalf("Open %d remained blocked after acceptance", inode)
				}
			}
			unrelated.h.releaseReference()
			assertMetadataGateNoOwners(t, f.storage)
		})
	}
}

func TestClosedMetadataGateAliasesEmptyTimesAndReopen(t *testing.T) {
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		t.Run(kind, func(t *testing.T) {
			f := newMetadataGateFixture(t, kind)
			if _, err := f.storage.Link(t.Context(), 2, 1, "alias"); err != nil {
				t.Fatal(err)
			}
			before, err := f.storage.GetAttr(t.Context(), 2)
			if err != nil {
				t.Fatal(err)
			}
			empty, err := f.storage.SetAttr(t.Context(), 2, AttrUpdate{})
			if err != nil || !reflect.DeepEqual(empty, before) {
				t.Fatalf("empty update changed times/fields: before=%+v after=%+v err=%v", before, empty, err)
			}
			mode, uid, gid := uint32(syscall.S_IFREG|0640), uint32(201), uint32(202)
			atime, mtime := time.Unix(0, 0).UTC(), time.Unix(-123, 987654321).UTC()
			entry, err := f.storage.SetAttr(t.Context(), 2, AttrUpdate{Mode: &mode, UID: &uid, GID: &gid, AccessTime: &atime, ModTime: &mtime})
			if err != nil || entry.Mode != 0640 || entry.UID != uid || entry.GID != gid || entry.Nlink != 2 || !entry.AccessTime.Equal(atime) || !entry.ModTime.Equal(mtime) {
				t.Fatalf("explicit fields: %+v %v", entry, err)
			}
			alias, err := f.storage.Lookup(t.Context(), 1, "alias")
			if err != nil || alias.Inode != 2 || alias.Mode != entry.Mode || alias.UID != uid || !alias.ModTime.Equal(mtime) {
				t.Fatalf("alias: %+v %v", alias, err)
			}
			assertMetadataGateNoOwners(t, f.storage)
			if err := f.storage.SyncMetadata(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := f.close(); err != nil {
				t.Fatal(err)
			}
			reopened := openMetadataGateFixture(t, f.options, f.objects, false)
			persisted, err := reopened.storage.GetAttr(t.Context(), 2)
			if err != nil || !reflect.DeepEqual(persisted, entry) {
				t.Fatalf("reopened: before=%+v after=%+v err=%v", entry, persisted, err)
			}
			assertMetadataGateNoOwners(t, reopened.storage)
		})
	}
}

func TestMetadataGateExistingHandleFallback(t *testing.T) {
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		for _, released := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/released=%t", kind, released), func(t *testing.T) {
				f := newMetadataGateFixture(t, kind)
				file, err := f.storage.OpenFile(t.Context(), 1, "file")
				if err != nil {
					t.Fatal(err)
				}
				f.cleanupFile(t, file)
				want := []byte("dirty raw must flush before changing attributes")
				if _, err := file.WriteAt(t.Context(), want, 0); err != nil {
					t.Fatal(err)
				}
				h := file.h
				upload := f.objects.arm(nil)
				t.Cleanup(upload.unblock)
				if released {
					if status := file.Release(t.Context()); status != 0 {
						t.Fatal(status)
					}
					select {
					case <-upload.entered:
					case <-time.After(3 * time.Second):
						t.Fatal("released upload did not start")
					}
					owner, refs := metadataGateHandle(f.storage, 2)
					if owner != h || refs != 0 {
						t.Fatalf("expected retained refs0 job: %p refs=%d", owner, refs)
					}
				}
				mode := uint32(0640)
				a := newMetadataGateAction(t, false)
				changed := startMetadataGateSetAttr(t, f, a, t.Context(), 2, AttrUpdate{Mode: &mode})
				// Release the actual backend gate before the setter's join cleanup,
				// even when an assertion below fails before normal completion.
				t.Cleanup(upload.unblock)
				if !released {
					select {
					case <-upload.entered:
					case <-time.After(3 * time.Second):
						t.Fatal("SetAttr bypassed dirty flush")
					}
				}
				expectedRefs := 2
				if released {
					expectedRefs = 1
				}
				waitMetadataGateCondition(t, func() bool {
					owner, refs := metadataGateHandle(f.storage, 2)
					return owner == h && refs == expectedRefs
				})
				select {
				case <-changed:
					t.Fatal("SetAttr returned before required upload")
				default:
				}
				upload.unblock()
				result := awaitMetadataGateSetAttr(t, changed)
				if result.err != nil || result.entry.Mode != mode || result.entry.Size != int64(len(want)) {
					t.Fatalf("fallback: %+v %v", result.entry, result.err)
				}
				if !released {
					if err := file.Close(t.Context()); err != nil {
						t.Fatal(err)
					}
				}
				waitMetadataGateCondition(t, func() bool { owner, _ := metadataGateHandle(f.storage, 2); return owner == nil })
				assertMetadataGateNoOwners(t, f.storage)
				read, err := f.storage.OpenFile(t.Context(), 1, "file")
				if err != nil {
					t.Fatal(err)
				}
				f.cleanupFile(t, read)
				got := make([]byte, len(want))
				if n, err := read.ReadAt(t.Context(), got, 0); n != len(got) || err != nil || !bytes.Equal(got, want) {
					t.Fatalf("fallback lost data n=%d err=%v", n, err)
				}
				if err := read.Close(t.Context()); err != nil {
					t.Fatal(err)
				}
				assertMetadataGateNoOwners(t, f.storage)
			})
		}
	}
}

func TestMetadataGateStickyErrorRemainsFailure(t *testing.T) {
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		t.Run(kind, func(t *testing.T) {
			f := newMetadataGateFixture(t, kind)
			file, err := f.storage.OpenFile(t.Context(), 1, "file")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := file.WriteAt(t.Context(), []byte("pending"), 0); err != nil {
				t.Fatal(err)
			}
			upload := f.objects.arm(syscall.EIO)
			upload.unblock()
			f.allowIOError = true
			if err := file.Sync(t.Context(), true); !errors.Is(err, syscall.EIO) {
				t.Fatalf("expected sticky encode failure: %v", err)
			}
			owner, refs := metadataGateHandle(f.storage, 2)
			if owner != file.h || refs != 1 {
				t.Fatalf("initial owner refs=%d", refs)
			}
			before, err := f.storage.GetAttr(t.Context(), 2)
			if err != nil {
				t.Fatal(err)
			}
			mode := uint32(0640)
			if _, err := f.storage.SetAttr(t.Context(), 2, AttrUpdate{Mode: &mode}); !errors.Is(err, syscall.EIO) {
				t.Fatalf("fast route bypassed sticky failure: %v", err)
			}
			after, err := f.storage.GetAttr(t.Context(), 2)
			if err != nil || !reflect.DeepEqual(after, before) {
				t.Fatalf("failed fallback published attributes: before=%+v after=%+v err=%v", before, after, err)
			}
			owner, refs = metadataGateHandle(f.storage, 2)
			if owner != file.h || refs != 1 {
				t.Fatalf("failed setter leaked temporary owner refs=%d", refs)
			}
			// Failed close retains the original owner/raw for recovery, rather than
			// treating that required retention as a temporary SetAttr reference leak.
			if err := file.Close(t.Context()); !errors.Is(err, syscall.EIO) {
				t.Fatalf("sticky Close: %v", err)
			}
		})
	}
}

func TestClosedMetadataGateFinalUnlinkDoesNotReviveInode(t *testing.T) {
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		for _, setterFirst := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/setter-first=%t", kind, setterFirst), func(t *testing.T) {
				f := newMetadataGateFixture(t, kind)
				const size = int64(4096)
				requested := size
				if _, err := f.storage.SetAttr(t.Context(), 2, AttrUpdate{Size: &requested}); err != nil {
					t.Fatal(err)
				}
				assertMetadataGateNoOwners(t, f.storage)
				if used := f.storage.quota.UsageBytes(); used != size {
					t.Fatalf("initial quota=%d want=%d", used, size)
				}
				mode := uint32(0640)
				if setterFirst {
					a := newMetadataGateAction(t, true)
					f.engine.arm(a)
					changed := startMetadataGateSetAttr(t, f, a, t.Context(), 2, AttrUpdate{Mode: &mode})
					a.wait(t) // Namespace already owns its mutation admission boundary.
					removed := make(chan error, 1)
					joined, started := make(chan struct{}), make(chan struct{})
					go func() {
						defer close(joined)
						close(started)
						removed <- f.storage.Unlink(t.Context(), 1, "file", meta.UnlinkAny)
					}()
					<-started
					t.Cleanup(func() {
						a.release()
						select {
						case <-joined:
						case <-time.After(3 * time.Second):
							f.unjoined(t, "Unlink goroutine")
						}
					})
					select {
					case err := <-removed:
						t.Fatalf("Unlink completed before held metadata admission: %v", err)
					default:
					}
					a.release()
					result := awaitMetadataGateSetAttr(t, changed)
					if result.err != nil || result.entry.Mode != mode {
						t.Fatalf("accepted setter: %+v %v", result.entry, result.err)
					}
					select {
					case err := <-removed:
						if err != nil {
							t.Fatal(err)
						}
					case <-time.After(3 * time.Second):
						t.Fatal("Unlink did not finish after metadata admission")
					}
				} else {
					if err := f.storage.Unlink(t.Context(), 1, "file", meta.UnlinkAny); err != nil {
						t.Fatal(err)
					}
					if _, err := f.storage.SetAttr(t.Context(), 2, AttrUpdate{Mode: &mode}); !errors.Is(err, meta.ErrNotFound) {
						t.Fatalf("setter revived deleted inode: %v", err)
					}
				}
				if _, err := f.storage.GetAttr(t.Context(), 2); !errors.Is(err, meta.ErrNotFound) {
					t.Fatalf("final inode survived: %v", err)
				}
				if _, err := f.storage.Lookup(t.Context(), 1, "file"); !errors.Is(err, meta.ErrNotFound) {
					t.Fatalf("final dentry survived: %v", err)
				}
				assertMetadataGateNoOwners(t, f.storage)
				if used := f.storage.quota.UsageBytes(); used != 0 {
					t.Fatalf("final deletion retained quota: %d", used)
				}
			})
		}
	}
}
