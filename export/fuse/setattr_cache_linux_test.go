//go:build linux

package fuse

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"golang.org/x/sys/unix"
)

type setAttrTestGate struct {
	entered, resume chan struct{}
	failure         error
	once            sync.Once
}

func newSetAttrTestGate(t *testing.T, failure error) *setAttrTestGate {
	t.Helper()
	g := &setAttrTestGate{entered: make(chan struct{}), resume: make(chan struct{}), failure: failure}
	t.Cleanup(g.release)
	return g
}
func (g *setAttrTestGate) release() { g.once.Do(func() { close(g.resume) }) }
func (g *setAttrTestGate) wait(t *testing.T) {
	t.Helper()
	select {
	case <-g.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("SetAttr test gate not entered")
	}
}
func (g *setAttrTestGate) enter(ctx context.Context) error {
	close(g.entered)
	select {
	case <-g.resume:
		return g.failure
	case <-ctx.Done():
		return ctx.Err()
	}
}

// The gate is below Namespace and core, so Access remains an actual
// *core.FileSystem. Wrapping Access would test the conservative fallback.
type setAttrTestEngine struct {
	meta.Engine
	mu   sync.Mutex
	next *setAttrTestGate
}

func (e *setAttrTestEngine) arm(g *setAttrTestGate) { e.mu.Lock(); e.next = g; e.mu.Unlock() }
func (e *setAttrTestEngine) admission(ctx context.Context) error {
	e.mu.Lock()
	g := e.next
	e.next = nil
	e.mu.Unlock()
	if g != nil {
		return g.enter(ctx)
	}
	return nil
}
func (e *setAttrTestEngine) Update(ctx context.Context, fn func(meta.Tx) error) error {
	if err := e.admission(ctx); err != nil {
		return err
	}
	return e.Engine.Update(ctx, fn)
}
func (e *setAttrTestEngine) UpdateAsync(ctx context.Context, fn func(meta.Tx) error) error {
	if err := e.admission(ctx); err != nil {
		return err
	}
	if async, ok := e.Engine.(meta.AsyncUpdater); ok {
		return async.UpdateAsync(ctx, fn)
	}
	return e.Engine.Update(ctx, fn)
}
func (e *setAttrTestEngine) Sync(ctx context.Context) error { return e.Engine.(meta.Syncer).Sync(ctx) }
func (e *setAttrTestEngine) Barrier(ctx context.Context) error {
	return e.Engine.(meta.Barrier).Barrier(ctx)
}

type setAttrTestReply struct {
	gofuse.RawFileSystem
	mu    sync.Mutex
	next  *setAttrTestGate
	inode uint64
}

func (r *setAttrTestReply) arm(inode uint64, g *setAttrTestGate) {
	r.mu.Lock()
	r.inode = inode
	r.next = g
	r.mu.Unlock()
}
func (r *setAttrTestReply) GetAttr(cancel <-chan struct{}, in *gofuse.GetAttrIn, out *gofuse.AttrOut) gofuse.Status {
	status := r.RawFileSystem.GetAttr(cancel, in, out)
	r.mu.Lock()
	g := r.next
	if status != gofuse.OK || out.Ino != r.inode {
		g = nil
	} else {
		r.next = nil
	}
	r.mu.Unlock()
	if g != nil {
		_ = g.enter(context.Background())
	}
	return status
}

type setAttrTestBackend struct {
	backend.Backend
	mu   sync.Mutex
	next *setAttrTestGate
}

func (b *setAttrTestBackend) arm(g *setAttrTestGate) { b.mu.Lock(); b.next = g; b.mu.Unlock() }
func (b *setAttrTestBackend) Put(ctx context.Context, key string, reader io.Reader, size int64) error {
	b.mu.Lock()
	g := b.next
	b.next = nil
	b.mu.Unlock()
	if g != nil {
		if err := g.enter(ctx); err != nil {
			return err
		}
	}
	return b.Backend.Put(ctx, key, reader, size)
}

type setAttrKernelFixture struct {
	storage           *core.FileSystem
	engine            *setAttrTestEngine
	replies           *setAttrTestReply
	objects           *setAttrTestBackend
	mount             string
	allowCloseIOError bool
}

func mountSetAttrKernelFixture(t *testing.T, kind string) *setAttrKernelFixture {
	t.Helper()
	// Before Serve there is no borrower; after Serve only a joined server
	// permits the later LIFO cleanups to release its core and engine.
	joined := true
	engine, err := meta.Open(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: kind, CacheBytes: 8 << 20})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !joined {
			t.Log("skipping engine.Close: FUSE server has not joined")
			return
		}
		if err := engine.Close(); err != nil {
			t.Error(err)
		}
	})
	gate := &setAttrTestEngine{Engine: engine}
	ns, err := meta.OpenNamespace(t.Context(), gate)
	if err != nil {
		t.Fatal(err)
	}
	objects := &setAttrTestBackend{Backend: backend.NewMemory()}
	storage, err := core.New(core.Config{Namespace: ns, Chunks: &chunk.Store{Backend: objects, Codec: codec.Raw{}, MaxAttempts: 1}, ChunkSize: 4096, Workers: 1, WriteQueue: 4, Read: &core.ReadConfig{}})
	if err != nil {
		t.Fatal(err)
	}
	fixture := &setAttrKernelFixture{storage: storage, engine: gate, objects: objects, mount: filepath.Join(t.TempDir(), "mnt")}
	t.Cleanup(func() {
		if !joined {
			t.Log("skipping core.Close: FUSE server has not joined")
			return
		}
		if err := storage.Close(); err != nil && !(fixture.allowCloseIOError && errors.Is(err, syscall.EIO)) {
			t.Error(err)
		}
	})
	if err := os.Mkdir(fixture.mount, 0700); err != nil {
		t.Fatal(err)
	}
	entry, err := storage.GetAttr(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	cache := newExclusiveMetadataCache(storage)
	if !cache.setAttrFailureAtomic {
		t.Fatal("test did not select concrete core SetAttr optimization")
	}
	root := &Node{FS: storage, Entry: entry, attrTTL: time.Hour, metadataCache: cache}
	options := gofuse.MountOptions{Options: []string{"noatime", "default_permissions"}, MaxWrite: 1 << 20}
	applyDataCachePolicy(&options, false)
	bridge := fusefs.NewNodeFS(root, &fusefs.Options{MountOptions: options, RootStableAttr: &fusefs.StableAttr{Ino: 1, Mode: syscall.S_IFDIR}, NullPermissions: true})
	replies := &setAttrTestReply{RawFileSystem: bridge}
	raw := newRawFileSystem(replies, storage)
	raw.metadataCache = cache
	fixture.replies = replies
	server, err := gofuse.NewServer(raw, fixture.mount, &options)
	if err != nil {
		t.Fatal(err)
	}
	joined = false
	go server.Serve()
	t.Cleanup(func() {
		err := stopMmapServer(server, fixture.mount)
		joined = !errors.Is(err, errMmapServerNotJoined)
		if err != nil {
			t.Error(err)
		}
	})
	if err := server.WaitMount(); err != nil {
		t.Fatal(err)
	}
	return fixture
}

func checkSetAttrKernelStat(t *testing.T, f *setAttrKernelFixture, path string) meta.Entry {
	t.Helper()
	var stat unix.Stat_t
	if err := unix.Stat(path, &stat); err != nil {
		t.Fatal(err)
	}
	entry, err := f.storage.GetAttr(t.Context(), stat.Ino)
	if err != nil {
		t.Fatal(err)
	}
	var want gofuse.Attr
	fillAttr(&want, entry)
	if stat.Size != int64(want.Size) || stat.Mode != want.Mode || uint32(stat.Nlink) != want.Nlink || stat.Uid != want.Uid || stat.Gid != want.Gid || stat.Blocks != int64(want.Blocks) || stat.Rdev != uint64(want.Rdev) || stat.Atim.Sec != int64(want.Atime) || stat.Atim.Nsec != int64(want.Atimensec) || stat.Mtim.Sec != int64(want.Mtime) || stat.Mtim.Nsec != int64(want.Mtimensec) || stat.Ctim.Sec != int64(want.Ctime) || stat.Ctim.Nsec != int64(want.Ctimensec) {
		t.Fatalf("cached stat differs: stat=%+v core=%+v", stat, entry)
	}
	return entry
}
func holdSetAttrKernelReply(t *testing.T, f *setAttrKernelFixture, path string, inode uint64) (*setAttrTestGate, <-chan error) {
	t.Helper()
	g := newSetAttrTestGate(t, nil)
	f.replies.arm(inode, g)
	done := make(chan error, 1)
	go func() {
		var out unix.Statx_t
		done <- unix.Statx(unix.AT_FDCWD, path, unix.AT_STATX_FORCE_SYNC, unix.STATX_BASIC_STATS, &out)
	}()
	g.wait(t)
	return g, done
}
func waitSetAttrTestResult(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(3 * time.Second):
		t.Fatal("SetAttr test request did not complete")
		return nil
	}
}

func TestMountedExclusiveCoreSetAttrLateReply(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 for concrete-core SetAttr reply ordering")
	}
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		t.Run(engine, func(t *testing.T) {
			f := mountSetAttrKernelFixture(t, engine)
			path := filepath.Join(f.mount, "file")
			alias := filepath.Join(f.mount, "alias")
			if err := os.WriteFile(path, []byte("original"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Link(path, alias); err != nil {
				t.Fatal(err)
			}
			inode := checkSetAttrKernelStat(t, f, path).Inode
			changes := []struct {
				name   string
				change func() error
			}{
				{"chmod", func() error { return os.Chmod(path, 0640) }},
				{"chown", func() error { return os.Chown(path, os.Getuid(), os.Getgid()) }},
				{"utimens", func() error {
					return unix.UtimesNano(path, []unix.Timespec{{Sec: 123456789, Nsec: 123}, {Sec: 234567891, Nsec: 456}})
				}},
				{"truncate", func() error { return os.Truncate(path, 2) }},
			}
			for _, change := range changes {
				t.Run(change.name, func(t *testing.T) {
					old, done := holdSetAttrKernelReply(t, f, alias, inode)
					if err := change.change(); err != nil {
						t.Fatal(err)
					}
					old.release()
					if err := waitSetAttrTestResult(t, done); err != nil {
						t.Fatal(err)
					}
					checkSetAttrKernelStat(t, f, path)
					checkSetAttrKernelStat(t, f, alias)
				})
			}
			for _, failure := range []error{nil, syscall.EIO} {
				name := "during-success"
				if failure != nil {
					name = "during-failure"
				}
				t.Run(name, func(t *testing.T) {
					before := checkSetAttrKernelStat(t, f, path)
					admission := newSetAttrTestGate(t, failure)
					f.engine.arm(admission)
					changed := make(chan error, 1)
					go func() { changed <- os.Chmod(path, 0620) }()
					admission.wait(t)
					old, done := holdSetAttrKernelReply(t, f, alias, inode)
					admission.release()
					err := waitSetAttrTestResult(t, changed)
					if !errors.Is(err, failure) {
						t.Fatalf("SetAttr error %v want %v", err, failure)
					}
					old.release()
					if err := waitSetAttrTestResult(t, done); err != nil {
						t.Fatal(err)
					}
					after := checkSetAttrKernelStat(t, f, path)
					checkSetAttrKernelStat(t, f, alias)
					if failure != nil && (after.Mode != before.Mode || !after.ChangeTime.Equal(before.ChangeTime) || after.Size != before.Size) {
						t.Fatalf("failed metadata admission changed inode: before=%+v after=%+v", before, after)
					}
				})
			}
		})
	}
}

func TestMountedExclusiveCoreSetAttrFailedFlush(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 for failed-flush late attribute replies")
	}
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		t.Run(engine, func(t *testing.T) {
			for _, during := range []bool{false, true} {
				name := "before"
				if during {
					name = "during"
				}
				t.Run(name, func(t *testing.T) {
					f := mountSetAttrKernelFixture(t, engine)
					path := filepath.Join(f.mount, "file")
					file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0600)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() {
						if err := file.Close(); err != nil && !errors.Is(err, syscall.EIO) {
							t.Error(err)
						}
					})
					if _, err := file.Write([]byte("pending foreground attributes")); err != nil {
						t.Fatal(err)
					}
					before := checkSetAttrKernelStat(t, f, path)
					var old *setAttrTestGate
					var done <-chan error
					if !during {
						old, done = holdSetAttrKernelReply(t, f, path, before.Inode)
					}
					upload := newSetAttrTestGate(t, syscall.EIO)
					f.objects.arm(upload)
					changed := make(chan error, 1)
					go func() { changed <- os.Chmod(path, 0640) }()
					upload.wait(t)
					if during {
						old, done = holdSetAttrKernelReply(t, f, path, before.Inode)
					}
					f.allowCloseIOError = true
					upload.release()
					if err := waitSetAttrTestResult(t, changed); !errors.Is(err, syscall.EIO) {
						t.Fatalf("flush failure returned %v", err)
					}
					old.release()
					if err := waitSetAttrTestResult(t, done); err != nil {
						t.Fatal(err)
					}
					after := checkSetAttrKernelStat(t, f, path)
					if after.Size != before.Size || after.Mode != before.Mode || !after.AccessTime.Equal(before.AccessTime) || !after.ModTime.Equal(before.ModTime) || !after.ChangeTime.Equal(before.ChangeTime) {
						t.Fatalf("failed flush introduced stat changes: before=%+v after=%+v", before, after)
					}
				})
			}
		})
	}
}
