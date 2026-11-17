//go:build linux

package fuse

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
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

// Only the engine is decorated. Access remains the actual *core.FileSystem
// required by renameScopedSource; the standard NodeFS owns all kernel IDs.
type renameMountEngine struct {
	meta.Engine
	mu    sync.Mutex
	armed bool
	calls int
	gate  *renameMountAdmission
}

type renameMountAdmission struct {
	entered, resume chan struct{}
	once            sync.Once
}

func (g *renameMountAdmission) release() { g.once.Do(func() { close(g.resume) }) }
func (e *renameMountEngine) arm(g *renameMountAdmission) {
	e.mu.Lock()
	e.armed, e.calls, e.gate = true, 0, g
	e.mu.Unlock()
}
func (e *renameMountEngine) count() int { e.mu.Lock(); defer e.mu.Unlock(); return e.calls }
func (e *renameMountEngine) admission(ctx context.Context) error {
	e.mu.Lock()
	if e.armed {
		e.calls++
	}
	g := e.gate
	e.gate = nil
	e.mu.Unlock()
	if g == nil {
		return nil
	}
	close(g.entered)
	select {
	case <-g.resume:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(10 * time.Second):
		return syscall.ETIMEDOUT
	}
}
func (e *renameMountEngine) Update(ctx context.Context, fn func(meta.Tx) error) error {
	if err := e.admission(ctx); err != nil {
		return err
	}
	return e.Engine.Update(ctx, fn)
}
func (e *renameMountEngine) UpdateAsync(ctx context.Context, fn func(meta.Tx) error) error {
	if err := e.admission(ctx); err != nil {
		return err
	}
	if a, ok := e.Engine.(meta.AsyncUpdater); ok {
		return a.UpdateAsync(ctx, fn)
	}
	return e.Engine.Update(ctx, fn)
}
func (e *renameMountEngine) Sync(ctx context.Context) error { return e.Engine.(meta.Syncer).Sync(ctx) }
func (e *renameMountEngine) Barrier(ctx context.Context) error {
	return e.Engine.(meta.Barrier).Barrier(ctx)
}

type renameMountDomains struct{ global, generic, parent, source, epoch uint64 }
type renameMountFence struct {
	id       uint64
	off, len int64
	domains  renameMountDomains
	status   gofuse.Status
}
type renameMountWire struct {
	id              uint64
	entered, resume chan struct{}
	once            sync.Once
	out             gofuse.AttrOut // immutable after entered closes
	stamp           metadataReplyStamp
}

func (g *renameMountWire) release() { g.once.Do(func() { close(g.resume) }) }

// OUTSIDE rawFileSystem: the held reply has completed GETATTR validation and
// already owns its final TTL. Holding Access or the inner bridge is insufficient
// to exercise the late-wire version fence.
type renameMountRaw struct {
	gofuse.RawFileSystem
	cache          *exclusiveMetadataCache
	mu             sync.Mutex
	parent, source uint64
	armed          bool
	suppress, fail uint64
	attempts       int
	fences         []renameMountFence
	reads          map[uint64]int
	last           map[uint64]gofuse.AttrOut
	next           *renameMountWire
}

func (r *renameMountRaw) domains() renameMountDomains {
	r.cache.mu.Lock()
	defer r.cache.mu.Unlock()
	return renameMountDomains{r.cache.active, r.cache.genericAttr.active,
		r.cache.attrStripes[r.parent%256].active, r.cache.attrStripes[r.source%256].active, r.cache.epoch}
}
func (r *renameMountRaw) Init(server *gofuse.Server) {
	r.RawFileSystem.Init(server)
	actual := r.cache.notify
	r.cache.notify = func(id uint64, off, length int64) gofuse.Status {
		r.mu.Lock()
		armed, suppress, fail := r.armed, r.suppress, r.fail
		r.mu.Unlock()
		if !armed {
			return actual(id, off, length)
		}
		event := renameMountFence{id: id, off: off, len: length, domains: r.domains()}
		if id == fail {
			event.status = gofuse.EIO
		} else if id != suppress {
			event.status = actual(id, off, length)
		}
		r.mu.Lock()
		r.fences = append(r.fences, event)
		r.mu.Unlock()
		return event.status
	}
}
func (r *renameMountRaw) arm(suppress, fail uint64) {
	r.mu.Lock()
	r.armed, r.suppress, r.fail, r.attempts = true, suppress, fail, 0
	r.fences = nil
	r.mu.Unlock()
}
func (r *renameMountRaw) hold(id uint64) *renameMountWire {
	g := &renameMountWire{id: id, entered: make(chan struct{}), resume: make(chan struct{})}
	r.mu.Lock()
	r.next = g
	r.mu.Unlock()
	return g
}
func (r *renameMountRaw) GetAttr(cancel <-chan struct{}, in *gofuse.GetAttrIn, out *gofuse.AttrOut) gofuse.Status {
	status := r.RawFileSystem.GetAttr(cancel, in, out)
	r.mu.Lock()
	r.reads[in.NodeId]++
	r.last[in.NodeId] = *out
	g := r.next
	if status != gofuse.OK || g == nil || g.id != in.NodeId {
		g = nil
	} else {
		r.next = nil
	}
	r.mu.Unlock()
	if g != nil {
		g.out, g.stamp = *out, r.cache.replyStamp()
		close(g.entered)
		select {
		case <-g.resume:
		case <-cancel:
			return gofuse.EINTR
		case <-time.After(10 * time.Second):
			return gofuse.EIO
		}
	}
	return status
}
func (r *renameMountRaw) Rename(cancel <-chan struct{}, in *gofuse.RenameIn, oldName, newName string) gofuse.Status {
	r.mu.Lock()
	if r.armed {
		r.attempts++
	}
	r.mu.Unlock()
	return r.RawFileSystem.Rename(cancel, in, oldName, newName)
}
func (r *renameMountRaw) reply(id uint64) (gofuse.AttrOut, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.last[id], r.reads[id]
}

type renameMountJob struct {
	done chan struct{}
	err  error // immutable after done closes
}
type renameMountFixture struct {
	storage                     *core.FileSystem
	engine                      *renameMountEngine
	cache                       *exclusiveMetadataCache
	raw                         *renameMountRaw
	parent                      *Node
	source, other               *fusefs.Inode
	mount                       string
	parentFD, sourceFD, otherFD int
	fds                         []int
	jobs                        []*renameMountJob
	wires                       []*renameMountWire
	admissions                  []*renameMountAdmission
}

func (f *renameMountFixture) start(fn func() error) *renameMountJob {
	j := &renameMountJob{done: make(chan struct{})}
	f.jobs = append(f.jobs, j)
	go func() { j.err = fn(); close(j.done) }()
	return j
}
func (j *renameMountJob) wait(t *testing.T) error {
	t.Helper()
	select {
	case <-j.done:
		return j.err
	case <-time.After(5 * time.Second):
		t.Fatal("owned rename-scope syscall did not finish")
		return syscall.ETIMEDOUT
	}
}
func renameMountWait(t *testing.T, entered <-chan struct{}) {
	t.Helper()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("owned rename-scope gate not entered")
	}
}
func (f *renameMountFixture) force(t *testing.T, fd int) *renameMountJob {
	t.Helper()
	owned, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	return f.start(func() (err error) {
		defer func() { err = errors.Join(err, unix.Close(owned)) }()
		var out unix.Statx_t
		return unix.Statx(owned, "", unix.AT_EMPTY_PATH|unix.AT_STATX_FORCE_SYNC, unix.STATX_BASIC_STATS, &out)
	})
}
func (f *renameMountFixture) rename(t *testing.T) *renameMountJob {
	t.Helper()
	owned, err := unix.FcntlInt(uintptr(f.parentFD), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	return f.start(func() (err error) {
		defer func() { err = errors.Join(err, unix.Close(owned)) }()
		// One real syscall, flags=0; no mutation retry loop or os.Rename Lstat.
		return unix.Renameat2(owned, "old", owned, "new", 0)
	})
}
func (f *renameMountFixture) balanced(t *testing.T) {
	t.Helper()
	f.cache.mu.Lock()
	defer f.cache.mu.Unlock()
	if f.cache.active != 0 || f.cache.genericAttr.active != 0 || f.cache.clockExhausted {
		t.Fatalf("unbalanced global/generic domains: %d/%d exhausted=%v", f.cache.active, f.cache.genericAttr.active, f.cache.clockExhausted)
	}
	for i, s := range f.cache.attrStripes {
		if s.active != 0 {
			t.Fatalf("stripe %d retains owner %+v", i, s)
		}
	}
}
func (f *renameMountFixture) checkFences(t *testing.T, failedID uint64) {
	t.Helper()
	f.raw.mu.Lock()
	events, attempts := append([]renameMountFence(nil), f.raw.fences...), f.raw.attempts
	f.raw.mu.Unlock()
	want := []uint64{f.parent.NodeID(), f.source.NodeID()}
	if failedID == want[0] {
		want = want[:1]
	}
	if attempts != 1 || len(events) != len(want) {
		t.Fatalf("expected one raw rename and ordered fences %v: attempts=%d events=%+v", want, attempts, events)
	}
	for i, e := range events {
		if e.id != want[i] || e.off != -1 || e.len != 0 || e.domains.global == 0 || e.domains.generic != 0 || e.domains.parent == 0 || e.domains.source == 0 {
			t.Fatalf("notification missing scoped/global ownership or wrong wire ID: %+v want=%d", e, want[i])
		}
		if e.id == failedID {
			if e.status != gofuse.EIO {
				t.Fatal("failure was not injected", e)
			}
		} else if e.status != gofuse.OK {
			t.Fatalf("held kernel identity must accept its notification: %+v", e)
		}
	}
}

func mountRenameScopeFixture(t *testing.T, kind string) *renameMountFixture {
	t.Helper()
	owned, err := os.MkdirTemp("/data1", "compactfs-rename-scope-")
	if err != nil {
		t.Fatal(err)
	}
	f := &renameMountFixture{mount: filepath.Join(owned, "mnt")}
	var engine meta.Engine
	var server *gofuse.Server
	var served <-chan struct{}
	t.Cleanup(func() {
		for _, g := range f.wires {
			g.release()
		}
		for _, g := range f.admissions {
			g.release()
		}
		safe := true
		for _, j := range f.jobs {
			select {
			case <-j.done:
			case <-time.After(5 * time.Second):
				safe = false
				t.Error("owned client did not join before unmount")
			}
		}
		for _, fd := range f.fds {
			if err := unix.Close(fd); err != nil {
				t.Error(err)
			}
		}
		if server != nil && served != nil {
			if err := stopMmapServer(server, f.mount); err != nil {
				t.Error(err)
				safe = false
			}
			select {
			case <-served:
			case <-time.After(5 * time.Second):
				safe = false
				t.Error("owned Serve did not join")
			}
		}
		// A timed-out client may finish after this owned connection was stopped.
		for _, j := range f.jobs {
			select {
			case <-j.done:
			default:
				safe = false
			}
		}
		if !safe {
			t.Logf("retaining borrowed core/engine and %s", owned)
			return
		}
		if f.storage != nil {
			if err := f.storage.Close(); err != nil {
				t.Error(err)
				return
			}
		}
		if engine != nil {
			if err := engine.Close(); err != nil {
				t.Error(err)
				return
			}
		}
		if err := os.RemoveAll(owned); err != nil {
			t.Error(err)
		}
	})
	engine, err = meta.Open(meta.Options{Path: filepath.Join(owned, "metadata"), Engine: kind, CacheBytes: 8 << 20})
	if err != nil {
		t.Fatal(err)
	}
	f.engine = &renameMountEngine{Engine: engine}
	ns, err := meta.OpenNamespace(t.Context(), f.engine)
	if err != nil {
		t.Fatal(err)
	}
	f.storage, err = core.New(core.Config{Namespace: ns, Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}}, ChunkSize: 4096, Workers: 1, WriteQueue: 4, Read: &core.ReadConfig{}})
	if err != nil {
		t.Fatal(err)
	}
	create := func(parent uint64, name string, kind meta.Kind) meta.Entry {
		t.Helper()
		entry, err := f.storage.Create(t.Context(), parent, name, kind, 0700, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		return entry
	}
	// Unregistered namespace inodes consume stable IDs but no protocol IDs.
	for i := 0; i < 8; i++ {
		create(1, fmt.Sprintf("dummy-%d", i), meta.KindFile)
	}
	parentEntry := create(1, "dir", meta.KindDirectory)
	create(parentEntry.Inode, "old", meta.KindFile)
	create(1, "other", meta.KindFile)
	if err := f.engine.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	entry, err := f.storage.GetAttr(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	f.cache = newExclusiveMetadataCache(f.storage)
	if !f.cache.createParentOnly || f.storage.HasWriteback() || f.storage.HistoryEnabled() {
		t.Fatal("fixture must keep concrete local core without history/staging")
	}
	root := &Node{FS: f.storage, Entry: entry, attrTTL: time.Hour, metadataCache: f.cache}
	options := gofuse.MountOptions{Options: []string{"noatime", "default_permissions"}, MaxWrite: 1 << 20}
	applyDataCachePolicy(&options, false)
	bridge := fusefs.NewNodeFS(root, &fusefs.Options{MountOptions: options, RootStableAttr: &fusefs.StableAttr{Ino: 1, Mode: syscall.S_IFDIR}, NullPermissions: true})
	// Explicit certificate for exactly this concrete-core + standard bridge.
	f.cache.renameAtNode = true
	raw := newRawFileSystem(bridge, f.storage)
	raw.metadataCache = f.cache
	f.raw = &renameMountRaw{RawFileSystem: raw, cache: f.cache, reads: make(map[uint64]int), last: make(map[uint64]gofuse.AttrOut)}
	if err := os.Mkdir(f.mount, 0700); err != nil {
		t.Fatal(err)
	}
	server, err = gofuse.NewServer(f.raw, f.mount, &options)
	if err != nil {
		t.Fatal(err)
	}
	joined := make(chan struct{})
	served = joined
	go func() { server.Serve(); close(joined) }()
	if err := server.WaitMount(); err != nil {
		t.Fatal(err)
	}
	open := func(path string) int {
		t.Helper()
		fd, err := unix.Open(path, unix.O_PATH|unix.O_CLOEXEC, 0)
		if err != nil {
			t.Fatal(err)
		}
		f.fds = append(f.fds, fd)
		return fd
	}
	f.parentFD, f.sourceFD, f.otherFD = open(filepath.Join(f.mount, "dir")), open(filepath.Join(f.mount, "dir", "old")), open(filepath.Join(f.mount, "other"))
	f.parent = root.GetChild("dir").Operations().(*Node)
	f.source, f.other = f.parent.GetChild("old"), root.GetChild("other")
	f.raw.parent, f.raw.source = f.parent.NodeID(), f.source.NodeID()
	if f.parent.NodeID() == f.parent.Entry.Inode || f.source.NodeID() == f.source.StableAttr().Ino {
		t.Fatal("fixture must separate wire and stable identities")
	}
	if f.parent.NodeID()%256 == f.source.NodeID()%256 || f.other.NodeID()%256 == f.source.NodeID()%256 || f.other.NodeID()%256 == f.parent.NodeID()%256 {
		t.Fatal("unrelated GETATTR control must not collide with either stripe")
	}
	if id := f.parent.renameScopedSource(t.Context(), f.parent, f.source, nil, "old", "new", 0); id != f.source.NodeID() {
		t.Fatalf("real mounted fixture does not qualify for scope: got=%d want=%d", id, f.source.NodeID())
	}
	f.balanced(t)
	return f
}

func renameMountAttr(st unix.Stat_t) gofuse.Attr {
	return gofuse.Attr{Ino: st.Ino, Size: uint64(st.Size), Mode: st.Mode, Nlink: uint32(st.Nlink), Owner: gofuse.Owner{Uid: st.Uid, Gid: st.Gid}, Rdev: uint32(st.Rdev), Atime: uint64(st.Atim.Sec), Atimensec: uint32(st.Atim.Nsec), Mtime: uint64(st.Mtim.Sec), Mtimensec: uint32(st.Mtim.Nsec), Ctime: uint64(st.Ctim.Sec), Ctimensec: uint32(st.Ctim.Nsec)}
}
func renameMountSame(a, b gofuse.Attr) bool {
	return a.Ino == b.Ino && a.Size == b.Size && a.Mode == b.Mode && a.Nlink == b.Nlink && a.Uid == b.Uid && a.Gid == b.Gid && a.Rdev == b.Rdev && a.Atime == b.Atime && a.Atimensec == b.Atimensec && a.Mtime == b.Mtime && a.Mtimensec == b.Mtimensec && a.Ctime == b.Ctime && a.Ctimensec == b.Ctimensec
}
func (f *renameMountFixture) attr(t *testing.T, inode uint64) gofuse.Attr {
	t.Helper()
	e, err := f.storage.GetAttr(t.Context(), inode)
	if err != nil {
		t.Fatal(err)
	}
	var out gofuse.Attr
	fillAttr(&out, e)
	return out
}
func (f *renameMountFixture) checkCommitted(t *testing.T) {
	t.Helper()
	if _, err := f.storage.Lookup(t.Context(), f.parent.Entry.Inode, "old"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatal("source name survived rename", err)
	}
	e, err := f.storage.Lookup(t.Context(), f.parent.Entry.Inode, "new")
	if err != nil || e.Inode != f.source.StableAttr().Ino || e.Nlink != 1 {
		t.Fatal("wrong rename destination", e, err)
	}
	if err := f.storage.Namespace().Snapshot().Validate(); err != nil {
		t.Fatal(err)
	}
	f.checkFences(t, 0)
	f.balanced(t)
}

func TestMountedExclusiveRenameScopeLateWire(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 for real narrow rename late-wire validation")
	}
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		for _, target := range []string{"parent", "source"} {
			for _, suppress := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/suppress=%v", kind, target, suppress), func(t *testing.T) {
					f := mountRenameScopeFixture(t, kind)
					id, stable, fd := f.parent.NodeID(), f.parent.Entry.Inode, f.parentFD
					if target == "source" {
						id, stable, fd = f.source.NodeID(), f.source.StableAttr().Ino, f.sourceFD
					}
					before := f.attr(t, stable)
					g := f.raw.hold(id)
					f.wires = append(f.wires, g)
					query := f.force(t, fd)
					renameMountWait(t, g.entered)
					if g.out.Timeout() != time.Hour || g.stamp.active || !renameMountSame(g.out.Attr, before) {
						t.Fatalf("not a completed old one-hour reply: ttl=%v stamp=%+v out=%+v core=%+v", g.out.Timeout(), g.stamp, g.out, before)
					}
					suppressed := uint64(0)
					if suppress {
						suppressed = id
					}
					f.raw.arm(suppressed, 0)
					f.engine.arm(nil)
					if err := f.rename(t).wait(t); err != nil {
						t.Fatal(err)
					}
					f.checkCommitted(t)
					post := f.attr(t, stable)
					if renameMountSame(before, post) {
						t.Fatal("rename did not change the queried ctime/parent timestamps")
					}
					select {
					case <-query.done:
						t.Fatal("old reply escaped before release")
					default:
					}
					g.release()
					if err := query.wait(t); err != nil {
						t.Fatal(err)
					}
					_, readsBefore := f.raw.reply(id)
					actual, err := parentWireFstat(fd)
					if err != nil {
						t.Fatal(err)
					}
					_, readsAfter := f.raw.reply(id)
					observed := renameMountAttr(actual)
					if suppress {
						if !renameMountSame(observed, g.out.Attr) || renameMountSame(observed, post) || readsAfter != readsBefore {
							t.Fatalf("negative control failed to observe the completed old cached lease: observed=%+v old=%+v post=%+v ordinaryGetattrs=%d", observed, g.out.Attr, post, readsAfter-readsBefore)
						}
					} else if !renameMountSame(observed, post) {
						t.Fatalf("normal prefence did not reject old lease: observed=%+v post=%+v ordinaryGetattrs=%d", observed, post, readsAfter-readsBefore)
					}
					t.Logf("NARROW_RENAME_LATE_WIRE target=%s suppress=%v parentWire=%d sourceWire=%d queriedStable=%d oldTTL=%v oldCtime=%d.%09d postCtime=%d.%09d ordinaryGetattrs=%d", target, suppress, f.parent.NodeID(), f.source.NodeID(), stable, g.out.Timeout(), before.Ctime, before.Ctimensec, post.Ctime, post.Ctimensec, readsAfter-readsBefore)
				})
			}
		}
	}
}

func TestMountedExclusiveRenameScopePrecommit(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 for real narrow rename precommit snapshots")
	}
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		t.Run(kind, func(t *testing.T) {
			f := mountRenameScopeFixture(t, kind)
			before := f.storage.Namespace().Snapshot()
			g := &renameMountAdmission{entered: make(chan struct{}), resume: make(chan struct{})}
			f.admissions = append(f.admissions, g)
			f.raw.arm(0, 0)
			f.engine.arm(g)
			mutation := f.rename(t)
			select {
			case <-g.entered:
			case <-mutation.done:
				f.raw.mu.Lock()
				attempts, fences := f.raw.attempts, append([]renameMountFence(nil), f.raw.fences...)
				f.raw.mu.Unlock()
				t.Fatalf("rename finished before engine gate: err=%v attempts=%d fences=%+v domains=%+v", mutation.err, attempts, fences, f.raw.domains())
			case <-time.After(5 * time.Second):
				t.Fatalf("engine gate not entered: admissions=%d domains=%+v", f.engine.count(), f.raw.domains())
			}
			f.checkFences(t, 0)
			if d := f.raw.domains(); d.global == 0 || d.generic != 0 || d.parent == 0 || d.source == 0 || f.cache.validReply(f.cache.replyStamp()) {
				t.Fatalf("raw/global or attr scope missing before commit: %+v", d)
			}
			for _, tc := range []struct {
				name      string
				id, inode uint64
				fd        int
				ttl       time.Duration
			}{
				{"parent", f.parent.NodeID(), f.parent.Entry.Inode, f.parentFD, 0},
				{"source", f.source.NodeID(), f.source.StableAttr().Ino, f.sourceFD, 0},
				{"unrelated", f.other.NodeID(), f.other.StableAttr().Ino, f.otherFD, time.Hour},
			} {
				old := f.attr(t, tc.inode)
				_, reads := f.raw.reply(tc.id)
				if err := f.force(t, tc.fd).wait(t); err != nil {
					t.Fatal(err)
				}
				out, after := f.raw.reply(tc.id)
				if after != reads+1 || out.Timeout() != tc.ttl || !renameMountSame(out.Attr, old) {
					t.Fatalf("precommit %s was not the actual old scoped snapshot: GETATTRs=%d ttl=%v want=%v out=%+v core=%+v", tc.name, after-reads, out.Timeout(), tc.ttl, out, old)
				}
			}
			if !reflect.DeepEqual(before, f.storage.Namespace().Snapshot()) {
				t.Fatal("engine admission gate did not retain old namespace")
			}
			g.release()
			if err := mutation.wait(t); err != nil {
				t.Fatal(err)
			}
			f.checkCommitted(t)
			if f.engine.count() != 1 {
				t.Fatalf("expected one engine admission, got %d", f.engine.count())
			}
			t.Log("NARROW_RENAME_PRECOMMIT parent/source TTL0; unrelated TTL1h; global active through real engine admission")
		})
	}
}

func TestMountedExclusiveRenameScopeFenceFailure(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 for real narrow rename notification failure")
	}
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		for _, target := range []string{"parent", "source"} {
			t.Run(kind+"/"+target, func(t *testing.T) {
				f := mountRenameScopeFixture(t, kind)
				before := f.storage.Namespace().Snapshot()
				store := &meta.EngineStore{Engine: f.engine.Engine}
				dbBefore, err := store.Load(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				id := f.parent.NodeID()
				if target == "source" {
					id = f.source.NodeID()
				}
				f.raw.arm(0, id)
				f.engine.arm(nil)
				if err := f.rename(t).wait(t); !errors.Is(err, unix.EIO) {
					t.Fatalf("failed notify returned %v, want EIO", err)
				}
				f.checkFences(t, id)
				f.balanced(t)
				if f.engine.count() != 0 || !reflect.DeepEqual(before, f.storage.Namespace().Snapshot()) {
					t.Fatal("failed prefence admitted an update or changed RAM")
				}
				if err := f.engine.Sync(t.Context()); err != nil {
					t.Fatal(err)
				}
				dbAfter, err := store.Load(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(dbBefore, dbAfter) {
					t.Fatal("failed prefence changed persistent namespace")
				}
				t.Logf("NARROW_RENAME_NOTIFY_FAILURE target=%s no engine admission; full RAM/DB unchanged; all domains balanced", target)
			})
		}
	}
}
