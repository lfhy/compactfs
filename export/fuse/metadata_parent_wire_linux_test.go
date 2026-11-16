//go:build linux

package fuse

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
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

type parentWireGate struct {
	entered, resume chan struct{}
	once            sync.Once
	out             gofuse.AttrOut // immutable after entered closes
	stamp           metadataReplyStamp
}

func (g *parentWireGate) release() { g.once.Do(func() { close(g.resume) }) }

// This wrapper is OUTSIDE rawFileSystem: its delegate has already completed
// validReply and assigned the wire TTL before we hold the reply. An Access or
// inner bridge gate would instead exercise the existing overlap-to-TTL0 path.
type parentWireRaw struct {
	gofuse.RawFileSystem
	cache          *exclusiveMetadataCache
	suppressFence  bool
	parentGetattrs atomic.Uint64
	parentFences   atomic.Uint64
	mu             sync.Mutex
	next           *parentWireGate
	attempts       *parentWireAttempts
}

func (r *parentWireRaw) Init(server *gofuse.Server) {
	r.RawFileSystem.Init(server)
	actualNotify := r.cache.notify
	r.cache.notify = func(id uint64, off, length int64) gofuse.Status {
		if id == 1 && off == -1 && length == 0 {
			index := r.parentFences.Add(1)
			receipt, inject := r.attempts.fenceEnter(index, r.cache.replyStamp().active)
			status := gofuse.OK
			if inject {
				status = gofuse.EINTR // controlled pre-commit failure; no product edit
			} else if !r.suppressFence {
				status = actualNotify(id, off, length)
			}
			r.attempts.fenceReturn(receipt, status)
			return status
		}
		return actualNotify(id, off, length)
	}
}

func (r *parentWireRaw) arm() *parentWireGate {
	g := &parentWireGate{entered: make(chan struct{}), resume: make(chan struct{})}
	r.mu.Lock()
	r.next = g
	r.mu.Unlock()
	return g
}

func (r *parentWireRaw) GetAttr(cancel <-chan struct{}, in *gofuse.GetAttrIn, out *gofuse.AttrOut) gofuse.Status {
	if in.NodeId == 1 {
		r.parentGetattrs.Add(1)
	}
	status := r.RawFileSystem.GetAttr(cancel, in, out)
	r.mu.Lock()
	g := r.next
	if status != gofuse.OK || in.NodeId != 1 {
		g = nil
	} else {
		r.next = nil
	}
	r.mu.Unlock()
	if g != nil {
		g.out = *out
		g.stamp = r.cache.replyStamp()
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

type parentWireJob struct{ done chan error }

type parentWireFixture struct {
	storage *core.FileSystem
	raw     *parentWireRaw
	mount   string
	fd      int
	gates   []*parentWireGate
	jobs    []*parentWireJob
}

func (f *parentWireFixture) start(fn func() error) *parentWireJob {
	j := &parentWireJob{done: make(chan error, 1)}
	f.jobs = append(f.jobs, j)
	go func() { j.done <- fn(); close(j.done) }()
	return j
}

func waitParentWireJob(t *testing.T, j *parentWireJob) {
	t.Helper()
	select {
	case err := <-j.done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("owned parent-wire syscall did not complete")
	}
}

func mountParentWireFixture(t *testing.T, kind string, suppress bool) *parentWireFixture {
	t.Helper()
	owned, err := os.MkdirTemp("/data1", "compactfs-parent-wire-")
	if err != nil {
		t.Fatal(err)
	}
	f := &parentWireFixture{mount: filepath.Join(owned, "mnt"), fd: -1}
	var engine meta.Engine
	var server *gofuse.Server
	var served <-chan struct{}
	t.Cleanup(func() {
		// Release every controllable wait before joining any client or server.
		for _, gate := range f.gates {
			gate.release()
		}
		if f.fd >= 0 {
			if err := unix.Close(f.fd); err != nil {
				t.Error(err)
			}
		}
		safe := true
		if server != nil {
			// Normal unmount is the expected path. A failure is still a test
			// failure; emergency detach is restricted to this owned mount.
			if err := stopMmapServer(server, f.mount); err != nil {
				t.Errorf("owned mount cleanup required recovery: %v", err)
				safe = !errors.Is(err, errMmapServerNotJoined)
			}
			select {
			case <-served:
			case <-time.After(5 * time.Second):
				t.Error("owned Serve did not join")
				safe = false
			}
		}
		for _, job := range f.jobs {
			select {
			case <-job.done:
			case <-time.After(5 * time.Second):
				t.Error("owned client did not join after mount cleanup")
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
		} else {
			t.Logf("cleanup joined Serve and %d clients; removed %s", len(f.jobs), owned)
		}
	})
	engine, err = meta.Open(meta.Options{Path: filepath.Join(owned, "metadata"), Engine: kind, CacheBytes: 8 << 20})
	if err != nil {
		t.Fatal(err)
	}
	ns, err := meta.OpenNamespace(t.Context(), engine)
	if err != nil {
		t.Fatal(err)
	}
	f.storage, err = core.New(core.Config{Namespace: ns, Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}}, ChunkSize: 4096, Workers: 1, WriteQueue: 4, Read: &core.ReadConfig{}})
	if err != nil {
		t.Fatal(err)
	}
	entry, err := f.storage.GetAttr(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	cache := newExclusiveMetadataCache(f.storage)
	if !cache.setAttrFailureAtomic || f.storage.HasWriteback() || f.storage.HistoryEnabled() {
		t.Fatal("fixture must use the concrete local core without staging/history")
	}
	root := &Node{FS: f.storage, Entry: entry, attrTTL: time.Hour, metadataCache: cache}
	options := gofuse.MountOptions{Options: []string{"noatime", "default_permissions"}, MaxWrite: 1 << 20}
	applyDataCachePolicy(&options, false)
	bridge := fusefs.NewNodeFS(root, &fusefs.Options{MountOptions: options, RootStableAttr: &fusefs.StableAttr{Ino: 1, Mode: syscall.S_IFDIR}, NullPermissions: true})
	raw := newRawFileSystem(bridge, f.storage)
	raw.metadataCache = cache
	f.raw = &parentWireRaw{RawFileSystem: raw, cache: cache, suppressFence: suppress, attempts: &parentWireAttempts{ns: ns}}
	// Preserve all bridge capabilities and the concrete core.Access identity.
	raw.RawFileSystem = &parentWireDelegateProbe{parentWireObservedBridge: bridge.(parentWireObservedBridge), owner: f.raw}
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
	f.fd, err = unix.Open(f.mount, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func parentWireFstat(fd int) (out unix.Stat_t, err error) {
	// This helper retries read-only EINTR. The fixture adds no mutation retry loop;
	// standard os.Mkdir/os.Remove may retry EINTR and issue distinct raw requests.
	for attempt := 0; attempt < 8; attempt++ {
		err = unix.Fstat(fd, &out)
		if err != unix.EINTR {
			break
		}
	}
	return out, err
}

func TestMountedExclusiveMetadataParentLateWireReply(t *testing.T) {
	runParentWireLeaseWindows(t, false)
}

func TestMountedExclusiveMetadataParentFenceEINTR(t *testing.T) {
	runParentWireLeaseWindows(t, true)
}

func runParentWireLeaseWindows(t *testing.T, inject bool) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 for the late-wire parent attribute fence")
	}
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		for _, suppress := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/suppress-parent-fence=%v", kind, suppress), func(t *testing.T) {
				f := mountParentWireFixture(t, kind, suppress)
				child := filepath.Join(f.mount, "child")
				for _, operation := range []string{"mkdir", "rmdir"} {
					// Warm the complete current parent first. The next FORCE_SYNC
					// request is the only held GETATTR, not a permission miss.
					before, err := f.storage.GetAttr(t.Context(), 1)
					if err != nil {
						t.Fatal(err)
					}
					warm, err := parentWireFstat(f.fd)
					if err != nil {
						t.Fatal(err)
					}
					// In the negative case the preceding stale lease is refreshed
					// explicitly before arming this independent second window.
					if uint32(warm.Nlink) != before.Nlink {
						var refreshed unix.Statx_t
						if err := unix.Statx(f.fd, "", unix.AT_EMPTY_PATH|unix.AT_STATX_FORCE_SYNC, unix.STATX_BASIC_STATS, &refreshed); err != nil {
							t.Fatal(err)
						}
						if refreshed.Nlink != before.Nlink {
							t.Fatalf("independent window did not warm the current parent: refreshed=%+v core=%+v", refreshed, before)
						}
					}
					g := f.raw.arm()
					f.gates = append(f.gates, g)
					// The client owns its duplicate before the goroutine starts.
					// Cleanup may close the fixture FD without a late syscall ever
					// observing a reused descriptor number.
					queryFD, err := unix.FcntlInt(uintptr(f.fd), unix.F_DUPFD_CLOEXEC, 0)
					if err != nil {
						t.Fatal(err)
					}
					query := f.start(func() (err error) {
						defer func() { err = errors.Join(err, unix.Close(queryFD)) }()
						var out unix.Statx_t
						return unix.Statx(queryFD, "", unix.AT_EMPTY_PATH|unix.AT_STATX_FORCE_SYNC, unix.STATX_BASIC_STATS, &out)
					})
					select {
					case <-g.entered:
					case <-time.After(5 * time.Second):
						t.Fatal("outer raw GETATTR gate not entered")
					}
					if g.out.Timeout() != time.Hour || g.out.Nlink != before.Nlink || g.stamp.active {
						t.Fatalf("held reply did not acquire a completed old one-hour lease: ttl=%v out=%+v before=%+v stamp=%+v", g.out.Timeout(), g.out, before, g.stamp)
					}
					fencesBefore := f.raw.parentFences.Load()
					if err := f.raw.attempts.arm(operation, "child", fencesBefore, inject); err != nil {
						t.Fatal(err)
					}
					mutation := f.start(func() error {
						if operation == "mkdir" {
							return os.Mkdir(child, 0700)
						}
						return os.Remove(child)
					})
					waitParentWireJob(t, mutation)
					post, err := f.storage.GetAttr(context.Background(), 1)
					if err != nil {
						t.Fatal(err)
					}
					f.raw.attempts.sealAndCheck(t, before, post, f.raw.parentFences.Load())
					select {
					case <-query.done:
						t.Fatal("old GETATTR finished before the mutation and gate release")
					default:
					}
					postStamp := f.raw.cache.replyStamp()
					if postStamp.active || postStamp.epoch <= g.stamp.epoch {
						t.Fatalf("mutation did not finish its full epoch interval: before=%+v after=%+v", g.stamp, postStamp)
					}
					g.release()
					waitParentWireJob(t, query)
					readsBefore := f.raw.parentGetattrs.Load()
					actual, err := parentWireFstat(f.fd) // no FORCE_SYNC: observe the lease
					if err != nil {
						t.Fatal(err)
					}
					reads := f.raw.parentGetattrs.Load() - readsBefore
					var want gofuse.Attr
					fillAttr(&want, post)
					matches := uint32(actual.Nlink) == want.Nlink && actual.Mtim.Sec == int64(want.Mtime) && actual.Mtim.Nsec == int64(want.Mtimensec) && actual.Ctim.Sec == int64(want.Ctime) && actual.Ctim.Nsec == int64(want.Ctimensec)
					t.Logf("%s suppress=%v oldTTL=%v oldNlink=%d coreNlink=%d observedNlink=%d oldMtime=%d.%09d coreMtime=%d.%09d observedMtime=%d.%09d oldCtime=%d.%09d coreCtime=%d.%09d observedCtime=%d.%09d stamp=%+v→%+v ordinaryGetattrs=%d", operation, suppress, g.out.Timeout(), g.out.Nlink, post.Nlink, actual.Nlink, g.out.Mtime, g.out.Mtimensec, want.Mtime, want.Mtimensec, actual.Mtim.Sec, actual.Mtim.Nsec, g.out.Ctime, g.out.Ctimensec, want.Ctime, want.Ctimensec, actual.Ctim.Sec, actual.Ctim.Nsec, g.stamp, postStamp, reads)
					if suppress {
						// This is a kernel behavior probe, not a requirement that
						// future kernels preserve Linux 6.12's missing parent fence.
						if matches {
							t.Log("negative probe INCONCLUSIVE: kernel independently rejected or repaired the old parent lease")
						} else if uint32(actual.Nlink) == g.out.Nlink && actual.Mtim.Sec == int64(g.out.Mtime) && actual.Mtim.Nsec == int64(g.out.Mtimensec) && actual.Ctim.Sec == int64(g.out.Ctime) && actual.Ctim.Nsec == int64(g.out.Ctimensec) && reads == 0 {
							t.Log("negative probe STALE_LEASE_OBSERVED: old nlink/mtime/ctime cached without another GETATTR")
						} else {
							t.Fatalf("negative probe returned neither current attributes nor the held old lease: stat=%+v core=%+v old=%+v ordinaryGetattrs=%d", actual, post, g.out, reads)
						}
					} else if !matches {
						t.Fatalf("prefence did not reject the old lease: stat=%+v core=%+v ordinaryGetattrs=%d", actual, post, reads)
					}
				}
			})
		}
	}
}
