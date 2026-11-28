package files

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

const readLifecycleInode = 101

type readLifecycleFile struct {
	core.DataFile
	started chan struct{}
	unblock chan struct{}
	start   sync.Once
	release sync.Once
	fail    atomic.Bool
	local   atomic.Int32
	backend atomic.Int32
	final   atomic.Int32
	syncs   atomic.Int32
	flushes atomic.Int32
}

func newReadLifecycleFile() *readLifecycleFile {
	return &readLifecycleFile{started: make(chan struct{}), unblock: make(chan struct{})}
}

func (f *readLifecycleFile) unblockStat()  { f.release.Do(func() { close(f.unblock) }) }
func (f *readLifecycleFile) Inode() uint64 { return readLifecycleInode }

func (f *readLifecycleFile) Stat(ctx context.Context) (meta.Entry, error) {
	f.start.Do(func() { close(f.started) })
	select {
	case <-f.unblock:
		return meta.Entry{Inode: readLifecycleInode, Kind: meta.KindFile, Nlink: 1}, nil
	case <-ctx.Done():
		return meta.Entry{}, ctx.Err()
	}
}

func (f *readLifecycleFile) CloseLocal(context.Context) error {
	f.local.Add(1)
	if f.fail.Load() {
		return syscall.EIO
	}
	return nil
}

func (f *readLifecycleFile) Close(context.Context) error {
	f.backend.Add(1)
	if f.fail.Load() {
		return syscall.EIO
	}
	return nil
}

func (f *readLifecycleFile) Release(context.Context) syscall.Errno {
	f.final.Add(1)
	if f.fail.Load() {
		return syscall.EIO
	}
	return 0
}

func (f *readLifecycleFile) Sync(context.Context, bool) error    { f.syncs.Add(1); return nil }
func (f *readLifecycleFile) Flush(context.Context) syscall.Errno { f.flushes.Add(1); return 0 }

type readLifecycleFS struct {
	core.Access
	unlinks        atomic.Int32
	removed        atomic.Bool
	lookupStarted  chan struct{}
	lookupProceed  chan struct{}
	getattrStarted chan struct{}
	getattrProceed chan struct{}
	getattrStart   sync.Once
	unlinkStarted  chan struct{}
	unlinkProceed  chan struct{}
	unlinkStart    sync.Once
}

func (f *readLifecycleFS) Lookup(ctx context.Context, _ uint64, _ string) (meta.Entry, error) {
	if f.lookupStarted != nil {
		close(f.lookupStarted)
		select {
		case <-f.lookupProceed:
		case <-ctx.Done():
			return meta.Entry{}, ctx.Err()
		}
	}
	if f.removed.Load() {
		return meta.Entry{}, meta.ErrNotFound
	}
	return meta.Entry{Inode: readLifecycleInode, Kind: meta.KindFile, Nlink: 1}, nil
}

func (f *readLifecycleFS) Unlink(ctx context.Context, _ uint64, _ string, _ meta.UnlinkKind) error {
	f.unlinks.Add(1)
	if f.unlinkStarted != nil {
		f.unlinkStart.Do(func() { close(f.unlinkStarted) })
		select {
		case <-f.unlinkProceed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	f.removed.Store(true)
	return nil
}

func (f *readLifecycleFS) GetAttr(ctx context.Context, inode uint64) (meta.Entry, error) {
	if f.getattrStarted != nil {
		f.getattrStart.Do(func() { close(f.getattrStarted) })
		select {
		case <-f.getattrProceed:
		case <-ctx.Done():
			return meta.Entry{}, ctx.Err()
		}
	}
	if f.removed.Load() {
		return meta.Entry{}, meta.ErrNotFound
	}
	return meta.Entry{Inode: inode, Kind: meta.KindFile, Nlink: 1}, nil
}

// The zero-ref shared file is the destination, not the source. This makes the
// replacement go through the same final CloseLocal path as a real last link.
type readLifecycleRenameFS struct {
	core.Access
	replaced atomic.Bool
	renames  atomic.Int32
}

const readLifecycleSourceInode = readLifecycleInode + 1

func (f *readLifecycleRenameFS) Lookup(_ context.Context, parent uint64, name string) (meta.Entry, error) {
	if parent != 1 {
		return meta.Entry{}, syscall.EINVAL
	}
	switch name {
	case "source":
		if f.replaced.Load() {
			return meta.Entry{}, meta.ErrNotFound
		}
		return meta.Entry{Inode: readLifecycleSourceInode, Kind: meta.KindFile, Nlink: 1}, nil
	case "target":
		inode := uint64(readLifecycleInode)
		if f.replaced.Load() {
			inode = readLifecycleSourceInode
		}
		return meta.Entry{Inode: inode, Kind: meta.KindFile, Nlink: 1}, nil
	default:
		return meta.Entry{}, meta.ErrNotFound
	}
}

func (f *readLifecycleRenameFS) Rename(_ context.Context, inode, parent uint64, name string) error {
	if inode != readLifecycleSourceInode || parent != 1 || name != "target" {
		return syscall.EINVAL
	}
	f.renames.Add(1)
	f.replaced.Store(true)
	return nil
}

func (f *readLifecycleRenameFS) RenameEntryFlags(_ context.Context, parent uint64, name string, newParent uint64, newName string, flags meta.RenameFlags) error {
	if parent != 1 || name != "source" || newParent != 1 || newName != "target" || flags != 0 {
		return syscall.EINVAL
	}
	f.renames.Add(1)
	f.replaced.Store(true)
	return nil
}

type readLifecycleReference struct {
	started chan struct{}
	proceed chan struct{}
}

func (r *readLifecycleReference) Close(ctx context.Context) error {
	close(r.started)
	select {
	case <-r.proceed:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type readLifecycleResult struct {
	reply reply
	err   error
}

func readLifecycleCall(ctx context.Context, s *Server, method string, q request) readLifecycleResult {
	raw, err := json.Marshal(q)
	if err != nil {
		return readLifecycleResult{err: err}
	}
	v, err := s.handle(ctx, cluster.Principal{ID: "writer", Roles: []string{"client"}}, method, raw)
	if err != nil {
		return readLifecycleResult{err: err}
	}
	r, ok := v.(reply)
	if !ok {
		return readLifecycleResult{err: fmt.Errorf("unexpected reply type %T", v)}
	}
	return readLifecycleResult{reply: r}
}

func newReadLifecycleServer(f *readLifecycleFile, fs core.Access, withHandle bool) (*Server, *sharedFile) {
	s := &Server{
		cfg:      ServerConfig{FileSystem: fs, MaxHandles: 8},
		files:    make(map[uint64]*sharedFile),
		handles:  make(map[string]remoteHandle),
		sessions: make(map[string]session),
	}
	s.touchSession("session", "writer")
	shared := &sharedFile{file: f}
	if withHandle {
		shared.refs = 1
		s.handles["handle"] = remoteHandle{file: shared, principal: "writer", session: "session"}
	}
	s.files[readLifecycleInode] = shared
	return s, shared
}

func readLifecycleAwaitResult(t *testing.T, ch <-chan readLifecycleResult) readLifecycleResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(3 * time.Second):
		t.Fatal("operation did not finish")
		return readLifecycleResult{}
	}
}

func readLifecycleAwaitStart(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("Stat did not start")
	}
}

// readLifecycleAwaitAdmission observes either a changed session touch or a
// closing marker. Both mean the lifecycle path has passed session admission;
// the close path may then wait for f.mu without holding the state lock.
func readLifecycleAwaitAdmission(t *testing.T, s *Server) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		v := s.sessions["session"]
		admitted := v.closing || !v.touched.IsZero()
		s.mu.Unlock()
		if admitted {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("lifecycle operation did not reach session admission")
}

func readLifecycleClearTouch(s *Server) {
	s.mu.Lock()
	v := s.sessions["session"]
	v.touched = time.Time{}
	s.sessions["session"] = v
	s.mu.Unlock()
}

func readLifecycleAwaitTouch(t *testing.T, s *Server) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		touched := !s.sessions["session"].touched.IsZero()
		s.mu.Unlock()
		if touched {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("read did not reach session admission")
}

func TestReadLifecycleLastHandleClose(t *testing.T) {
	for _, method := range []string{"file.stat", "getattr"} {
		for _, closeMethod := range []string{"session.close", "file.close_local", "file.close", "file.release"} {
			for _, fail := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/fail=%t", method, closeMethod, fail), func(t *testing.T) {
					f := newReadLifecycleFile()
					t.Cleanup(f.unblockStat)
					f.fail.Store(fail)
					s, shared := newReadLifecycleServer(f, &readLifecycleFS{}, true)
					q := request{Session: "session", Handle: "handle", Inode: readLifecycleInode}
					readDone := make(chan readLifecycleResult, 1)
					go func() { readDone <- readLifecycleCall(context.Background(), s, method, q) }()
					readLifecycleAwaitStart(t, f.started)

					readLifecycleClearTouch(s)
					closeDone := make(chan readLifecycleResult, 1)
					go func() { closeDone <- readLifecycleCall(context.Background(), s, closeMethod, q) }()
					readLifecycleAwaitAdmission(t, s)
					f.unblockStat()
					read := readLifecycleAwaitResult(t, readDone)
					closed := readLifecycleAwaitResult(t, closeDone)
					if read.err != nil || read.reply.err() != nil || read.reply.Entry.Inode != readLifecycleInode {
						t.Fatalf("read failed: %+v", read)
					}
					if closed.err != nil {
						t.Fatalf("close RPC: %v", closed.err)
					}
					if fail {
						if !errors.Is(closed.reply.err(), syscall.EIO) {
							t.Fatalf("last close lost the injected error: %+v", closed.reply)
						}
						s.mu.Lock()
						retained := s.files[readLifecycleInode] == shared && shared.refs == 1 && s.handles["handle"].file == shared
						_, sessionRetained := s.sessions["session"]
						s.mu.Unlock()
						if !retained || !sessionRetained {
							t.Fatalf("failed close lost retry owner: file/handle=%t session=%t", retained, sessionRetained)
						}
						f.fail.Store(false)
						closed = readLifecycleCall(context.Background(), s, closeMethod, q)
					}
					if closed.err != nil || closed.reply.err() != nil {
						t.Fatalf("final close failed: %+v", closed)
					}
					want := int32(1)
					if fail {
						want++
					}
					local, backend, final := int32(0), int32(0), int32(0)
					switch closeMethod {
					case "session.close", "file.close_local":
						local = want
					case "file.close":
						backend = want
					case "file.release":
						final = want
					}
					if f.local.Load() != local || f.backend.Load() != backend || f.final.Load() != final || f.syncs.Load() != 0 || f.flushes.Load() != 0 {
						t.Fatalf("wrong final boundary: local=%d backend=%d release=%d sync=%d flush=%d", f.local.Load(), f.backend.Load(), f.final.Load(), f.syncs.Load(), f.flushes.Load())
					}
					s.mu.Lock()
					_, filePresent := s.files[readLifecycleInode]
					_, handlePresent := s.handles["handle"]
					_, sessionPresent := s.sessions["session"]
					refs := shared.refs
					s.mu.Unlock()
					if filePresent || handlePresent || refs != 0 || closeMethod == "session.close" && sessionPresent {
						t.Fatalf("successful close retained owner: file=%t handle=%t session=%t refs=%d", filePresent, handlePresent, sessionPresent, refs)
					}
				})
			}
		}
	}
}

func TestReadLifecycleZeroRefUnlink(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("fail=%t", fail), func(t *testing.T) {
			f := newReadLifecycleFile()
			t.Cleanup(f.unblockStat)
			f.fail.Store(fail)
			fs := &readLifecycleFS{}
			s, shared := newReadLifecycleServer(f, fs, false)
			readDone := make(chan readLifecycleResult, 1)
			go func() {
				readDone <- readLifecycleCall(context.Background(), s, "getattr", request{Session: "session", Inode: readLifecycleInode})
			}()
			readLifecycleAwaitStart(t, f.started)
			unlinkDone := make(chan readLifecycleResult, 1)
			q := request{Session: "session", Parent: 1, Name: "name", UnlinkKind: meta.UnlinkNonDirectory}
			go func() { unlinkDone <- readLifecycleCall(context.Background(), s, "unlink", q) }()
			// The old implementation may finish unlink before we observe s.mu;
			// keep Stat blocked in either case and preserve the early result.
			var early *readLifecycleResult
			observed := false
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				select {
				case result := <-unlinkDone:
					early = &result
				default:
				}
				if early != nil {
					observed = true
					break
				}
				if !s.mu.TryLock() {
					observed = true
					break
				}
				// The lock-free boundary releases Server.mu before it waits for
				// f.mu, so the short admission may already be over while the
				// idle close waits for the pinned read. The retiring marker is
				// the observable proof that unlink reached the state path.
				if s.files[readLifecycleInode] == shared && shared.retiring {
					observed = true
				}
				s.mu.Unlock()
				if observed {
					break
				}
				runtime.Gosched()
			}
			if !observed {
				t.Fatal("unlink did not reach the state lock")
			}
			f.unblockStat()
			read := readLifecycleAwaitResult(t, readDone)
			var unlinked readLifecycleResult
			if early != nil {
				unlinked = *early
			} else {
				unlinked = readLifecycleAwaitResult(t, unlinkDone)
			}
			if read.err != nil || read.reply.err() != nil || unlinked.err != nil {
				t.Fatalf("read or unlink RPC failed: read=%+v unlink=%+v", read, unlinked)
			}
			if fail {
				if !errors.Is(unlinked.reply.err(), syscall.EIO) || fs.unlinks.Load() != 0 {
					t.Fatalf("failed CloseLocal must prevent unlink: result=%+v unlinks=%d", unlinked.reply, fs.unlinks.Load())
				}
				s.mu.Lock()
				retained := s.files[readLifecycleInode] == shared && shared.refs == 0
				s.mu.Unlock()
				if !retained {
					t.Fatal("failed unlink lost the retained zero-ref file")
				}
				f.fail.Store(false)
				unlinked = readLifecycleCall(context.Background(), s, "unlink", q)
			}
			if unlinked.err != nil || unlinked.reply.err() != nil {
				t.Fatalf("unlink retry: %+v", unlinked)
			}
			wantClose := int32(1)
			if fail {
				wantClose++
			}
			s.mu.Lock()
			_, retained := s.files[readLifecycleInode]
			s.mu.Unlock()
			if retained || f.local.Load() != wantClose || fs.unlinks.Load() != 1 {
				t.Fatalf("wrong unlink lifecycle: retained=%t CloseLocal=%d unlinks=%d", retained, f.local.Load(), fs.unlinks.Load())
			}
		})
	}
}

func TestReadLifecycleZeroRefRenameReplacement(t *testing.T) {
	for _, method := range []string{"rename", "rename_entry"} {
		for _, fail := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/fail=%t", method, fail), func(t *testing.T) {
				f := newReadLifecycleFile()
				t.Cleanup(f.unblockStat)
				f.fail.Store(fail)
				fs := &readLifecycleRenameFS{}
				s, shared := newReadLifecycleServer(f, fs, false)
				readDone := make(chan readLifecycleResult, 1)
				go func() {
					readDone <- readLifecycleCall(context.Background(), s, "getattr", request{Session: "session", Inode: readLifecycleInode})
				}()
				readLifecycleAwaitStart(t, f.started)
				q := request{Session: "session", Inode: readLifecycleSourceInode, Parent: 1, Name: "target"}
				if method == "rename_entry" {
					q = request{Session: "session", Parent: 1, Name: "source", NewParent: 1, NewName: "target"}
				}
				renameDone := make(chan readLifecycleResult, 1)
				go func() { renameDone <- readLifecycleCall(context.Background(), s, method, q) }()

				// The old implementation can publish immediately while Stat still
				// holds its temporary ref. Capture either its premature result or
				// the fixed implementation waiting on the state/file lock.
				var early *readLifecycleResult
				observed := false
				deadline := time.Now().Add(3 * time.Second)
				for time.Now().Before(deadline) {
					select {
					case result := <-renameDone:
						early = &result
					default:
					}
					if early != nil {
						observed = true
						break
					}
					if !s.mu.TryLock() {
						observed = true
						break
					}
					// The lock-free boundary releases Server.mu before it waits for
					// the destination f.mu, so the short admission may already be
					// over while the idle close waits for the pinned read. The
					// retiring marker is the observable proof that the rename
					// reached the state path.
					if s.files[readLifecycleInode] == shared && shared.retiring {
						observed = true
					}
					s.mu.Unlock()
					if observed {
						break
					}
					runtime.Gosched()
				}
				if !observed {
					t.Fatal("rename did not reach the state lock")
				}
				f.unblockStat()
				read := readLifecycleAwaitResult(t, readDone)
				var renamed readLifecycleResult
				if early != nil {
					renamed = *early
				} else {
					renamed = readLifecycleAwaitResult(t, renameDone)
				}
				if read.err != nil || read.reply.err() != nil || read.reply.Entry.Inode != readLifecycleInode || renamed.err != nil {
					t.Fatalf("read or rename RPC failed: read=%+v rename=%+v", read, renamed)
				}
				if fail {
					if !errors.Is(renamed.reply.err(), syscall.EIO) || fs.renames.Load() != 0 {
						t.Fatalf("failed CloseLocal must prevent replacement: result=%+v renames=%d", renamed.reply, fs.renames.Load())
					}
					s.mu.Lock()
					retained := s.files[readLifecycleInode] == shared && shared.refs == 0
					s.mu.Unlock()
					oldTarget, err := fs.Lookup(context.Background(), 1, "target")
					if !retained || err != nil || oldTarget.Inode != readLifecycleInode {
						t.Fatalf("failed replacement lost old target: retained=%t entry=%+v err=%v", retained, oldTarget, err)
					}
					f.fail.Store(false)
					renamed = readLifecycleCall(context.Background(), s, method, q)
				}
				if renamed.err != nil || renamed.reply.err() != nil {
					t.Fatalf("rename retry: %+v", renamed)
				}
				wantClose := int32(1)
				if fail {
					wantClose++
				}
				s.mu.Lock()
				_, retained := s.files[readLifecycleInode]
				s.mu.Unlock()
				newTarget, err := fs.Lookup(context.Background(), 1, "target")
				_, sourceErr := fs.Lookup(context.Background(), 1, "source")
				if retained || f.local.Load() != wantClose || fs.renames.Load() != 1 || err != nil || newTarget.Inode != readLifecycleSourceInode || !errors.Is(sourceErr, meta.ErrNotFound) {
					t.Fatalf("wrong replacement lifecycle: retained=%t CloseLocal=%d renames=%d target=%+v targetErr=%v sourceErr=%v", retained, f.local.Load(), fs.renames.Load(), newTarget, err, sourceErr)
				}
			})
		}
	}
}

func TestReadLifecycleWaitCancellationAndOtherInode(t *testing.T) {
	for _, method := range []string{"file.stat", "getattr"} {
		t.Run(method, func(t *testing.T) {
			f := newReadLifecycleFile()
			t.Cleanup(f.unblockStat)
			s, shared := newReadLifecycleServer(f, &readLifecycleFS{}, true)
			shared.mu.Lock()
			defer shared.mu.Unlock()
			readLifecycleClearTouch(s)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			readDone := make(chan readLifecycleResult, 1)
			q := request{Session: "session", Handle: "handle", Inode: readLifecycleInode}
			go func() { readDone <- readLifecycleCall(ctx, s, method, q) }()
			readLifecycleAwaitTouch(t, s)

			otherDone := make(chan readLifecycleResult, 1)
			go func() {
				otherDone <- readLifecycleCall(context.Background(), s, "getattr", request{Session: "other", Inode: readLifecycleInode + 1})
			}()
			other := readLifecycleAwaitResult(t, otherDone)
			if other.err != nil || other.reply.err() != nil || other.reply.Entry.Inode != readLifecycleInode+1 {
				t.Fatalf("unrelated inode stalled or failed: %+v", other)
			}
			cancel()
			read := readLifecycleAwaitResult(t, readDone)
			if !errors.Is(read.err, context.Canceled) {
				t.Fatalf("waiting read ignored cancellation: %+v", read)
			}
		})
	}
}

func TestReadLifecycleWaitCancellationOnStateLock(t *testing.T) {
	for _, method := range []string{"file.stat", "getattr"} {
		t.Run(method, func(t *testing.T) {
			f := newReadLifecycleFile()
			s, _ := newReadLifecycleServer(f, &readLifecycleFS{}, true)
			s.mu.Lock()
			defer s.mu.Unlock()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
			defer cancel()
			q := request{Session: "session", Handle: "handle", Inode: readLifecycleInode}
			done := make(chan readLifecycleResult, 1)
			go func() { done <- readLifecycleCall(ctx, s, method, q) }()
			result := readLifecycleAwaitResult(t, done)
			if !errors.Is(result.err, context.DeadlineExceeded) {
				t.Fatalf("state-lock wait ignored deadline: %+v", result)
			}
		})
	}
}

func TestReadLifecycleMissingHandleSessionNotRecreated(t *testing.T) {
	f := newReadLifecycleFile()
	s, _ := newReadLifecycleServer(f, &readLifecycleFS{}, true)
	result := readLifecycleCall(context.Background(), s, "file.stat", request{Session: "missing", Handle: "handle"})
	if result.err != nil || !errors.Is(result.reply.err(), syscall.EBADF) {
		t.Fatalf("invalid handle/session: %+v", result)
	}
	s.mu.Lock()
	_, created := s.sessions["missing"]
	s.mu.Unlock()
	if created {
		t.Fatal("invalid file.stat created a session")
	}
}

func TestReadLifecycleNonfinalHandleStillSyncs(t *testing.T) {
	f := newReadLifecycleFile()
	t.Cleanup(f.unblockStat)
	s, shared := newReadLifecycleServer(f, &readLifecycleFS{}, true)
	s.mu.Lock()
	s.touchSession("other", "writer")
	s.handles["other-handle"] = remoteHandle{file: shared, principal: "writer", session: "other"}
	shared.refs++
	s.mu.Unlock()
	q := request{Session: "session", Handle: "handle", Inode: readLifecycleInode}
	readDone := make(chan readLifecycleResult, 1)
	go func() { readDone <- readLifecycleCall(context.Background(), s, "file.stat", q) }()
	readLifecycleAwaitStart(t, f.started)
	readLifecycleClearTouch(s)
	closeDone := make(chan readLifecycleResult, 1)
	go func() { closeDone <- readLifecycleCall(context.Background(), s, "file.close_local", q) }()
	readLifecycleAwaitAdmission(t, s)
	f.unblockStat()
	read, first := readLifecycleAwaitResult(t, readDone), readLifecycleAwaitResult(t, closeDone)
	if read.err != nil || read.reply.err() != nil || first.err != nil || first.reply.err() != nil {
		t.Fatalf("read or nonfinal close failed: read=%+v close=%+v", read, first)
	}
	s.mu.Lock()
	retained := s.files[readLifecycleInode] == shared && shared.refs == 1 && s.handles["other-handle"].file == shared
	s.mu.Unlock()
	if !retained || f.syncs.Load() != 1 || f.local.Load() != 0 {
		t.Fatalf("nonfinal close changed peer owner: retained=%t sync=%d CloseLocal=%d", retained, f.syncs.Load(), f.local.Load())
	}
	last := readLifecycleCall(context.Background(), s, "file.close_local", request{Session: "other", Handle: "other-handle"})
	if last.err != nil || last.reply.err() != nil || f.local.Load() != 1 {
		t.Fatalf("peer final close: %+v, CloseLocal=%d", last, f.local.Load())
	}
}

func TestReadLifecycleWaitingSessionClose(t *testing.T) {
	for _, method := range []string{"file.stat", "getattr"} {
		for _, fail := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/fail=%t", method, fail), func(t *testing.T) {
				f := newReadLifecycleFile()
				f.unblockStat()
				f.fail.Store(fail)
				s, shared := newReadLifecycleServer(f, &readLifecycleFS{}, true)
				ref := &readLifecycleReference{started: make(chan struct{}), proceed: make(chan struct{})}
				s.references = map[string]remoteReference{"reference": {reference: ref, principal: "writer", session: "session"}}
				var releaseRef sync.Once
				t.Cleanup(func() { releaseRef.Do(func() { close(ref.proceed) }) })
				shared.mu.Lock()
				locked := true
				defer func() {
					if locked {
						shared.mu.Unlock()
					}
				}()
				readLifecycleClearTouch(s)
				q := request{Session: "session", Handle: "handle", Inode: readLifecycleInode}
				readDone := make(chan readLifecycleResult, 1)
				go func() { readDone <- readLifecycleCall(context.Background(), s, method, q) }()
				readLifecycleAwaitTouch(t, s)
				closeDone := make(chan readLifecycleResult, 1)
				go func() { closeDone <- readLifecycleCall(context.Background(), s, "session.close", q) }()
				readLifecycleAwaitStart(t, ref.started)
				shared.mu.Unlock()
				locked = false
				releaseRef.Do(func() { close(ref.proceed) })
				closed := readLifecycleAwaitResult(t, closeDone)
				read := readLifecycleAwaitResult(t, readDone)
				if closed.err != nil || fail && !errors.Is(closed.reply.err(), syscall.EIO) || !fail && closed.reply.err() != nil {
					t.Fatalf("unexpected close result: %+v", closed)
				}
				if read.err != nil || !errors.Is(read.reply.err(), syscall.EBADF) {
					t.Fatalf("waiting read survived session revocation: %+v", read)
				}
				select {
				case <-f.started:
					t.Fatal("revoked waiter reached the data file")
				default:
				}
				s.mu.Lock()
				_, sessionPresent := s.sessions["session"]
				_, handlePresent := s.handles["handle"]
				s.mu.Unlock()
				if sessionPresent != fail || handlePresent != fail {
					t.Fatalf("wrong post-close ownership: session=%t handle=%t fail=%t", sessionPresent, handlePresent, fail)
				}
				if fail {
					f.fail.Store(false)
					retry := readLifecycleCall(context.Background(), s, "session.close", q)
					if retry.err != nil || retry.reply.err() != nil {
						t.Fatalf("close retry: %+v", retry)
					}
				}
				wantCalls := int32(1)
				if fail {
					wantCalls++
				}
				if f.local.Load() != wantCalls {
					t.Fatalf("CloseLocal calls=%d want=%d", f.local.Load(), wantCalls)
				}
			})
		}
	}
}

func TestReadLifecycleWaitingGetattrRechecksUnlink(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	f := newReadLifecycleFile()
	f.unblockStat()
	fs := &readLifecycleFS{lookupStarted: make(chan struct{}), lookupProceed: make(chan struct{}),
		getattrStarted: make(chan struct{}), getattrProceed: make(chan struct{})}
	var releaseLookup, releaseGetattr sync.Once
	var workers sync.WaitGroup
	s, shared := newReadLifecycleServer(f, fs, false)
	shared.mu.Lock()
	locked := true
	t.Cleanup(func() {
		releaseLookup.Do(func() { close(fs.lookupProceed) })
		releaseGetattr.Do(func() { close(fs.getattrProceed) })
		if locked {
			shared.mu.Unlock()
		}
		cancel()
		workers.Wait()
	})
	readLifecycleClearTouch(s)
	readDone := make(chan readLifecycleResult, 1)
	workers.Add(1)
	go func() {
		defer workers.Done()
		readDone <- readLifecycleCall(ctx, s, "getattr", request{Session: "session", Inode: readLifecycleInode})
	}()
	readLifecycleAwaitTouch(t, s)
	unlinkDone := make(chan readLifecycleResult, 1)
	workers.Add(1)
	go func() {
		defer workers.Done()
		unlinkDone <- readLifecycleCall(ctx, s, "unlink", request{Session: "session", Parent: 1, Name: "name", UnlinkKind: meta.UnlinkNonDirectory})
	}()
	readLifecycleAwaitStart(t, fs.lookupStarted)
	shared.mu.Unlock()
	locked = false
	releaseLookup.Do(func() { close(fs.lookupProceed) })
	// Observe the namespace fallback, then order its read after actual deletion.
	readLifecycleAwaitStart(t, fs.getattrStarted)
	select {
	case <-f.started:
		t.Fatal("retiring getattr reached DataFile.Stat")
	default:
	}
	unlinked := readLifecycleAwaitResult(t, unlinkDone)
	if unlinked.err != nil || unlinked.reply.err() != nil || f.local.Load() != 1 || fs.unlinks.Load() != 1 {
		t.Fatalf("unlink did not close before removing: result=%+v CloseLocal=%d unlinks=%d", unlinked, f.local.Load(), fs.unlinks.Load())
	}
	if !fs.removed.Load() {
		t.Fatal("namespace fallback released before unlink committed")
	}
	releaseGetattr.Do(func() { close(fs.getattrProceed) })
	read := readLifecycleAwaitResult(t, readDone)
	workers.Wait()
	if read.err != nil || !errors.Is(read.reply.err(), syscall.ENOENT) {
		t.Fatalf("waiting getattr used an unlinked shared file: %+v", read)
	}
	select {
	case <-f.started:
		t.Fatal("post-unlink getattr reached DataFile.Stat")
	default:
	}
}

func TestReadLifecycleGetattrOverlapsUncommittedUnlink(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	f := newReadLifecycleFile()
	f.unblockStat()
	fs := &readLifecycleFS{unlinkStarted: make(chan struct{}), unlinkProceed: make(chan struct{})}
	s, _ := newReadLifecycleServer(f, fs, false)
	var releaseUnlink sync.Once
	var workers sync.WaitGroup
	t.Cleanup(func() { releaseUnlink.Do(func() { close(fs.unlinkProceed) }); cancel(); workers.Wait() })
	unlinkDone := make(chan readLifecycleResult, 1)
	workers.Add(1)
	go func() {
		defer workers.Done()
		unlinkDone <- readLifecycleCall(ctx, s, "unlink", request{Session: "session", Parent: 1, Name: "name", UnlinkKind: meta.UnlinkNonDirectory})
	}()
	readLifecycleAwaitStart(t, fs.unlinkStarted)
	if fs.removed.Load() || f.local.Load() != 1 {
		t.Fatal("unlink pause did not follow close and precede deletion")
	}
	q := request{Session: "session", Inode: readLifecycleInode}
	read := readLifecycleCall(ctx, s, "getattr", q)
	if read.err != nil || read.reply.err() != nil || read.reply.Entry.Inode != readLifecycleInode {
		t.Fatalf("overlapping namespace read could not linearize before unlink: %+v", read)
	}
	select {
	case <-f.started:
		t.Fatal("pre-unlink getattr reached closed DataFile.Stat")
	default:
	}
	releaseUnlink.Do(func() { close(fs.unlinkProceed) })
	unlinked := readLifecycleAwaitResult(t, unlinkDone)
	workers.Wait()
	if unlinked.err != nil || unlinked.reply.err() != nil || fs.unlinks.Load() != 1 || !fs.removed.Load() {
		t.Fatalf("paused unlink did not commit: %+v", unlinked)
	}
	read = readLifecycleCall(ctx, s, "getattr", q)
	if read.err != nil || !errors.Is(read.reply.err(), syscall.ENOENT) {
		t.Fatalf("post-unlink namespace read: %+v", read)
	}
	select {
	case <-f.started:
		t.Fatal("post-unlink getattr reached closed DataFile.Stat")
	default:
	}
}
