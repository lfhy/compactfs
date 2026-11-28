package core

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/quota"
)

// notifyUpdateEngine signals after a selected metadata Update has committed.
// The signal fires before Namespace.Modify releases its own mutation lock, so
// the test can launch a topology mutation and then let CreateFile proceed to
// the first-handle publication gate. Holding fs.openMu at that gate removes the
// namespace mutation lock as an accidental substitute for topologyMu.
type notifyUpdateEngine struct {
	meta.Engine
	mu          sync.Mutex
	seen        int
	target      int
	reached     chan struct{}
	gateStarted chan struct{}
	gateRelease chan struct{}
}

func (e *notifyUpdateEngine) armAfter(offset int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.target = e.seen + offset
	e.reached = make(chan struct{})
}

func (e *notifyUpdateEngine) Update(ctx context.Context, fn func(meta.Tx) error) error {
	e.mu.Lock()
	started, release := e.gateStarted, e.gateRelease
	e.gateStarted, e.gateRelease = nil, nil
	e.mu.Unlock()
	if started != nil {
		close(started)
		<-release
	}
	err := e.Engine.Update(ctx, fn)
	e.mu.Lock()
	e.seen++
	reached := e.reached
	notify := e.seen == e.target && reached != nil
	e.mu.Unlock()
	if notify {
		close(reached)
	}
	return err
}

func (e *notifyUpdateEngine) updates() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.seen
}

func newTopologyCreateFixture(t *testing.T) (*FileSystem, *notifyUpdateEngine) {
	t.Helper()
	engine := &notifyUpdateEngine{Engine: meta.NewMemoryEngine()}
	namespace, err := meta.OpenNamespace(context.Background(), engine)
	if err != nil {
		t.Fatal(err)
	}
	storage, err := New(Config{
		Namespace: namespace,
		Chunks:    &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}},
		ChunkSize: 1024, Workers: 1, WriteQueue: 2, Read: &ReadConfig{Workers: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := storage.Close(); err != nil {
			t.Error(err)
		}
		if err := engine.Close(); err != nil {
			t.Error(err)
		}
	})
	return storage, engine
}

type createResult struct {
	file *File
	err  error
}

// TestCreateFilePublishesHandleBeforeTopologyMutation proves that a dentry
// committed by CreateFile cannot be renamed, renamed over, unlinked or removed
// in the gap before its first handle is visible. The test holds fs.openMu to
// stop CreateFile at handle registration, after the single create transaction
// has committed. A topology writer must still block on topologyMu, then
// observe the first handle after publication.
func TestCreateFilePublishesHandleBeforeTopologyMutation(t *testing.T) {
	tests := []struct {
		name    string
		prepare func(context.Context, *FileSystem) error
		mutate  func(context.Context, *FileSystem, uint64) error
		check   func(*testing.T, *FileSystem, uint64)
	}{
		{
			name: "rename",
			mutate: func(ctx context.Context, fs *FileSystem, _ uint64) error {
				return fs.RenameEntry(ctx, 1, "created", 1, "renamed")
			},
			check: func(t *testing.T, fs *FileSystem, inode uint64) {
				entry, err := fs.Lookup(context.Background(), 1, "renamed")
				if err != nil || entry.Inode != inode {
					t.Fatalf("renamed entry = %+v, %v", entry, err)
				}
				if _, err := fs.Lookup(context.Background(), 1, "created"); !errors.Is(err, meta.ErrNotFound) {
					t.Fatalf("old name after rename: %v", err)
				}
			},
		},
		{
			name: "rename-over",
			prepare: func(ctx context.Context, fs *FileSystem) error {
				_, err := fs.namespace.Create(ctx, 1, "replacement", meta.KindFile, 0o600, 0, 0)
				return err
			},
			mutate: func(ctx context.Context, fs *FileSystem, _ uint64) error {
				return fs.RenameEntry(ctx, 1, "replacement", 1, "created")
			},
			check: func(t *testing.T, fs *FileSystem, inode uint64) {
				entry, err := fs.Lookup(context.Background(), 1, "created")
				if err != nil {
					t.Fatalf("renamed-over entry: %v", err)
				}
				if entry.Inode == inode {
					t.Fatalf("create name still references original inode %d", inode)
				}
			},
		},
		{
			name: "unlink",
			mutate: func(ctx context.Context, fs *FileSystem, _ uint64) error {
				return fs.Unlink(ctx, 1, "created", meta.UnlinkAny)
			},
			check: func(t *testing.T, fs *FileSystem, _ uint64) {
				if _, err := fs.Lookup(context.Background(), 1, "created"); !errors.Is(err, meta.ErrNotFound) {
					t.Fatalf("unlinked name remains: %v", err)
				}
			},
		},
		{
			name: "remove-inode",
			mutate: func(ctx context.Context, fs *FileSystem, inode uint64) error {
				return fs.Remove(ctx, inode)
			},
			check: func(t *testing.T, fs *FileSystem, _ uint64) {
				if _, err := fs.Lookup(context.Background(), 1, "created"); !errors.Is(err, meta.ErrNotFound) {
					t.Fatalf("removed inode name remains: %v", err)
				}
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fs, engine := newTopologyCreateFixture(t)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if test.prepare != nil {
				if err := test.prepare(ctx, fs); err != nil {
					t.Fatal(err)
				}
			}
			engine.armAfter(1) // The single create transaction publishes dentry, inode and size.
			fs.openMu.Lock()
			openMuHeld := true
			defer func() {
				if openMuHeld {
					fs.openMu.Unlock()
				}
			}()

			created := make(chan createResult, 1)
			go func() {
				file, err := fs.CreateFile(ctx, 1, "created", 0)
				created <- createResult{file, err}
			}()
			select {
			case <-engine.reached:
			case result := <-created:
				t.Fatalf("create returned before the handle gate: %v", result.err)
			case <-ctx.Done():
				t.Fatal("create did not commit its metadata")
			}

			// The engine signal precedes Namespace's RAM publication. Join that
			// publication while openMu still holds CreateFile at handle registration.
			var entry meta.Entry
			err := fs.namespace.ViewPublished(ctx, func() error {
				var err error
				entry, err = fs.Lookup(ctx, 1, "created")
				return err
			})
			if err != nil {
				t.Fatalf("committed dentry is not visible: %v", err)
			}
			mutated := make(chan error, 1)
			go func() { mutated <- test.mutate(ctx, fs, entry.Inode) }()
			select {
			case err := <-mutated:
				t.Fatalf("topology mutation completed before create handle publish: %v", err)
			case <-time.After(250 * time.Millisecond):
			}

			fs.openMu.Unlock()
			openMuHeld = false
			var result createResult
			select {
			case result = <-created:
			case <-ctx.Done():
				t.Fatal("create did not return after opening its handle gate")
			}
			if result.err != nil {
				t.Fatalf("create: %v", result.err)
			}
			if result.file.Inode() != entry.Inode {
				t.Fatalf("created inode = %d, want %d", result.file.Inode(), entry.Inode)
			}
			if err := <-mutated; err != nil {
				t.Fatalf("topology mutation: %v", err)
			}
			test.check(t, fs, entry.Inode)
			stat, err := result.file.Stat(ctx)
			if err != nil || stat.Inode != entry.Inode {
				t.Fatalf("created handle after topology mutation: %+v, %v", stat, err)
			}
			if err := result.file.Close(ctx); err != nil {
				t.Fatalf("close created file: %v", err)
			}
		})
	}
}

// TestCreateFileCommitsRequestedSizeAtomically locks in the one-transaction
// create path. A second size Modify would double the durable metadata rounds
// for every CreateData and is visible here as an extra engine Update.
func TestCreateFileCommitsRequestedSizeAtomically(t *testing.T) {
	ctx := context.Background()
	fs, engine := newTopologyCreateFixture(t)
	before := engine.updates()
	file, err := fs.CreateFile(ctx, 1, "sized", 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := file.Close(ctx); err != nil {
			t.Errorf("close sized file: %v", err)
		}
	}()
	if got := engine.updates() - before; got != 1 {
		t.Fatalf("CreateFile metadata updates = %d, want 1", got)
	}
	entry, err := fs.namespace.Get(file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	if entry.Size != 4096 || len(entry.Chunks) != 0 {
		t.Fatalf("created entry = size %d chunks %d, want sparse size 4096", entry.Size, len(entry.Chunks))
	}
	stat, err := file.Stat(ctx)
	if err != nil || stat.Size != 4096 {
		t.Fatalf("created handle stat = %+v, %v", stat, err)
	}
	buf := make([]byte, 32)
	if n, err := file.ReadAt(ctx, buf, 4096-32); err != nil || n != len(buf) {
		t.Fatalf("read sparse tail = %d, %v", n, err)
	}
	for _, b := range buf {
		if b != 0 {
			t.Fatalf("sparse tail is not zero-filled: %q", buf)
		}
	}
}

func TestCreateFileQuotaRejectionPublishesNothing(t *testing.T) {
	ctx := context.Background()
	filesystem := fileFixture(t, false)
	if err := filesystem.quota.SetLimit(4096); err != nil {
		t.Fatal(err)
	}
	first, err := filesystem.CreateFile(ctx, 1, "first", 4096)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.CloseLocal(ctx); err != nil {
		t.Fatal(err)
	}
	if got := filesystem.quota.UsageBytes(); got != 4096 {
		t.Fatalf("usage before rejected create = %d, want 4096", got)
	}
	if _, err := filesystem.CreateFile(ctx, 1, "over", 1); !errors.Is(err, quota.ErrExceeded) {
		t.Fatalf("over-quota create error = %v, want %v", err, quota.ErrExceeded)
	}
	if _, err := filesystem.namespace.Lookup(1, "over"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("quota rejection published a dentry: %v", err)
	}
	if got := filesystem.quota.UsageBytes(); got != 4096 {
		t.Fatalf("usage after rejected create = %d, want 4096", got)
	}
}

func TestCreateFileAdmissionFailureReleasesQuota(t *testing.T) {
	filesystem := fileFixture(t, false)
	if err := filesystem.quota.SetLimit(4096); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := filesystem.CreateFile(ctx, 1, "failed", 4096); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled create error = %v, want context.Canceled", err)
	}
	if got := filesystem.quota.UsageBytes(); got != 0 {
		t.Fatalf("failed create retained quota: %d", got)
	}
	if _, err := filesystem.namespace.Lookup(1, "failed"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("failed create published a dentry: %v", err)
	}
}

func TestQuotaReconcileWaitsForCreatePublication(t *testing.T) {
	ctx := context.Background()
	filesystem, engine := newTopologyCreateFixture(t)
	if err := filesystem.quota.SetLimit(4096); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseGate := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseGate)
	engine.mu.Lock()
	engine.gateStarted, engine.gateRelease = started, release
	engine.mu.Unlock()

	created := make(chan createResult, 1)
	go func() {
		file, err := filesystem.CreateFile(ctx, 1, "reconciled", 4096)
		created <- createResult{file: file, err: err}
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("create did not reach metadata admission")
	}
	reconciled := make(chan struct{})
	go func() {
		filesystem.reconcileQuota()
		close(reconciled)
	}()
	select {
	case <-reconciled:
		t.Fatal("quota reconciliation completed while create held its publication reservation")
	case <-time.After(50 * time.Millisecond):
	}
	releaseGate()
	var result createResult
	select {
	case result = <-created:
	case <-time.After(5 * time.Second):
		t.Fatal("create did not finish after metadata release")
	}
	if result.err != nil {
		t.Fatal(result.err)
	}
	if result.file != nil {
		if err := result.file.Close(ctx); err != nil {
			t.Error(err)
		}
	}
	select {
	case <-reconciled:
	case <-time.After(5 * time.Second):
		t.Fatal("quota reconciliation did not finish")
	}
	if got := filesystem.quota.UsageBytes(); got != 4096 {
		t.Fatalf("usage after create/reconcile = %d, want 4096", got)
	}
}

// TestCreateFileWaitsOnTopologyBeforeQuotaBarrier pins the lock order. A
// topology writer can hold topologyMu and then wait for a handle/staging lock,
// while a writeback error path holds that lock and calls reconcileQuota. If
// CreateFile took the quota barrier before the topology gate, a concurrent
// create would close the cycle quotaSync -> topologyMu -> handle -> quotaSync.
func TestCreateFileWaitsOnTopologyBeforeQuotaBarrier(t *testing.T) {
	filesystem, _ := newTopologyCreateFixture(t)
	filesystem.topologyMu.Lock()
	started := make(chan struct{})
	created := make(chan error, 1)
	go func() {
		close(started)
		_, err := filesystem.CreateFile(context.Background(), 1, "lock-order", 0)
		created <- err
	}()
	<-started
	// Let the creator reach the topology gate before probing the quota barrier.
	time.Sleep(150 * time.Millisecond)

	deadline := time.Now().Add(3 * time.Second)
	for {
		if filesystem.quotaSync.TryLock() {
			filesystem.quotaSync.Unlock()
			break
		}
		if time.Now().After(deadline) {
			filesystem.topologyMu.Unlock()
			<-created
			t.Fatal("CreateFile held the quota barrier while waiting for the topology gate")
		}
		time.Sleep(5 * time.Millisecond)
	}

	reconciled := make(chan struct{})
	go func() {
		filesystem.reconcileQuota()
		close(reconciled)
	}()
	select {
	case <-reconciled:
	case <-time.After(3 * time.Second):
		filesystem.topologyMu.Unlock()
		<-created
		t.Fatal("reconcileQuota blocked behind an admitted create")
	}
	filesystem.topologyMu.Unlock()
	select {
	case err := <-created:
		if err != nil {
			t.Fatalf("create after topology release: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("create did not finish after the topology gate opened")
	}
}
