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
)

// notifyUpdateEngine signals after a selected metadata Update has committed.
// The signal fires before Namespace.Modify releases its own mutation lock, so
// the test can launch a topology mutation and then let CreateFile proceed to
// the first-handle publication gate. Holding fs.openMu at that gate removes the
// namespace mutation lock as an accidental substitute for topologyMu.
type notifyUpdateEngine struct {
	meta.Engine
	mu      sync.Mutex
	seen    int
	target  int
	reached chan struct{}
}

func (e *notifyUpdateEngine) armAfter(offset int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.target = e.seen + offset
	e.reached = make(chan struct{})
}

func (e *notifyUpdateEngine) Update(ctx context.Context, fn func(meta.Tx) error) error {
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
// stop CreateFile at handle registration, after Namespace.Modify has released
// its mutation lock. A topology writer must still block on topologyMu, then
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
			engine.armAfter(2) // Create dentry, then record its size modification.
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

			entry, err := fs.Lookup(ctx, 1, "created")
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
