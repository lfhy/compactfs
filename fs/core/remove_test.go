package core

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/quota"
)

type syncCountingEngine struct {
	meta.Engine
	syncs atomic.Int64
}

func TestRemoveSparseFileReleasesQuota(t *testing.T) {
	for _, staged := range []bool{false, true} {
		name := "direct"
		if staged {
			name = "staged"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			filesystem := fileFixture(t, staged)
			const limit = int64(4096)
			if err := filesystem.quota.SetLimit(limit); err != nil {
				t.Fatal(err)
			}
			file, err := filesystem.CreateFile(ctx, 1, "sparse", limit)
			if err != nil {
				t.Fatal(err)
			}
			inode := file.Inode()
			if err := file.CloseLocal(ctx); err != nil {
				t.Fatal(err)
			}
			entry, err := filesystem.namespace.Get(inode)
			if err != nil || entry.Size != limit || len(entry.Chunks) != 0 {
				t.Fatalf("expected full-quota sparse file: size=%d chunks=%d error=%v", entry.Size, len(entry.Chunks), err)
			}

			canceled, cancel := context.WithCancel(ctx)
			cancel()
			if err := filesystem.Remove(canceled, inode); !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled removal: %v", err)
			}
			if entry, err := filesystem.namespace.Lookup(1, "sparse"); err != nil || entry.Inode != inode {
				t.Fatalf("failed removal changed the name: inode=%d error=%v", entry.Inode, err)
			}
			if _, err := filesystem.CreateFile(ctx, 1, "over-quota-before-delete", 1); !errors.Is(err, quota.ErrExceeded) {
				t.Fatalf("failed removal released live quota: %v", err)
			}

			if err := filesystem.Remove(ctx, inode); err != nil {
				t.Fatal(err)
			}
			if _, err := filesystem.namespace.Lookup(1, "sparse"); !errors.Is(err, meta.ErrNotFound) {
				t.Fatalf("removed name still visible: %v", err)
			}
			replacement, err := filesystem.CreateFile(ctx, 1, "replacement", limit)
			if err != nil {
				t.Fatalf("deleted sparse file retained quota in the same filesystem: %v", err)
			}
			if err := replacement.CloseLocal(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := filesystem.CreateFile(ctx, 1, "over-quota-after-reuse", 1); !errors.Is(err, quota.ErrExceeded) {
				t.Fatalf("reused quota allowed excess growth: %v", err)
			}
		})
	}
}

func (e *syncCountingEngine) Sync(ctx context.Context) error {
	e.syncs.Add(1)
	if syncer, ok := e.Engine.(meta.Syncer); ok {
		return syncer.Sync(ctx)
	}
	return nil
}

func TestRemoveSkipsMetadataBarrierWithoutChunkReferences(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	metadataPath := filepath.Join(root, "metadata.log")
	logEngine, err := meta.OpenLog(metadataPath, meta.LogOptions{SyncPolicy: meta.SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer logEngine.Close()
	engine := &syncCountingEngine{Engine: logEngine}
	namespace, err := meta.OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := writer.Open(filepath.Join(root, "raw"), 1<<20, metadataPath)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	filesystem, err := New(Config{
		Namespace:  namespace,
		Chunks:     &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}},
		Staging:    raw,
		ChunkSize:  1024,
		Workers:    1,
		WriteQueue: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer filesystem.Close()

	empty, err := namespace.Create(ctx, 1, "empty", meta.KindFile, 0o644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	beforeEmpty := engine.syncs.Load()
	if err := filesystem.Remove(ctx, empty.Inode); err != nil {
		t.Fatal(err)
	}
	if got := engine.syncs.Load() - beforeEmpty; got != 0 {
		t.Fatalf("empty-file removal performed %d metadata syncs", got)
	}

	chunked, err := namespace.Create(ctx, 1, "chunked", meta.KindFile, 0o644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	chunked.Chunks = []chunk.Ref{{Hash: "stored", RawSize: 4, StoredSize: 4, Codec: "raw"}}
	if err := namespace.Update(ctx, chunked); err != nil {
		t.Fatal(err)
	}
	beforeChunked := engine.syncs.Load()
	if err := filesystem.Remove(ctx, chunked.Inode); err != nil {
		t.Fatal(err)
	}
	if got := engine.syncs.Load() - beforeChunked; got != 0 {
		t.Fatalf("chunked-file removal performed %d foreground metadata syncs", got)
	}
	if err := filesystem.syncStagedMetadata(ctx); err != nil {
		t.Fatal(err)
	}
	if got := engine.syncs.Load() - beforeChunked; got != 1 {
		t.Fatalf("retirement barrier performed %d metadata syncs, want 1", got)
	}
	filesystem.stagedMu.Lock()
	_, retained := filesystem.stagedFiles[chunked.Inode]
	filesystem.stagedMu.Unlock()
	if retained {
		t.Fatal("removed inode retained staged state")
	}
}
