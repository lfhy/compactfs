package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"github.com/lfhy/compactfs/fs/quota"
)

func newHistoryFixture(t *testing.T, staged bool, options ...option.Option) *FileSystem {
	t.Helper()
	root := t.TempDir()
	metadata := filepath.Join(root, "metadata.db")
	var raw *writer.Store
	var err error
	if staged {
		raw, err = writer.Open(filepath.Join(root, "raw"), 1<<20, metadata)
		if err != nil {
			t.Fatal(err)
		}
	}
	base := []option.Option{option.WithHistory(option.HistoryConfig{}), option.WithRead(option.ReadConfig{}), option.WithWorkers(2), option.WithChunkSize(1024)}
	f, err := New(Config{Metadata: &meta.Options{Path: metadata}, Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}}, Staging: raw}, append(base, options...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
		if raw != nil {
			if err := raw.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	return f
}

func readHistoryFile(t *testing.T, f *FileSystem, id uint64, want []byte) {
	t.Helper()
	ctx := context.Background()
	entry, err := f.namespace.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	file, err := f.OpenFile(ctx, entry.Parent, entry.Name)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close(ctx)
	got := make([]byte, len(want))
	if _, err := file.ReadAt(ctx, got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("content: %q, want %q", got, want)
	}
}

func TestHistoryProtectsWritesTruncateDiscardRenameAndDelete(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprint(staged), func(t *testing.T) {
			ctx := context.Background()
			f := newHistoryFixture(t, staged)
			file, err := f.CreateFile(ctx, 1, "file", 0)
			if err != nil {
				t.Fatal(err)
			}
			original := bytes.Repeat([]byte("abcdefgh"), 512)
			if _, err := file.WriteAt(ctx, original, 0); err != nil {
				t.Fatal(err)
			}
			if _, err := file.WriteAt(ctx, []byte("EDIT"), 1022); err != nil {
				t.Fatal(err)
			}
			if err := file.Truncate(ctx, 3000); err != nil {
				t.Fatal(err)
			}
			if err := file.Discard(ctx, 512, 2048); err != nil {
				t.Fatal(err)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			versions, err := f.HistoryVersions(ctx, meta.HistoryQuery{Path: "/file"})
			if err != nil || len(versions) != 4 {
				t.Fatal(versions, err)
			}
			if versions[0].Entry.Size != 0 || versions[1].Entry.Size != 4096 || versions[1].Offset != 1022 || versions[2].Operation != "setattr" || versions[3].Operation != "discard" {
				t.Fatal(versions)
			}
			for _, v := range versions {
				for _, ref := range v.Entry.Chunks {
					if ref.Codec == chunk.StagedCodec {
						t.Fatal("history depends on raw cache")
					}
				}
			}
			restored, err := f.RestoreVersion(ctx, versions[1].ID, 1, "original", false)
			if err != nil {
				t.Fatal(err)
			}
			readHistoryFile(t, f, restored.Inode, original)
			target, err := f.CreateFile(ctx, 1, "target", 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := target.WriteAt(ctx, []byte("displaced"), 0); err != nil {
				t.Fatal(err)
			}
			if err := target.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if err := f.Rename(ctx, file.Inode(), 1, "target"); err != nil {
				t.Fatal(err)
			}
			versions, err = f.HistoryVersions(ctx, meta.HistoryQuery{Path: "/target"})
			if err != nil || versions[len(versions)-1].Operation != "replace" {
				t.Fatal(versions, err)
			}
			restored, err = f.RestoreVersion(ctx, versions[len(versions)-1].ID, 1, "displaced", false)
			if err != nil {
				t.Fatal(err)
			}
			readHistoryFile(t, f, restored.Inode, []byte("displaced"))
			checkpoint, err := f.CheckpointFile(ctx, file.Inode(), "before delete")
			if err != nil {
				t.Fatal(err)
			}
			if err := f.Remove(ctx, file.Inode()); err != nil {
				t.Fatal(err)
			}
			restored, err = f.RestoreVersion(ctx, checkpoint.ID, 1, "target", false)
			if err != nil {
				t.Fatal(err)
			}
			if restored.Inode == file.Inode() {
				t.Fatal("restored old inode")
			}
			versions, err = f.HistoryVersions(ctx, meta.HistoryQuery{Path: "/target"})
			if err != nil || versions[len(versions)-1].Operation != "unlink" {
				t.Fatal(versions, err)
			}
		})
	}
}

func TestHistoryCapacityRefusesMutationAndDisabledPathStaysAsync(t *testing.T) {
	ctx := context.Background()
	f := newHistoryFixture(t, true, option.WithHistory(option.HistoryConfig{MaxBytes: 1}))
	file, err := f.CreateFile(ctx, 1, "file", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(ctx, []byte("must not change"), 0); err == nil {
		t.Fatal("write ignored failed history")
	}
	entry, err := f.Attr(file.Inode())
	if err != nil || entry.Size != 0 {
		t.Fatal(entry, err)
	}
	if err := f.Remove(ctx, file.Inode()); !errors.Is(err, meta.ErrHistoryCapacity) {
		t.Fatal("unlink ignored failed history", err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	plain := newHistoryFixture(t, true, option.WithoutHistory())
	p, err := plain.CreateFile(ctx, 1, "plain", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.WriteAt(ctx, []byte("buffered"), 0); err != nil {
		t.Fatal(err)
	}
	published, _ := plain.namespace.Get(p.Inode())
	if published.Size != 0 {
		t.Fatal("disabled history unexpectedly flushed RAM tail")
	}
	if _, err := plain.CheckpointFile(ctx, p.Inode(), ""); !errors.Is(err, ErrHistoryDisabled) {
		t.Fatal(err)
	}
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}
	versions, err := plain.HistoryVersions(ctx, meta.HistoryQuery{})
	if err != nil || len(versions) != 0 {
		t.Fatal(versions, err)
	}
}

func TestHistoryConcurrentHandlesPreserveEveryIntermediateVersion(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprint(staged), func(t *testing.T) {
			ctx := context.Background()
			f := newHistoryFixture(t, staged)
			file, err := f.CreateFile(ctx, 1, "file", 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			const count = 16
			var wg sync.WaitGroup
			errs := make(chan error, count)
			for i := 0; i < count; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					h, err := f.Open(file.Inode())
					if err != nil {
						errs <- err
						return
					}
					_, status := h.Write(ctx, []byte{byte(i + 1)}, int64(i))
					if status != 0 {
						errs <- status
					}
				}(i)
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				t.Error(err)
			}
			versions, err := f.HistoryVersions(ctx, meta.HistoryQuery{Inode: file.Inode()})
			if err != nil || len(versions) != count {
				t.Fatal(len(versions), err)
			}
			want := make([]byte, count)
			for i := range want {
				want[i] = byte(i + 1)
			}
			readHistoryFile(t, f, file.Inode(), want)
			// Each completed write adds exactly one nonzero byte. An older handle
			// must not republish its stale manifest and lose another writer's data.
			for i, v := range versions {
				e, err := f.RestoreVersion(ctx, v.ID, 1, fmt.Sprintf("v-%d", i), false)
				if err != nil {
					t.Fatal(err)
				}
				h, err := f.OpenFile(ctx, e.Parent, e.Name)
				if err != nil {
					t.Fatal(err)
				}
				data := make([]byte, int(e.Size))
				if len(data) > 0 {
					if _, err := h.ReadAt(ctx, data, 0); err != nil {
						t.Fatal(err)
					}
				}
				if err := h.Close(ctx); err != nil {
					t.Fatal(err)
				}
				n := 0
				for _, b := range data {
					if b != 0 {
						n++
					}
				}
				if n != i {
					t.Fatalf("version %d lost writes: %d nonzero bytes", i, n)
				}
			}
		})
	}
}

func TestHistoryRestoreChecksQuotaAndMissingBackend(t *testing.T) {
	ctx := context.Background()
	f := newHistoryFixture(t, true, option.WithQuotaBytes(8))
	file, err := f.CreateFile(ctx, 1, "file", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(ctx, []byte("data"), 0); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	v, err := f.CheckpointFile(ctx, file.Inode(), "saved")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Remove(ctx, file.Inode()); err != nil {
		t.Fatal(err)
	}
	full, err := f.CreateFile(ctx, 1, "full", 8)
	if err != nil {
		t.Fatal(err)
	}
	if err := full.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := f.RestoreVersion(ctx, v.ID, 1, "restored", false); !errors.Is(err, quota.ErrExceeded) {
		t.Fatal("restore bypassed quota", err)
	}
	if _, err := f.namespace.Lookup(1, "restored"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatal("failed restore published target", err)
	}
	e, err := f.RestoreVersion(ctx, v.ID, 1, "full", true)
	if err != nil {
		t.Fatal(err)
	}
	if f.quota.UsageBytes() != 4 {
		t.Fatal("replacement quota", f.quota.UsageBytes())
	}
	readHistoryFile(t, f, e.Inode, []byte("data"))
	if err := f.Remove(ctx, e.Inode); err != nil {
		t.Fatal(err)
	}
	key, err := chunk.Key(v.Entry.Chunks[0].Hash)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.chunks.Backend.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	if _, err := f.RestoreVersion(ctx, v.ID, 1, "missing", false); !errors.Is(err, backend.ErrNotFound) {
		t.Fatal("restored absent backend object", err)
	}
	if _, err := f.namespace.Lookup(1, "missing"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatal("missing object produced live inode", err)
	}
}
