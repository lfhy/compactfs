package core

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path/filepath"
	"sync"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

type partialWriteReadFailure struct {
	backend.Backend
	mu       sync.Mutex
	reject   string
	failures int
}

func (b *partialWriteReadFailure) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	b.mu.Lock()
	reject := key == b.reject
	if reject {
		b.failures++
	}
	b.mu.Unlock()
	if reject {
		return nil, syscall.EIO
	}
	return b.Backend.Get(ctx, key)
}

func TestFailedPartialWriteFlushPreservesVisibleTimes(t *testing.T) {
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			options := meta.Options{Engine: kind, Path: filepath.Join(t.TempDir(), "metadata")}
			objects := &partialWriteReadFailure{Backend: backend.NewMemory()}
			storage := openMetadataPublicationFS(t, options, objects)
			file, err := storage.CreateFile(ctx, 1, "file", 0)
			if err != nil {
				t.Fatal(err)
			}
			closeOnExit := func(file *File) {
				t.Cleanup(func() {
					if err := file.Close(ctx); err != nil {
						t.Error(err)
					}
				})
			}
			closeOnExit(file)
			original := append(bytes.Repeat([]byte{0x11}, 4096), bytes.Repeat([]byte{0x22}, 4096)...)
			if _, err := file.WriteAt(ctx, original, 0); err != nil {
				t.Fatal(err)
			}
			inode := file.Inode()
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if err := storage.Close(); err != nil {
				t.Fatal(err)
			}
			// Reopen with no foreground write stamp or decoded data cache. Fail
			// fetching the second old chunk after the first raw buffer changed.
			storage = openMetadataPublicationFS(t, options, objects)
			entry, err := storage.namespace.Get(inode)
			if err != nil || len(entry.Chunks) != 2 {
				t.Fatalf("seed: %+v %v", entry, err)
			}
			key, err := chunk.Key(entry.Chunks[1].Hash)
			if err != nil {
				t.Fatal(err)
			}
			objects.mu.Lock()
			objects.reject = key
			objects.mu.Unlock()
			file, err = storage.OpenFile(ctx, 1, "file")
			if err != nil {
				t.Fatal(err)
			}
			closeOnExit(file)
			if n, err := file.WriteAt(ctx, bytes.Repeat([]byte{0x77}, len(original)), 0); n != 0 || !errors.Is(err, syscall.EIO) {
				t.Fatalf("partial write: n=%d err=%v", n, err)
			}
			objects.mu.Lock()
			failures := objects.failures
			objects.reject = ""
			objects.mu.Unlock()
			file.h.mu.Lock()
			pending, stamp := len(file.h.pending), file.h.writeStamp
			file.h.mu.Unlock()
			if failures != 1 || pending != 1 || stamp != (meta.WriteStamp{}) {
				t.Fatalf("wrong failure window: failures=%d pending=%d stamp=%+v", failures, pending, stamp)
			}
			before, err := file.Stat(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := file.Sync(ctx, true); err != nil {
				t.Fatal(err)
			}
			after, err := file.Stat(ctx)
			if err != nil || after.Size != before.Size || !after.ModTime.Equal(before.ModTime) || !after.ChangeTime.Equal(before.ChangeTime) {
				t.Fatalf("background ref publication changed cached attributes: before=%+v after=%+v err=%v", before, after, err)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if err := storage.Close(); err != nil {
				t.Fatal(err)
			}
			storage = openMetadataPublicationFS(t, options, objects)
			file, err = storage.OpenFile(ctx, 1, "file")
			if err != nil {
				t.Fatal(err)
			}
			closeOnExit(file)
			persisted, err := file.Stat(ctx)
			if err != nil || persisted.Size != before.Size || !persisted.ModTime.Equal(before.ModTime) || !persisted.ChangeTime.Equal(before.ChangeTime) {
				t.Fatalf("reopened attributes: before=%+v after=%+v err=%v", before, persisted, err)
			}
			// Preserve the existing partial-error data semantics: the copied
			// first chunk can later persist; the unread second one stays intact.
			want := append(bytes.Repeat([]byte{0x77}, 4096), original[4096:]...)
			got := make([]byte, len(want))
			if n, err := file.ReadAt(ctx, got, 0); n != len(got) || err != nil || !bytes.Equal(got, want) {
				t.Fatalf("reopened partial data: n=%d err=%v equal=%t", n, err, bytes.Equal(got, want))
			}
		})
	}
}
