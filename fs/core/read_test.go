package core

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

type blockedReadBackend struct {
	backend.Backend
	entered chan string
	gate    <-chan struct{}
}

func (b *blockedReadBackend) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	select {
	case b.entered <- key:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case <-b.gate:
		return b.Backend.Get(ctx, key)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func newReadFixture(t *testing.T, staged bool, objects backend.Backend) (*FileSystem, meta.Entry) {
	t.Helper()
	ctx := context.Background()
	ns, err := meta.OpenNamespace(ctx, meta.NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	var raw *writer.Store
	if staged {
		root := t.TempDir()
		raw, err = writer.Open(filepath.Join(root, "raw"), 32<<10, filepath.Join(root, "metadata"))
		if err != nil {
			t.Fatal(err)
		}
	}
	f, err := New(Config{Namespace: ns, Chunks: &chunk.Store{Backend: objects, Codec: codec.Raw{}, MaxAttempts: 1}, Staging: raw,
		ChunkSize: 1024, Workers: 1, WriteQueue: 8, Read: &ReadConfig{CacheBytes: 4096, Workers: 4}})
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
	entry, err := ns.Create(ctx, 1, "file", meta.KindFile, 0o644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range []byte("AB") {
		ref, err := f.chunks.Put(ctx, bytes.Repeat([]byte{value}, 1024))
		if err != nil {
			t.Fatal(err)
		}
		entry.Chunks = append(entry.Chunks, ref)
	}
	entry.Size = 2048
	if err := ns.Update(ctx, entry); err != nil {
		t.Fatal(err)
	}
	return f, entry
}

func TestBackendReadsOverlapWithoutBlockingFileWrites(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprint(staged), func(t *testing.T) {
			gate := make(chan struct{})
			objects := &blockedReadBackend{Backend: backend.NewMemory(), entered: make(chan string, 4), gate: gate}
			f, entry := newReadFixture(t, staged, objects)
			var release sync.Once
			releaseGate := func() { release.Do(func() { close(gate) }) }
			defer releaseGate()
			h := &Handle{fs: f, inode: entry.Inode, name: entry.Name}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			results := make(chan error, 2)
			for index, value := range []byte("AB") {
				go func(index int, value byte) {
					buffer := make([]byte, 1024)
					result, status := h.Read(ctx, buffer, int64(index*1024))
					if status != 0 {
						results <- status
						return
					}
					defer result.Done()
					data, readStatus := result.Bytes(buffer)
					if readStatus != 0 || !bytes.Equal(data, bytes.Repeat([]byte{value}, 1024)) {
						results <- fmt.Errorf("wrong concurrent read: status=%v", readStatus)
						return
					}
					results <- nil
				}(index, value)
			}
			for range 2 {
				select {
				case <-objects.entered:
				case <-ctx.Done():
					t.Fatal("reads serialized behind a file lock")
				}
			}
			if staged && retainedWriteStates(f) != 0 {
				t.Fatal("backend reads registered a write state before the first writer")
			}
			// A new hole needs no backend fetch. It must remain writable even
			// while both existing chunks are waiting for their backend.
			written := make(chan error, 1)
			go func() {
				_, status := h.Write(ctx, []byte("C"), 2048)
				if status != 0 {
					written <- status
				} else {
					written <- nil
				}
			}()
			select {
			case err := <-written:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("backend read retained the file write lock")
			}
			if staged && retainedWriteStates(f) != 1 {
				t.Fatal("first writer did not publish exactly one shared write state")
			}
			releaseGate()
			for range 2 {
				if err := <-results; err != nil {
					t.Fatal(err)
				}
			}
			if status := h.Fsync(ctx); status != 0 {
				t.Fatal(status)
			}
		})
	}
}

func TestSharedDecodedDataSurvivesOverwriteAndOtherHandleRefreshes(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprint(staged), func(t *testing.T) {
			f, entry := newReadFixture(t, staged, backend.NewMemory())
			ctx := context.Background()
			oldRef := entry.Chunks[0]
			original, err := f.readRef(ctx, entry.Inode, 0, oldRef)
			if err != nil {
				t.Fatal(err)
			}
			reader := &Handle{fs: f, inode: entry.Inode, name: entry.Name}
			if data := stageRead(t, reader, 16, 0); !bytes.Equal(data, bytes.Repeat([]byte("A"), 16)) {
				t.Fatal("initial read mismatch")
			}
			writer := &Handle{fs: f, inode: entry.Inode, name: entry.Name}
			if _, status := writer.Write(ctx, []byte("new"), 0); status != 0 {
				t.Fatal(status)
			}
			if status := writer.Fsync(ctx); status != 0 {
				t.Fatal(status)
			}
			if staged {
				if err := f.Sync(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if !bytes.Equal(original, bytes.Repeat([]byte("A"), 1024)) {
				t.Fatal("overwrite mutated shared decoded bytes")
			}
			if data := stageRead(t, reader, 16, 0); string(data[:3]) != "new" || !bytes.Equal(data[3:], bytes.Repeat([]byte("A"), 13)) {
				t.Fatalf("other handle retained stale decoded data: %q", data)
			}
			// The old immutable object and its cached bytes remain valid.
			old, err := f.readBackendChunk(ctx, oldRef)
			if err != nil || !bytes.Equal(old, original) {
				t.Fatalf("old chunk changed: %v", err)
			}
		})
	}
}
