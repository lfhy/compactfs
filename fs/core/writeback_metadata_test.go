package core

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

type metadataPublicationGate struct {
	entered chan struct{}
	resume  chan struct{}
	once    sync.Once
	failure error
}

func (g *metadataPublicationGate) unblock() { g.once.Do(func() { close(g.resume) }) }

// Gate an object upload before metadata publication, without retaining any
// namespace lock. Other metadata publishers can then finish independently.
type metadataPublicationBackend struct {
	backend.Backend
	mu   sync.Mutex
	next *metadataPublicationGate
}

func (b *metadataPublicationBackend) arm(failure error) *metadataPublicationGate {
	b.mu.Lock()
	defer b.mu.Unlock()
	g := &metadataPublicationGate{entered: make(chan struct{}), resume: make(chan struct{}), failure: failure}
	b.next = g
	return g
}

func (b *metadataPublicationBackend) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	b.mu.Lock()
	g := b.next
	b.next = nil
	b.mu.Unlock()
	if g != nil {
		close(g.entered)
		select {
		case <-g.resume:
		case <-ctx.Done():
			return ctx.Err()
		}
		if g.failure != nil {
			return g.failure
		}
	}
	return b.Backend.Put(ctx, key, r, size)
}

func openMetadataPublicationFS(t *testing.T, options meta.Options, objects backend.Backend) *FileSystem {
	t.Helper()
	f, err := New(Config{
		Metadata:  &options,
		Chunks:    &chunk.Store{Backend: objects, Codec: codec.Raw{}, MaxAttempts: 1},
		ChunkSize: 4096, Workers: 2, WriteQueue: 4, Read: &ReadConfig{},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}

func TestChunkPublicationPreservesOtherSlotsAndCurrentInode(t *testing.T) {
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			options := meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: kind, CacheBytes: 8 << 20}
			objects := &metadataPublicationBackend{Backend: backend.NewMemory()}
			f := openMetadataPublicationFS(t, options, objects)
			initial := append(bytes.Repeat([]byte{'A'}, 4096), bytes.Repeat([]byte{'B'}, 4096)...)
			file, err := f.CreateFile(ctx, 1, "original", 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := file.WriteAt(ctx, initial, 0); err != nil {
				t.Fatal(err)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			inode := file.Inode()
			before, err := f.namespace.Get(inode)
			if err != nil || len(before.Chunks) != 2 {
				t.Fatalf("initial manifest: %+v %v", before, err)
			}
			otherBytes := bytes.Repeat([]byte{'Z'}, 4096)
			otherRef, err := f.chunks.Put(ctx, otherBytes)
			if err != nil {
				t.Fatal(err)
			}
			file, err = f.OpenFile(ctx, 1, "original")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.Link(ctx, inode, 1, "alias"); err != nil {
				t.Fatal(err)
			}
			gate := objects.arm(nil)
			defer gate.unblock()
			if _, err := file.WriteAt(ctx, bytes.Repeat([]byte{'C'}, 4096), 0); err != nil {
				t.Fatal(err)
			}
			synced := make(chan error, 1)
			go func() { synced <- file.Sync(ctx, true) }()
			select {
			case <-gate.entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			// The queued job has an old manifest and canonical name. A separate
			// publisher changes another slot and attributes before it can commit.
			if replaced, err := f.namespace.ReplaceChunk(ctx, inode, 1, before.Chunks[1], otherRef); err != nil || !replaced {
				t.Fatalf("independent reference update: replaced=%t err=%v", replaced, err)
			}
			if _, err := f.namespace.Modify(ctx, inode, func(entry *meta.Entry) error {
				entry.Mode, entry.UID, entry.GID = 0640, 123, 456
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := f.RenameEntry(ctx, 1, "original", 1, "renamed"); err != nil {
				t.Fatal(err)
			}
			if err := f.Unlink(ctx, 1, "renamed", meta.UnlinkAny); err != nil {
				t.Fatal(err)
			}
			gate.unblock()
			if err := <-synced; err != nil {
				t.Fatal(err)
			}
			got, err := f.namespace.Get(inode)
			if err != nil || got.Name != "alias" || got.Nlink != 1 || got.Size != 8192 || got.Mode != 0640 || got.UID != 123 || got.GID != 456 || len(got.Chunks) != 2 || got.Chunks[1] != otherRef {
				t.Fatalf("chunk commit replaced unrelated state: %+v %v", got, err)
			}
			for _, name := range []string{"original", "renamed"} {
				if _, err := f.Lookup(ctx, 1, name); !errors.Is(err, meta.ErrNotFound) {
					t.Fatalf("chunk commit restored %q: %v", name, err)
				}
			}
			want := append(bytes.Repeat([]byte{'C'}, 4096), otherBytes...)
			// Subsequent writes must rebase on this handle's newly published
			// reference, while the independently updated other slot stays intact.
			if _, err := file.WriteAt(ctx, []byte{'D'}, 17); err != nil {
				t.Fatal(err)
			}
			want[17] = 'D'
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			committed, err := f.namespace.Get(inode)
			if err != nil {
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			reopened := openMetadataPublicationFS(t, options, objects)
			reloaded, err := reopened.namespace.Get(inode)
			if err != nil || reloaded.Name != "alias" || reloaded.Nlink != 1 || reloaded.Size != 8192 || reloaded.Mode != 0640 || reloaded.UID != 123 || reloaded.GID != 456 || !reloaded.ModTime.Equal(committed.ModTime) || len(reloaded.Chunks) != 2 || reloaded.Chunks[0] != committed.Chunks[0] || reloaded.Chunks[1] != otherRef {
				t.Fatalf("reopened metadata: %+v %v", reloaded, err)
			}
			reader, err := reopened.OpenFile(ctx, 1, "alias")
			if err != nil {
				t.Fatal(err)
			}
			data := make([]byte, len(want))
			if n, err := reader.ReadAt(ctx, data, 0); err != nil || n != len(want) || !bytes.Equal(data, want) {
				t.Fatalf("reopened content: n=%d err=%v equal=%t", n, err, bytes.Equal(data, want))
			}
			if err := reader.Close(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestChunkPublicationBackendFailurePreservesCommittedData(t *testing.T) {
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			options := meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: kind, CacheBytes: 8 << 20}
			objects := &metadataPublicationBackend{Backend: backend.NewMemory()}
			f := openMetadataPublicationFS(t, options, objects)
			file, err := f.CreateFile(ctx, 1, "durable", 0)
			if err != nil {
				t.Fatal(err)
			}
			want := bytes.Repeat([]byte{'A'}, 8192)
			if _, err := file.WriteAt(ctx, want, 0); err != nil {
				t.Fatal(err)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			before, err := f.namespace.Get(file.Inode())
			if err != nil {
				t.Fatal(err)
			}
			file, err = f.OpenFile(ctx, 1, "durable")
			if err != nil {
				t.Fatal(err)
			}
			failure := errors.New("object upload failed")
			gate := objects.arm(failure)
			defer gate.unblock()
			if _, err := file.WriteAt(ctx, bytes.Repeat([]byte{'B'}, 4096), 0); err != nil {
				t.Fatal(err)
			}
			synced := make(chan error, 1)
			go func() { synced <- file.Sync(ctx, true) }()
			select {
			case <-gate.entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			gate.unblock()
			if err := <-synced; !errors.Is(err, failure) {
				t.Fatalf("sync did not report upload failure: %v", err)
			}
			if err := f.Close(); !errors.Is(err, failure) {
				t.Fatalf("close did not report upload failure: %v", err)
			}
			reopened := openMetadataPublicationFS(t, options, objects)
			after, err := reopened.namespace.Get(before.Inode)
			if err != nil || after.Size != before.Size || !after.ModTime.Equal(before.ModTime) || len(after.Chunks) != 2 || after.Chunks[0] != before.Chunks[0] || after.Chunks[1] != before.Chunks[1] {
				t.Fatalf("failed upload changed durable metadata: %+v %v", after, err)
			}
			reader, err := reopened.OpenFile(ctx, 1, "durable")
			if err != nil {
				t.Fatal(err)
			}
			data := make([]byte, len(want))
			if _, err := reader.ReadAt(ctx, data, 0); err != nil || !bytes.Equal(data, want) {
				t.Fatalf("failed upload lost old data: %v equal=%t", err, bytes.Equal(data, want))
			}
			if err := reader.Close(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}
