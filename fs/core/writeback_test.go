package core

import (
	"bytes"
	"context"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

// The first two writes after arming pause after native commit, while the
// namespace caller still has not returned to the chunk job.
type pausedPublicationEngine struct {
	meta.Engine
	armed   atomic.Bool
	calls   atomic.Int32
	entered [2]chan struct{}
	resume  [2]chan struct{}
}

func (e *pausedPublicationEngine) Update(ctx context.Context, fn func(meta.Tx) error) error {
	if err := e.Engine.Update(ctx, fn); err != nil {
		return err
	}
	if e.armed.Load() {
		i := int(e.calls.Add(1)) - 1
		if i < 2 {
			close(e.entered[i])
			select {
			case <-e.resume[i]:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	return nil
}

func TestOldChunkJobCannotEraseReplacementDuringMetadataIO(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	engine := &pausedPublicationEngine{Engine: meta.NewMemoryEngine(), entered: [2]chan struct{}{make(chan struct{}), make(chan struct{})}, resume: [2]chan struct{}{make(chan struct{}), make(chan struct{})}}
	ns, err := meta.OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	fs, err := New(Config{Namespace: ns, Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}}, ChunkSize: 4096, Workers: 2, WriteQueue: 4})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		for _, ch := range engine.resume {
			select {
			case <-ch:
			default:
				close(ch)
			}
		}
		_ = fs.Close()
	})
	e, err := ns.Create(ctx, 1, "race", meta.KindFile, 0600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	h := &Handle{fs: fs, inode: e.Inode, name: e.Name}
	engine.armed.Store(true)
	if err := h.writeBuffered(ctx, bytes.Repeat([]byte{'A'}, 8192), 0); err != nil {
		t.Fatal(err)
	}
	select {
	case <-engine.entered[0]:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	h.mu.Lock()
	old := h.active[0]
	h.mu.Unlock()
	want := bytes.Repeat([]byte{'B'}, 8192)
	if err := h.writeBuffered(ctx, want, 0); err != nil {
		t.Fatal(err)
	}
	h.mu.Lock()
	replacement := h.active[0]
	h.mu.Unlock()
	if old == nil || replacement == nil || old == replacement {
		t.Fatal("overwrite did not create independent job")
	}
	close(engine.resume[0])
	select {
	case <-old.done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-engine.entered[1]:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	h.mu.Lock()
	active := h.active[0]
	h.mu.Unlock()
	if active != replacement {
		t.Fatal("old completion erased its replacement")
	}
	close(engine.resume[1])
	if err := h.flush(ctx); err != nil {
		t.Fatal(err)
	}
	got, err := h.readAt(ctx, make([]byte, len(want)), 0)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("overwrite readback: %v equal=%t", err, bytes.Equal(got, want))
	}
}

func TestWritebackAggregatesPartialChunks(t *testing.T) {
	ctx := context.Background()
	namespace, err := meta.OpenNamespace(ctx, meta.NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	objects := backend.NewMemory()
	gzipCodec, err := codec.NewGzip(1)
	if err != nil {
		t.Fatal(err)
	}
	filesystem, err := New(Config{
		Namespace:  namespace,
		Chunks:     &chunk.Store{Backend: objects, Codec: gzipCodec},
		ChunkSize:  4 * 1024 * 1024,
		Workers:    2,
		WriteQueue: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer filesystem.Close()
	entry, err := namespace.Create(ctx, 1, "file", meta.KindFile, 0o644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	handle := &Handle{fs: filesystem, inode: entry.Inode, name: entry.Name}
	for i, value := range []byte("ABCDEFGH") {
		block := bytes.Repeat([]byte{value}, 1024*1024)
		if err := handle.writeBuffered(ctx, block, int64(i)*1024*1024); err != nil {
			t.Fatal(err)
		}
	}
	if err := handle.flush(ctx); err != nil {
		t.Fatal(err)
	}
	stored, err := namespace.Get(entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Size != 8*1024*1024 || len(stored.Chunks) != 2 {
		t.Fatalf("unexpected flushed metadata: size=%d chunks=%d", stored.Size, len(stored.Chunks))
	}
	if got := len(objectsObjects(t, objects)); got != 2 {
		t.Fatalf("partial writes created %d objects, want two compressed chunks", got)
	}
	output := make([]byte, 8*1024*1024)
	data, err := handle.readAt(ctx, output, 0)
	if err != nil {
		t.Fatal(err)
	}
	for i, value := range []byte("ABCDEFGH") {
		want := bytes.Repeat([]byte{value}, 1024*1024)
		if !bytes.Equal(data[i*1024*1024:(i+1)*1024*1024], want) {
			t.Fatalf("chunk %d content mismatch", i)
		}
	}
}

func TestNewConfiguresCPUFallbackForFPGA(t *testing.T) {
	ctx := context.Background()
	namespace, err := meta.OpenNamespace(ctx, meta.NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	store := &chunk.Store{Backend: backend.NewMemory(), Codec: &codec.FPGA{}}
	filesystem, err := New(Config{Namespace: namespace, Chunks: store, Workers: 1, WriteQueue: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer filesystem.Close()
	if store.Fallback == nil || store.Fallback.Name() != "gzip" {
		t.Fatalf("FPGA fallback = %v, want gzip codec", store.Fallback)
	}
}

func TestQuotaRejectsLogicalGrowth(t *testing.T) {
	ctx := context.Background()
	namespace, err := meta.OpenNamespace(ctx, meta.NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	gzipCodec, err := codec.NewGzip(0)
	if err != nil {
		t.Fatal(err)
	}
	filesystem, err := New(Config{
		Namespace:  namespace,
		Chunks:     &chunk.Store{Backend: backend.NewMemory(), Codec: gzipCodec},
		ChunkSize:  4 * 1024 * 1024,
		QuotaBytes: 1 * 1024 * 1024,
		Workers:    1,
		WriteQueue: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer filesystem.Close()
	entry, err := namespace.Create(ctx, 1, "quota-file", meta.KindFile, 0o644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	handle := &Handle{fs: filesystem, inode: entry.Inode, name: entry.Name}
	if _, errno := handle.Write(ctx, make([]byte, 2*1024*1024), 0); errno != syscall.ENOSPC {
		t.Fatalf("quota write errno = %v, want ENOSPC", errno)
	}
	stored, err := namespace.Get(entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Size != 0 {
		t.Fatalf("quota-rejected write changed metadata size to %d", stored.Size)
	}
}

func objectsObjects(t *testing.T, objects backend.Backend) []backend.Object {
	t.Helper()
	items, err := objects.List(context.Background(), "chunks/")
	if err != nil {
		t.Fatal(err)
	}
	return items
}
