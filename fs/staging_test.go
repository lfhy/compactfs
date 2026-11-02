package fs

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/backend"
	"github.com/lfhy/compactfs/cache/writeback"
	"github.com/lfhy/compactfs/chunk"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/metadata"
)

type gatedCodec struct {
	codec.Codec
	gate    <-chan struct{}
	entered chan struct{}
	fail    atomic.Bool
}

func (c *gatedCodec) Encode(ctx context.Context, raw []byte, dst io.Writer) (codec.Stats, error) {
	if c.entered != nil {
		select {
		case c.entered <- struct{}{}:
		default:
		}
	}
	if c.gate != nil {
		select {
		case <-c.gate:
		case <-ctx.Done():
			return codec.Stats{}, ctx.Err()
		}
	}
	if c.fail.Load() {
		return codec.Stats{}, errors.New("temporarily unavailable")
	}
	return c.Codec.Encode(ctx, raw, dst)
}

type stageFixture struct {
	f      *FileSystem
	ns     *metadata.Namespace
	engine *metadata.LogEngine
	raw    *writeback.Store
}

func openStageFixture(t *testing.T, root string, algorithm codec.Codec, objects backend.Backend, capacity int64) *stageFixture {
	t.Helper()
	engine, err := metadata.OpenLog(filepath.Join(root, "metadata.log"), metadata.LogOptions{SyncPolicy: metadata.SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	ns, err := metadata.OpenNamespace(context.Background(), engine)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := writeback.Open(filepath.Join(root, "raw"), capacity, filepath.Join(root, "metadata.log"))
	if err != nil {
		t.Fatal(err)
	}
	f, err := New(Config{Namespace: ns, Chunks: &chunk.Store{Backend: objects, Codec: algorithm, MaxAttempts: 1}, Staging: raw, ChunkSize: 1024, Workers: 1, WriteQueue: 1})
	if err != nil {
		t.Fatal(err)
	}
	return &stageFixture{f: f, ns: ns, engine: engine, raw: raw}
}

func (x *stageFixture) close(t *testing.T) {
	t.Helper()
	if err := x.f.Close(); err != nil {
		t.Error(err)
	}
	if err := x.engine.Close(); err != nil {
		t.Error(err)
	}
	if err := x.raw.Close(); err != nil {
		t.Error(err)
	}
}

func stageHandle(t *testing.T, x *stageFixture, name string) *Handle {
	t.Helper()
	entry, err := x.ns.Create(context.Background(), 1, name, metadata.KindFile, 0o644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	return &Handle{node: &Node{FS: x.f, Entry: entry}}
}

func stageRead(t *testing.T, h *Handle, size int, off int64) []byte {
	t.Helper()
	buffer := make([]byte, size)
	result, status := h.Read(context.Background(), buffer, off)
	if status != 0 {
		t.Fatalf("read failed: %v", status)
	}
	defer result.Done()
	data, readStatus := result.Bytes(buffer)
	if readStatus != 0 {
		t.Fatalf("read result failed: %v", readStatus)
	}
	return append([]byte(nil), data...)
}

func TestLocalFsyncBypassesBlockedCodecAndTinyRAMQueue(t *testing.T) {
	gate := make(chan struct{})
	algorithm := &gatedCodec{Codec: codec.Raw{}, gate: gate, entered: make(chan struct{}, 1)}
	x := openStageFixture(t, t.TempDir(), algorithm, backend.NewMemory(), 32<<10)
	defer x.close(t)
	h := stageHandle(t, x, "async")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	want := make([]byte, 16<<10)
	for index := 0; index < 16; index++ {
		part := bytes.Repeat([]byte{byte(index + 1)}, 1024)
		copy(want[index*1024:], part)
		if err := h.writeBuffered(ctx, part, int64(index*1024)); err != nil {
			t.Fatal(err)
		}
	}
	if status := h.Fsync(ctx, 0); status != 0 {
		t.Fatalf("local fsync waited on codec: %v", status)
	}
	if stats := x.f.StatsSnapshot(); stats.QueuePendingJobs != 16 || stats.Writeback.DirtyBytes != 16<<10 {
		t.Fatalf("disk backlog: %+v", stats)
	}
	other := &Handle{node: h.node}
	if got := stageRead(t, other, len(want), 0); !bytes.Equal(got, want) {
		t.Fatal("another handle could not read dirty disk data")
	}
	strict, cancelStrict := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancelStrict()
	if err := x.f.Sync(strict); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("backend sync returned before upload: %v", err)
	}
	close(gate)
	if err := x.f.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if stats := x.raw.Stats(); stats.DirtyBytes != 0 || stats.CleanBytes != 16<<10 {
		t.Fatalf("clean data discarded: %+v", stats)
	}
	if got := stageRead(t, other, 512, 512); !bytes.Equal(got, want[512:1024]) {
		t.Fatal("clean range read mismatch")
	}
}

func TestRecoveryRequeuesUncompressedRawChunks(t *testing.T) {
	root := t.TempDir()
	gate := make(chan struct{})
	objects := backend.NewMemory()
	x := openStageFixture(t, root, &gatedCodec{Codec: codec.Raw{}, gate: gate}, objects, 32<<10)
	h := stageHandle(t, x, "recover")
	want := bytes.Repeat([]byte("recoverable-data"), 200)
	if err := h.writeBuffered(context.Background(), want, 0); err != nil {
		t.Fatal(err)
	}
	if status := h.Fsync(context.Background(), 0); status != 0 {
		t.Fatal(status)
	}
	if x.raw.Stats().DirtyBytes == 0 {
		t.Fatal("expected uncompressed backlog")
	}
	x.close(t) // cancels the blocked encoder without requiring backend completion
	x = openStageFixture(t, root, codec.Raw{}, objects, 32<<10)
	defer x.close(t)
	entry, err := x.ns.Lookup(1, "recover")
	if err != nil {
		t.Fatal(err)
	}
	h = &Handle{node: &Node{FS: x.f, Entry: entry}}
	if got := stageRead(t, h, len(want), 0); !bytes.Equal(got, want) {
		t.Fatal("recovery read mismatch")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := x.f.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	entry, err = x.ns.Get(entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range entry.Chunks {
		if ref.Codec == chunk.StagedCodec {
			t.Fatal("recovered job not uploaded")
		}
	}
	if x.raw.Stats().DirtyBytes != 0 {
		t.Fatal("recovered raw pins leaked")
	}
}

func TestStaleUploadCannotUndoOverwriteTruncateOrRename(t *testing.T) {
	gate := make(chan struct{})
	algorithm := &gatedCodec{Codec: codec.Raw{}, gate: gate, entered: make(chan struct{}, 1)}
	x := openStageFixture(t, t.TempDir(), algorithm, backend.NewMemory(), 32<<10)
	defer x.close(t)
	h := stageHandle(t, x, "before")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	want := bytes.Repeat([]byte("A"), 3*1024)
	if err := h.writeBuffered(ctx, want, 0); err != nil {
		t.Fatal(err)
	}
	if status := h.Fsync(ctx, 0); status != 0 {
		t.Fatal(status)
	}
	select {
	case <-algorithm.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	other := &Handle{node: h.node}
	if err := other.writeBuffered(ctx, bytes.Repeat([]byte("B"), 512), 0); err != nil {
		t.Fatal(err)
	}
	copy(want[:512], bytes.Repeat([]byte("B"), 512))
	if err := x.ns.Rename(ctx, h.node.Entry.Inode, 1, "after"); err != nil {
		t.Fatal(err)
	}
	setSize := func(size uint64) {
		in := &fuse.SetAttrIn{}
		in.Valid = fuse.FATTR_SIZE
		in.Size = size
		if status := h.node.Setattr(ctx, h, in, &fuse.AttrOut{}); status != 0 {
			t.Fatal(status)
		}
	}
	setSize(1400)
	setSize(2500)
	want = append(append([]byte(nil), want[:1400]...), make([]byte, 1100)...)
	if status := h.Fsync(ctx, 0); status != 0 {
		t.Fatal(status)
	}
	if got := stageRead(t, other, len(want), 0); !bytes.Equal(got, want) {
		t.Fatal("dirty overwrite/truncate read mismatch")
	}
	close(gate)
	if err := x.f.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	entry, err := x.ns.Lookup(1, "after")
	if err != nil {
		t.Fatal(err)
	}
	if entry.Size != 2500 {
		t.Fatalf("old task restored size %d", entry.Size)
	}
	if got := stageRead(t, other, len(want), 0); !bytes.Equal(got, want) {
		t.Fatal("old task restored stale data")
	}
	if x.raw.Stats().DirtyBytes != 0 {
		t.Fatal("superseded raw pins leaked")
	}
}

func TestTransientEncodingFailureKeepsRawReadableAndRetries(t *testing.T) {
	algorithm := &gatedCodec{Codec: codec.Raw{}, entered: make(chan struct{}, 1)}
	algorithm.fail.Store(true)
	x := openStageFixture(t, t.TempDir(), algorithm, backend.NewMemory(), 32<<10)
	defer x.close(t)
	h := stageHandle(t, x, "retry")
	want := bytes.Repeat([]byte("R"), 1024)
	if err := h.writeBuffered(context.Background(), want, 0); err != nil {
		t.Fatal(err)
	}
	if status := h.Fsync(context.Background(), 0); status != 0 {
		t.Fatal(status)
	}
	select {
	case <-algorithm.entered:
	case <-time.After(time.Second):
		t.Fatal("encoder never ran")
	}
	if got := stageRead(t, h, len(want), 0); !bytes.Equal(got, want) {
		t.Fatal("failed upload lost raw data")
	}
	algorithm.fail.Store(false)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := x.f.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if x.raw.Stats().DirtyBytes != 0 {
		t.Fatal("retry did not release dirty data")
	}
}

func TestConcurrentOutOfOrderWritesSealEachChunkOnce(t *testing.T) {
	gate := make(chan struct{})
	x := openStageFixture(t, t.TempDir(), &gatedCodec{Codec: codec.Raw{}, gate: gate}, backend.NewMemory(), 32<<10)
	defer x.close(t)
	x.f.stagedBufferLimit = 16
	h := stageHandle(t, x, "unordered")
	want := make([]byte, 2048)
	var wg sync.WaitGroup
	for _, index := range []int{7, 0, 5, 2, 6, 3, 4, 1} {
		part := bytes.Repeat([]byte{byte(index + 1)}, 256)
		copy(want[index*256:], part)
		wg.Add(1)
		go func(index int, part []byte) {
			defer wg.Done()
			if err := h.writeBuffered(context.Background(), part, int64(index*256)); err != nil {
				t.Error(err)
			}
		}(index, part)
	}
	wg.Wait()
	if status := h.Fsync(context.Background(), 0); status != 0 {
		t.Fatal(status)
	}
	if stats := x.f.StatsSnapshot(); stats.QueueSubmittedJobs != 2 || stats.WriteBufferBytes != 0 {
		t.Fatalf("partial or duplicate seals: %+v", stats)
	}
	if got := stageRead(t, h, len(want), 0); !bytes.Equal(got, want) {
		t.Fatal("unordered write data mismatch")
	}
	close(gate)
}

func TestRawQueueReadAndFsyncUnderDirtyCachePressure(t *testing.T) {
	gate := make(chan struct{})
	x := openStageFixture(t, t.TempDir(), &gatedCodec{Codec: codec.Raw{}, gate: gate}, backend.NewMemory(), 1024)
	defer x.close(t)
	h := stageHandle(t, x, "pressure")
	if err := h.writeBuffered(context.Background(), bytes.Repeat([]byte("A"), 1024), 0); err != nil {
		t.Fatal(err)
	}
	if status := h.Fsync(context.Background(), 0); status != 0 {
		t.Fatal(status)
	}
	second := bytes.Repeat([]byte("B"), 1024)
	if err := h.writeBuffered(context.Background(), second, 1024); err != nil {
		t.Fatal(err)
	}
	if got := stageRead(t, h, 1024, 1024); !bytes.Equal(got, second) {
		t.Fatal("raw queue lost read visibility")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := h.flushStaged(ctx, true, false); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("fsync bypassed full dirty cache: %v", err)
	}
	close(gate)
	ctx, cancel = context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := x.f.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if got := stageRead(t, h, 1024, 0); !bytes.Equal(got, bytes.Repeat([]byte("A"), 1024)) {
		t.Fatal("backend read after raw eviction mismatch")
	}
	if stats := x.f.StatsSnapshot(); stats.RawPendingJobs != 0 || stats.RawErrors != 0 || stats.WriteBufferBytes != 0 {
		t.Fatalf("raw queue ownership leaked: %+v", stats)
	}
}
