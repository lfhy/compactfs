package fs

import (
	"bytes"
	"context"
	"testing"

	"github.com/lfhy/compactfs/backend"
	"github.com/lfhy/compactfs/chunk"
	"github.com/lfhy/compactfs/codec"
)

func poisonRawPool(t *testing.T, x *stageFixture) {
	t.Helper()
	raw, mapped, _, err := x.f.rawBuffers.get()
	if err != nil {
		t.Fatal(err)
	}
	for i := range raw {
		raw[i] = 0xa5
	}
	x.f.rawBuffers.put(raw, mapped)
}

func TestFullOutOfOrderOverwriteSkipsPooledBufferZeroing(t *testing.T) {
	x := openStageFixture(t, t.TempDir(), codec.Raw{}, backend.NewMemory(), 32<<10)
	defer x.close(t)
	// Keep the partial chunk mutable; the fixture's default one-buffer limit
	// deliberately forces an early checkpoint after every partial write.
	x.f.stagedBufferLimit = 8
	poisonRawPool(t, x)
	h := stageHandle(t, x, "overwrite")
	want := bytes.Repeat([]byte("abcd"), 256)
	for _, offset := range []int{768, 256, 0, 512} {
		if err := h.writeBuffered(context.Background(), want[offset:offset+256], int64(offset)); err != nil {
			t.Fatal(err)
		}
	}
	if status := h.Fsync(context.Background(), 0); status != 0 {
		t.Fatal(status)
	}
	if got := stageRead(t, h, len(want), 0); !bytes.Equal(got, want) {
		t.Fatal("out-of-order overwrite exposed stale pooled bytes")
	}
	if n := x.f.StatsSnapshot().WriteBufferZeroBytes; n != 0 {
		t.Fatalf("fully overwritten buffer was cleared: %d bytes", n)
	}
}

func TestSparsePendingReadInitializesOnlyUnwrittenRanges(t *testing.T) {
	x := openStageFixture(t, t.TempDir(), codec.Raw{}, backend.NewMemory(), 32<<10)
	defer x.close(t)
	x.f.stagedBufferLimit = 8
	poisonRawPool(t, x)
	h := stageHandle(t, x, "holes")
	want := make([]byte, 704)
	copy(want[500:], []byte("middle"))
	copy(want[700:], []byte("tail"))
	for _, part := range []struct {
		off  int64
		data string
	}{{700, "tail"}, {500, "middle"}} {
		if err := h.writeBuffered(context.Background(), []byte(part.data), part.off); err != nil {
			t.Fatal(err)
		}
	}
	// Read before flush; pending buffers must be as safe as durable files.
	if got := stageRead(t, h, len(want), 0); !bytes.Equal(got, want) {
		t.Fatal("pending read exposed stale pool contents")
	}
	if n := x.f.StatsSnapshot().WriteBufferZeroBytes; n != 694 {
		t.Fatalf("zeroed %d bytes, want only the 694 unwritten bytes", n)
	}
	if status := h.Fsync(context.Background(), 0); status != 0 {
		t.Fatal(status)
	}
	if got := stageRead(t, h, len(want), 0); !bytes.Equal(got, want) {
		t.Fatal("sparse flush changed initialized data")
	}
}

func TestStagedGapInitializationHandlesOverlappingCoverage(t *testing.T) {
	x := openStageFixture(t, t.TempDir(), codec.Raw{}, backend.NewMemory(), 32<<10)
	defer x.close(t)
	p := &pendingChunk{raw: bytes.Repeat([]byte{0xa5}, 1024), initialized: 100,
		coverage: []chunk.Span{{Start: 50, End: 200}, {Start: 250, End: 400}, {Start: 700, End: 900}}}
	x.f.initializeStaged(p, 800)
	for i, b := range p.raw {
		cleared := i >= 200 && i < 250 || i >= 400 && i < 700
		if cleared && b != 0 || !cleared && b != 0xa5 {
			t.Fatalf("incorrect gap initialization at %d", i)
		}
	}
	x.f.initializeStaged(p, 1024)
	if n := x.f.StatsSnapshot().WriteBufferZeroBytes; n != 474 {
		t.Fatalf("gap clearing changed on incremental reads: %d", n)
	}
}

func TestReusedRawBufferDoesNotExposePreviousFileBytes(t *testing.T) {
	x := openStageFixture(t, t.TempDir(), codec.Raw{}, backend.NewMemory(), 32<<10)
	defer x.close(t)
	first := stageHandle(t, x, "first")
	ctx := context.Background()
	if err := first.writeBuffered(ctx, bytes.Repeat([]byte{0xa5}, 1024), 0); err != nil {
		t.Fatal(err)
	}
	if status := first.Fsync(ctx, 0); status != 0 {
		t.Fatal(status)
	}
	second := stageHandle(t, x, "sparse")
	if err := second.writeBuffered(ctx, []byte("tail"), 700); err != nil {
		t.Fatal(err)
	}
	if status := second.Fsync(ctx, 0); status != 0 {
		t.Fatal(status)
	}
	want := make([]byte, 704)
	copy(want[700:], []byte("tail"))
	if got := stageRead(t, second, len(want), 0); !bytes.Equal(got, want) {
		t.Fatal("sparse holes exposed data from the previously pooled chunk")
	}
	if stats := x.f.StatsSnapshot(); stats.WriteBufferReuses == 0 || stats.WriteBufferAllocations != 1 {
		t.Fatalf("raw buffer was not reused: %+v", stats)
	}
}
