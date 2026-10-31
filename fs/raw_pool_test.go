package fs

import (
	"bytes"
	"context"
	"testing"

	"github.com/lfhy/compactfs/backend"
	"github.com/lfhy/compactfs/codec"
)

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
