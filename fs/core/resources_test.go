package core

import (
	"context"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestLiveQuotaReductionPreservesOpenFileAndUsage(t *testing.T) {
	ctx := context.Background()
	ns, err := meta.OpenNamespace(ctx, meta.NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	fs, err := New(Config{Namespace: ns, Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}}, ChunkSize: 4096, Workers: 1, WriteQueue: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()
	file, err := fs.CreateFile(ctx, 1, "existing", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close(ctx)
	if _, err = file.WriteAt(ctx, []byte("1234"), 0); err != nil {
		t.Fatal(err)
	}
	if err = file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	if err = fs.SetResourceLimits(2, 0, 0); err != nil {
		t.Fatal(err)
	}
	if _, err = file.WriteAt(ctx, []byte("5"), 4); err == nil {
		t.Fatal("growth above new quota accepted")
	}
	got := make([]byte, 4)
	if _, err = file.ReadAt(ctx, got, 0); err != nil || string(got) != "1234" {
		t.Fatalf("read after quota reduction: %q %v", got, err)
	}
	if err = file.Truncate(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if _, err = file.WriteAt(ctx, []byte("2"), 1); err != nil {
		t.Fatal(err)
	}
	if err = fs.SetResourceLimits(-1, 0, 0); err == nil {
		t.Fatal("negative limit accepted")
	}
}

func TestResourceResizePreservesExplicitRawBudget(t *testing.T) {
	x := openStageFixture(t, t.TempDir(), codec.Raw{}, backend.NewMemory(), 16<<10)
	defer x.close(t)
	if err := x.f.SetResourceLimits(0, 32<<10, 0, 8<<10); err != nil {
		t.Fatal(err)
	}
	if got := x.raw.Stats().CapacityBytes; got != 8<<10 {
		t.Fatalf("raw capacity = %d, want explicit 8192", got)
	}
	for _, limit := range []int64{-1, 0, 32 << 10} {
		if err := x.f.SetResourceLimits(0, 32<<10, 0, limit); err == nil {
			t.Fatalf("invalid raw limit %d accepted", limit)
		}
		if got := x.raw.Stats().CapacityBytes; got != 8<<10 {
			t.Fatalf("invalid resize changed raw capacity to %d", got)
		}
	}
}
