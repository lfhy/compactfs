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
