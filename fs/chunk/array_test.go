package chunk_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
)

func TestCompressedChunkAcrossArrayLossAndRepair(t *testing.T) {
	ctx := context.Background()
	members := []backend.ArrayMember{}
	for _, id := range []string{"local-a", "memory-b", "memory-c"} {
		var b backend.Backend = backend.NewMemory()
		if id == "local-a" {
			var err error
			b, err = backend.NewLocal(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
		}
		members = append(members, backend.ArrayMember{ID: id, Backend: b})
	}
	a, err := backend.NewArray(ctx, backend.ArrayOptions{ID: "chunk-test", Level: "raid5", Members: members, TempDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	gzip, err := codec.NewGzip(1)
	if err != nil {
		t.Fatal(err)
	}
	s := &chunk.Store{Backend: a, Codec: gzip}
	raw := bytes.Repeat([]byte("compressed objects are protected after encoding\n"), 10000)
	ref, err := s.Put(ctx, raw)
	if err != nil {
		t.Fatal(err)
	}
	if ref.StoredSize >= ref.RawSize {
		t.Fatal("fixture not compressed")
	}
	again, err := s.Put(ctx, raw)
	if err != nil || again != ref {
		t.Fatalf("dedup ref: %+v %+v %v", ref, again, err)
	}
	// Lose an entire member namespace (including its record/superblock).
	objects, err := members[0].Backend.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, object := range objects {
		if err := members[0].Backend.Delete(ctx, object.Key); err != nil {
			t.Fatal(err)
		}
	}
	var result bytes.Buffer
	if err := s.Get(ctx, ref, &result); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, result.Bytes()) {
		t.Fatal("degraded decode differs")
	}
	key, err := chunk.Key(ref.Hash)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Repair(ctx, key); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Stat(ctx, key); err != nil {
		t.Fatal(err)
	}
}
