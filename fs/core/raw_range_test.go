package core

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
)

func TestLocalRawReadFDWorksWithAndWithoutWriteback(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprint(staged), func(t *testing.T) {
			b, err := backend.NewLocal(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			f, entry := newReadFixture(t, staged, b)
			file, err := f.OpenData(context.Background(), entry.Inode)
			if err != nil {
				t.Fatal(err)
			}
			result, status := file.(*File).ReadBorrowed(context.Background(), make([]byte, 256), 100)
			if status != 0 {
				t.Fatal(status)
			}
			defer result.Done()
			if _, ok := result.(*FileReadResult); !ok {
				t.Fatalf("local raw range materialized whole chunk: %T", result)
			}
			if status := file.Release(context.Background()); status != 0 {
				t.Fatal(status)
			}
			key, _ := chunk.Key(entry.Chunks[0].Hash)
			if err = b.Delete(context.Background(), key); err != nil {
				t.Fatal(err)
			}
			got, readStatus := result.Bytes(make([]byte, 256))
			if readStatus != 0 || !bytes.Equal(got, bytes.Repeat([]byte("A"), 256)) {
				t.Fatalf("fd reply lifetime: %v", readStatus)
			}
			if m := f.chunks.Metrics(); m.BackendRangeOps != 1 || m.BackendRangeBytes != 256 || m.DecodeOps != 0 {
				t.Fatalf("whole chunk fetched: %+v", m)
			}
		})
	}
}
