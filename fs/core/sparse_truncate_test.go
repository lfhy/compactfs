package core

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestSparseTruncatePreservesImplicitZerosAfterReopen(t *testing.T) {
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		for _, staged := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/staging=%t", engine, staged), func(t *testing.T) {
				ctx := context.Background()
				root := t.TempDir()
				options := meta.Options{Engine: engine, Path: filepath.Join(root, "metadata"), CacheBytes: 8 << 20}
				rawRoot := ""
				if staged {
					rawRoot = filepath.Join(root, "raw")
				}
				objects := backend.NewMemory()
				storage, closeStorage := openAttributesMetadataFS(t, options, objects, rawRoot)
				const chunkSize = 4096
				cases := []struct {
					name   string
					prefix []byte
					sizes  []int64
				}{
					{"short-tail", []byte("prefix"), []int64{2048, 1024}},
					{"remote-hole", []byte("prefix"), []int64{4 * chunkSize, 3*chunkSize - 1}},
					{"all-holes", nil, []int64{4 * chunkSize, 3*chunkSize - 1}},
					{"discard-tail", bytes.Repeat([]byte("x"), 2*chunkSize+777), []int64{19, 4 * chunkSize, 3*chunkSize - 1}},
				}
				want := make(map[string][]byte)
				for _, test := range cases {
					file, err := storage.CreateFile(ctx, 1, test.name, 0)
					if err != nil {
						t.Fatal(err)
					}
					if _, err := file.WriteAt(ctx, test.prefix, 0); err != nil {
						t.Fatal(err)
					}
					if err := file.Sync(ctx, true); err != nil {
						t.Fatal(err)
					}
					data := bytes.Clone(test.prefix)
					for _, size := range test.sizes {
						if err := file.Truncate(ctx, size); err != nil {
							t.Fatalf("%s truncate to %d: %v", test.name, size, err)
						}
						next := make([]byte, size)
						copy(next, data)
						data = next
						got := make([]byte, size)
						if n, err := file.ReadAt(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, data) {
							t.Fatalf("%s size %d: n=%d err=%v equal=%t", test.name, size, n, err, bytes.Equal(got, data))
						}
					}
					want[test.name] = data
					if err := file.Close(ctx); err != nil {
						t.Fatal(err)
					}
				}
				if err := closeStorage(); err != nil {
					t.Fatal(err)
				}
				storage, _ = openAttributesMetadataFS(t, options, objects, rawRoot)
				for name, data := range want {
					file, err := storage.OpenFile(ctx, 1, name)
					if err != nil {
						t.Fatal(err)
					}
					// Extending after a database reopen must not resurrect the
					// original physical tail removed by an earlier truncation.
					data = append(data, make([]byte, chunkSize)...)
					if err := file.Truncate(ctx, int64(len(data))); err != nil {
						t.Fatal(err)
					}
					got := make([]byte, len(data))
					if n, err := file.ReadAt(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, data) {
						t.Fatalf("%s reopened: n=%d err=%v equal=%t", name, n, err, bytes.Equal(got, data))
					}
					if err := file.Close(ctx); err != nil {
						t.Fatal(err)
					}
				}
			})
		}
	}
}
