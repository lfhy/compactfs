package option_test

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

func TestArrayAcrossExportsAndIdentity(t *testing.T) {
	for _, kind := range []string{"afero", "fuse", "blk"} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			members := []backend.ArrayMember{{ID: "a", Backend: backend.NewMemory()}, {ID: "b", Backend: backend.NewMemory()}, {ID: "c", Backend: backend.NewMemory()}}
			layout := backend.ArrayOptions{ID: "export-test", Level: "ec", DataShards: 2, ParityShards: 1, Members: members, TempDir: t.TempDir()}
			objects, err := backend.NewArray(ctx, layout)
			if err != nil {
				t.Fatal(err)
			}
			algorithm, err := codec.NewGzip(1)
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "meta.db")
			shared := []option.Option{option.WithChunkSize(testWindow), option.WithSyncBackend(true)}
			storage, closeStorage := openStorage(t, path, objects, algorithm, false, shared)
			write, _, closeExport := openExport(t, kind, storage, true)
			payload := bytes.Repeat([]byte("compressed array data "), 3000)
			if err := write(payload); err != nil {
				t.Fatal(err)
			}
			closeExport()
			closeStorage()
			// No raw or decoded cache survives this reopen. One member is entirely lost.
			layout.Members[0].Backend = backend.NewMemory()
			objects, err = backend.NewArray(ctx, layout)
			if err != nil {
				t.Fatal(err)
			}
			storage, closeStorage = openStorage(t, path, objects, algorithm, false, shared)
			_, read, closeExport := openExport(t, kind, storage, false)
			got, err := read(len(payload))
			if err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("degraded export read: %v", err)
			}
			closeExport()
			closeStorage()
			layout.ID = "different-array"
			for i := range layout.Members {
				layout.Members[i].Backend = backend.NewMemory()
			}
			wrong, err := backend.NewArray(ctx, layout)
			if err != nil {
				t.Fatal(err)
			}
			fs, err := core.New(option.Config{Metadata: &meta.Options{Path: path}, Chunks: &chunk.Store{Backend: wrong, Codec: algorithm}}, shared...)
			if err == nil {
				_ = fs.Close()
				t.Fatal("metadata accepted wrong array identity")
			}
		})
	}
}
