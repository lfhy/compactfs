package option_test

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/option"
)

type statFSBackend struct{ *backend.Memory }

func (*statFSBackend) StorageSpace(context.Context) ([]backend.Space, error) {
	return []backend.Space{{ID: "shared-test-pool", TotalBytes: 8 << 20, FreeBytes: 6 << 20, AvailableBytes: 5 << 20}}, nil
}

func TestStatFSModeAcrossExports(t *testing.T) {
	ctx := context.Background()
	data := bytes.Repeat([]byte("capacity"), testWindow/4)
	for _, mode := range []string{"logical", "physical"} {
		shared := []option.Option{
			option.WithChunkSize(testWindow), option.WithWorkers(1), option.WithWriteQueue(2),
			option.WithRead(option.ReadConfig{}), option.WithSyncBackend(true),
			option.WithQuotaBytes(1 << 20), option.WithStatFSMode(mode),
		}
		for _, kind := range []string{"afero", "fuse", "blk"} {
			t.Run(mode+"/"+kind, func(t *testing.T) {
				objects := &statFSBackend{Memory: backend.NewMemory()}
				storage, _ := openStorage(t, filepath.Join(t.TempDir(), "metadata"), objects, codec.Raw{}, false, shared)
				write, _, _ := openExport(t, kind, storage, true)
				if err := write(data); err != nil {
					t.Fatal(err)
				}
				stats, err := storage.StatFS(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if mode == "logical" {
					if stats.TotalBytes != 1<<20 || stats.FreeBytes != 1<<20-uint64(len(data)) || stats.AvailableBytes != stats.FreeBytes {
						t.Fatalf("shared logical accounting: %+v", stats)
					}
				} else if stats.TotalBytes != 8<<20 || stats.FreeBytes != 6<<20 || stats.AvailableBytes != 5<<20 {
					t.Fatalf("shared physical mode was hidden by logical quota: %+v", stats)
				}
			})
		}
	}
}
