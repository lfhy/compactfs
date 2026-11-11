package core

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

type spaceBackend struct {
	backend.Backend
	pools []backend.Space
	err   error
	calls int
}

func (b *spaceBackend) StorageSpace(context.Context) ([]backend.Space, error) {
	b.calls++
	return b.pools, b.err
}

func spaceFixture(t *testing.T, objects backend.Backend, quotaBytes int64, modes ...string) *FileSystem {
	t.Helper()
	ns, err := meta.OpenNamespace(context.Background(), meta.NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	mode := "logical"
	if len(modes) > 0 {
		mode = modes[0]
	}
	f, err := New(Config{StatFSMode: mode, Namespace: ns, Chunks: &chunk.Store{Backend: objects, Codec: codec.Raw{}}, QuotaBytes: quotaBytes, Workers: 1, WriteQueue: 2, Read: &ReadConfig{}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	})
	return f
}

func TestStatFSPhysicalPoolsAndErrors(t *testing.T) {
	sentinel := errors.New("capacity service unavailable")
	tests := []struct {
		name    string
		pools   []backend.Space
		failure error
		want    FSStats
		wantErr error
	}{
		{name: "distinct-and-shared-pools", pools: []backend.Space{
			{ID: "one", TotalBytes: 16384, FreeBytes: 8192, AvailableBytes: 4096, Files: 20, FreeFiles: 10},
			{ID: "two", TotalBytes: 8192, FreeBytes: 4096, AvailableBytes: 2048, Files: 30, FreeFiles: 20},
			{ID: "one", TotalBytes: 16384, FreeBytes: 4096, AvailableBytes: 2048, Files: 20, FreeFiles: 9},
		}, want: FSStats{TotalBytes: 24576, FreeBytes: 8192, AvailableBytes: 4096, Files: 50, FreeFiles: 29, BlockSize: 4096}},
		{name: "empty-is-unknown", wantErr: backend.ErrNotSupported},
		{name: "unsupported", failure: backend.ErrNotSupported, wantErr: backend.ErrNotSupported},
		{name: "failure-not-partial-capacity", pools: []backend.Space{{ID: "one", TotalBytes: 8192}}, failure: sentinel, wantErr: sentinel},
		{name: "missing-pool-id", pools: []backend.Space{{TotalBytes: 8192}}, wantErr: syscall.EIO},
		{name: "free-exceeds-total", pools: []backend.Space{{ID: "one", TotalBytes: 8192, FreeBytes: 8193}}, wantErr: syscall.EIO},
		{name: "available-exceeds-free", pools: []backend.Space{{ID: "one", TotalBytes: 8192, FreeBytes: 4096, AvailableBytes: 4097}}, wantErr: syscall.EIO},
		{name: "free-inodes-exceed-total", pools: []backend.Space{{ID: "one", Files: 1, FreeFiles: 2}}, wantErr: syscall.EIO},
		{name: "byte-overflow", pools: []backend.Space{{ID: "one", TotalBytes: math.MaxUint64}, {ID: "two", TotalBytes: 1}}, wantErr: syscall.EOVERFLOW},
		{name: "inode-overflow", pools: []backend.Space{{ID: "one", Files: math.MaxUint64}, {ID: "two", Files: 1}}, wantErr: syscall.EOVERFLOW},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			objects := &spaceBackend{Backend: backend.NewMemory(), pools: test.pools, err: test.failure}
			f := spaceFixture(t, objects, 0, "physical")
			got, err := f.StatFS(context.Background())
			if !errors.Is(err, test.wantErr) || got != test.want {
				t.Fatalf("StatFS=%+v %v; want %+v %v", got, err, test.want, test.wantErr)
			}
		})
	}
	f := spaceFixture(t, backend.NewMemory(), 0, "physical")
	if _, err := f.StatFS(context.Background()); !errors.Is(err, backend.ErrNotSupported) {
		t.Fatal("invented memory backend capacity", err)
	}
}

func TestStatFSLogicalQuotaAndLiveReduction(t *testing.T) {
	ctx := context.Background()
	objects := &spaceBackend{Backend: backend.NewMemory(), err: errors.New("physical capacity must not be queried for a logical quota")}
	f := spaceFixture(t, objects, 3)
	file, err := f.CreateFile(ctx, 1, "sparse", 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	got, err := f.StatFS(ctx)
	if err != nil || got != (FSStats{TotalBytes: 3, FreeBytes: 1, AvailableBytes: 1, BlockSize: 1}) {
		t.Fatal(got, err)
	}
	if err := f.SetResourceLimits(1, 0, 0); err != nil {
		t.Fatal(err)
	}
	got, err = f.StatFS(ctx)
	if err != nil || got != (FSStats{TotalBytes: 1, BlockSize: 1}) {
		t.Fatal("quota reduction underflow", got, err)
	}
	if err := f.Remove(ctx, file.Inode()); err != nil {
		t.Fatal(err)
	}
	got, err = f.StatFS(ctx)
	if err != nil || got != (FSStats{TotalBytes: 1, FreeBytes: 1, AvailableBytes: 1, BlockSize: 1}) {
		t.Fatal("quota release", got, err)
	}
	if objects.calls != 0 {
		t.Fatal("mixed logical and physical capacity", objects.calls)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := f.StatFS(canceled); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := f.SetResourceLimits(0, 0, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := f.StatFS(ctx); err == nil || objects.calls != 1 {
		t.Fatal("unlimited quota must use physical provider", err, objects.calls)
	}
}

func TestStatFSDefaultLogicalUsageAndExplicitPhysicalView(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"", "logical", "physical"} {
		t.Run("mode="+mode, func(t *testing.T) {
			objects := &spaceBackend{Backend: backend.NewMemory(), pools: []backend.Space{{ID: "one", TotalBytes: 1 << 20, FreeBytes: 1 << 19, AvailableBytes: (1 << 19) - 4096, Files: 100, FreeFiles: 50}}}
			f := spaceFixture(t, objects, 0, mode)
			file, err := f.CreateFile(ctx, 1, "sparse-logical-size", 4097)
			if err != nil {
				t.Fatal(err)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			got, err := f.StatFS(ctx)
			want := FSStats{TotalBytes: 4097 + (1 << 19), FreeBytes: 1 << 19, AvailableBytes: (1 << 19) - 4096, BlockSize: 1}
			if mode == "physical" {
				want = FSStats{TotalBytes: 1 << 20, FreeBytes: 1 << 19, AvailableBytes: (1 << 19) - 4096, Files: 100, FreeFiles: 50, BlockSize: 4096}
			}
			if err != nil || got != want {
				t.Fatal(mode, got, err, want)
			}
			// Physical mode must remain a physical view even with a logical quota.
			if mode == "physical" {
				if err := f.SetResourceLimits(8192, 0, 0); err != nil {
					t.Fatal(err)
				}
				got, err = f.StatFS(ctx)
				if err != nil || got != want {
					t.Fatal("quota hid physical space", got, err)
				}
			}
		})
	}
	f := spaceFixture(t, backend.NewMemory(), 0)
	file, err := f.CreateFile(ctx, 1, "unknown-backend", 4097)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if got, err := f.StatFS(ctx); err != nil || got != (FSStats{TotalBytes: 4097, BlockSize: 1}) {
		t.Fatal("unknown backend lost logical usage", got, err)
	}
}

func TestStatFSModeRejectsUnknownBeforeCreatingMetadata(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metadata")
	_, err := New(Config{Metadata: &meta.Options{Path: path}, Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}}, StatFSMode: "invalid"})
	if err == nil {
		t.Fatal("accepted invalid display mode")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("invalid display mode created metadata", err)
	}
}
