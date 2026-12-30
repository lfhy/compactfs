//go:build darwin

package backend

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

// 使用真实临时目录交叉验证总量与容量池身份。可用字节随宿主机负载变化。
func TestDarwinLocalStorageSpace(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()
	a, err := NewLocal(filepath.Join(root, "one"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewLocal(filepath.Join(root, "two"))
	if err != nil {
		t.Fatal(err)
	}
	var stat unix.Statfs_t
	if err := unix.Statfs(root, &stat); err != nil {
		t.Fatal(err)
	}
	first, err := a.StorageSpace(ctx)
	if err != nil || len(first) != 1 {
		t.Fatalf("query: %v %v", first, err)
	}
	s := first[0]
	if s.validate() != nil || s.TotalBytes == 0 || s.TotalBytes != stat.Blocks*uint64(stat.Bsize) {
		t.Fatalf("capacity: %+v", s)
	}
	second, err := (Prefix{Base: b, Prefix: "pool"}).StorageSpace(ctx)
	if err != nil || len(second) != 1 || second[0].ID != s.ID {
		t.Fatalf("identity: %v %v", second, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := a.StorageSpace(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
	if err := os.Remove(a.Root); err != nil {
		t.Fatal(err)
	}
	if _, err := a.StorageSpace(ctx); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing: %v", err)
	}
	if err := os.WriteFile(a.Root, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := a.StorageSpace(ctx); !errors.Is(err, syscall.ENOTDIR) {
		t.Fatalf("wrong type: %v", err)
	}
}

// Darwin 的 Iosize 是首选传输长度，容量必须使用 Bsize 所表示的分配单位。
func TestDarwinStorageSpaceBlockUnits(t *testing.T) {
	in := unix.Statfs_t{Bsize: 4096, Iosize: 65536, Blocks: 100, Bfree: 40, Bavail: 30, Files: 1000, Ffree: 810}
	s, err := localSpaceFromStat(unix.Stat_t{Dev: 5}, in)
	if err != nil || s.TotalBytes != 409600 || s.FreeBytes != 163840 || s.AvailableBytes != 122880 || s.Files != 1000 || s.FreeFiles != 810 {
		t.Fatalf("bad unit: %+v %v", s, err)
	}
	for _, st := range []unix.Statfs_t{
		{}, {Bsize: 4096, Blocks: math.MaxUint64}, {Bsize: 1, Blocks: 5, Bfree: 6}, {Bsize: 1, Blocks: 8, Bfree: 5, Bavail: 6}, {Bsize: 1, Files: 1, Ffree: 2},
	} {
		if _, e := localSpaceFromStat(unix.Stat_t{}, st); e == nil {
			t.Fatalf("accepted invalid counters: %v", st)
		}
	}
}
