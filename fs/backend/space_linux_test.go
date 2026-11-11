//go:build linux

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

func TestLocalStorageSpaceUsesFilesystemIdentity(t *testing.T) {
	root := t.TempDir()
	a, err := NewLocal(filepath.Join(root, "first"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewLocal(filepath.Join(root, "second"))
	if err != nil {
		t.Fatal(err)
	}
	first, err := a.StorageSpace(context.Background())
	if err != nil || len(first) != 1 {
		t.Fatalf("local query: %+v, %v", first, err)
	}
	second, err := b.StorageSpace(context.Background())
	if err != nil || len(second) != 1 || first[0].ID == "" || first[0].ID != second[0].ID {
		t.Fatalf("same filesystem reported different identities: %+v, %+v, %v", first, second, err)
	}
	var stat unix.Statfs_t
	if err := unix.Statfs(root, &stat); err != nil {
		t.Fatal(err)
	}
	unit := stat.Frsize
	if unit == 0 {
		unit = stat.Bsize
	}
	if first[0].TotalBytes == 0 || first[0].TotalBytes != stat.Blocks*uint64(unit) || first[0].validate() != nil {
		t.Fatalf("filesystem capacity mismatch: %+v, %+v", first, stat)
	}
	view, err := (Prefix{Base: a, Prefix: "objects"}).StorageSpace(context.Background())
	if err != nil || len(view) != 1 || view[0].ID != first[0].ID || view[0].TotalBytes != first[0].TotalBytes {
		t.Fatalf("Prefix changed filesystem identity: %+v, %v", view, err)
	}
	array := newSpaceArray(t, "raid0", a, b)
	spaces, err := array.StorageSpace(context.Background())
	if err != nil || len(spaces) != 1 || spaces[0].TotalBytes != first[0].TotalBytes {
		t.Fatalf("same filesystem counted twice through real Local members: %+v, %v", spaces, err)
	}
}

func TestLocalSpaceConversionUsesAllocationFragments(t *testing.T) {
	stat := unix.Statfs_t{Bsize: 4096, Frsize: 1024, Blocks: 100, Bfree: 40, Bavail: 30, Files: 10, Ffree: 8}
	identity := unix.Stat_t{Dev: 123}
	space, err := localSpaceFromStat(identity, stat)
	if err != nil || space.TotalBytes != 100*1024 || space.FreeBytes != 40*1024 || space.AvailableBytes != 30*1024 || space.Files != 10 || space.FreeFiles != 8 {
		t.Fatalf("used preferred I/O size instead of allocation fragment size: %+v, %v", space, err)
	}
	stat.Frsize = 0
	space, err = localSpaceFromStat(identity, stat)
	if err != nil || space.TotalBytes != 100*4096 {
		t.Fatalf("missing fragment size did not fall back to block size: %+v, %v", space, err)
	}
	for _, test := range []unix.Statfs_t{
		{Bsize: 4096, Frsize: -1},
		{Bsize: -1, Frsize: 4096},
		{},
		{Bsize: 4096, Frsize: 4096, Blocks: math.MaxUint64},
		{Bsize: 4096, Frsize: 4096, Blocks: 10, Bfree: 11},
		{Bsize: 4096, Frsize: 4096, Blocks: 10, Bfree: 5, Bavail: math.MaxUint64},
	} {
		if space, err := localSpaceFromStat(identity, test); err == nil {
			t.Fatalf("invalid/overflowing statfs accepted: %+v -> %+v", test, space)
		}
	}
}

func TestLocalStorageSpaceFailuresAndCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	missing := &Local{Root: filepath.Join(t.TempDir(), "missing")}
	if spaces, err := missing.StorageSpace(ctx); !errors.Is(err, context.Canceled) || len(spaces) != 0 {
		t.Fatalf("canceled query opened missing directory: %+v, %v", spaces, err)
	}
	if spaces, err := missing.StorageSpace(context.Background()); !errors.Is(err, os.ErrNotExist) || len(spaces) != 0 {
		t.Fatalf("missing directory: %+v, %v", spaces, err)
	}
	file := filepath.Join(t.TempDir(), "regular-file")
	if err := os.WriteFile(file, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if spaces, err := (&Local{Root: file}).StorageSpace(context.Background()); !errors.Is(err, syscall.ENOTDIR) || len(spaces) != 0 {
		t.Fatalf("non-directory root: %+v, %v", spaces, err)
	}
}

func TestSpaceByteConversionRejectsOverflow(t *testing.T) {
	for _, test := range []struct {
		blocks, blockSize uint64
	}{
		{1, 0},
		{math.MaxUint64, 4096},
		{math.MaxUint64/4096 + 1, 4096},
	} {
		if _, err := spaceBytes(test.blocks, test.blockSize); !errors.Is(err, syscall.EOVERFLOW) {
			t.Fatalf("accepted overflowing/zero block size %+v: %v", test, err)
		}
	}
	if bytes, err := spaceBytes(math.MaxUint64/4096, 4096); err != nil || bytes != math.MaxUint64/4096*4096 {
		t.Fatalf("valid boundary rejected: %d, %v", bytes, err)
	}
}
