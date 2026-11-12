package fuse

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

type statfsAccess struct {
	core.Access
	stats core.FSStats
	err   error
	calls int
}

func (s *statfsAccess) StatFS(context.Context) (core.FSStats, error) {
	s.calls++
	return s.stats, s.err
}

func TestRawStatfsRootAndChildUseSharedProvider(t *testing.T) {
	ctx := context.Background()
	root, raw := metadataFixture(t, option.WithStatFSMode("physical"))
	storage := fixtureStorage(root)
	if _, err := storage.Namespace().Create(ctx, 1, "child", meta.KindFile, 0o644, 0, 0); err != nil {
		t.Fatal(err)
	}
	provider := &statfsAccess{Access: root.FS, stats: core.FSStats{
		TotalBytes: 32768 + 7, FreeBytes: 16384 + 3, AvailableBytes: 8192 + 2,
		Files: 1000, FreeFiles: 900, BlockSize: 4096,
	}}
	root.FS = provider
	child := gofuse.EntryOut{}
	if status := raw.Lookup(nil, &gofuse.InHeader{NodeId: 1}, "child", &child); !status.Ok() {
		t.Fatal(status)
	}
	defer raw.Forget(child.NodeId, 1)
	want := gofuse.StatfsOut{Blocks: 8, Bfree: 4, Bavail: 2, Files: 1000, Ffree: 900,
		Bsize: 4096, Frsize: 4096, NameLen: 255}
	for _, id := range []uint64{1, child.NodeId} {
		out := gofuse.StatfsOut{}
		if status := raw.StatFs(nil, &gofuse.InHeader{NodeId: id}, &out); !status.Ok() || out != want {
			t.Fatalf("inode %d: status=%v out=%+v want=%+v", id, status, out, want)
		}
	}
	if provider.calls != 2 {
		t.Fatalf("capacity provider called %d times", provider.calls)
	}
}

func TestRawStatfsUnknownErrorsAndCancellation(t *testing.T) {
	for _, test := range []struct {
		name     string
		stats    core.FSStats
		err      error
		absent   bool
		cancel   bool
		want     syscall.Errno
		wantCall int
	}{
		{name: "no-optional-interface", absent: true},
		{name: "unsupported", err: backend.ErrNotSupported, wantCall: 1},
		{name: "wrapped-unsupported", err: fmt.Errorf("space: %w", backend.ErrNotSupported), wantCall: 1},
		{name: "io-error", err: fmt.Errorf("space: %w", syscall.EACCES), want: syscall.EACCES, wantCall: 1},
		{name: "generic-error", err: errors.New("capacity query failed"), want: syscall.EIO, wantCall: 1},
		{name: "provider-cancel", err: context.Canceled, want: syscall.EIO, wantCall: 1},
		{name: "request-cancel", cancel: true, want: syscall.EINTR},
		{name: "invalid-block-unit", stats: core.FSStats{TotalBytes: 4096}, want: syscall.EIO, wantCall: 1},
		{name: "invalid-free", stats: core.FSStats{TotalBytes: 1, FreeBytes: 2, BlockSize: 1}, want: syscall.EIO, wantCall: 1},
		{name: "invalid-available", stats: core.FSStats{TotalBytes: 2, FreeBytes: 1, AvailableBytes: 2, BlockSize: 1}, want: syscall.EIO, wantCall: 1},
		{name: "invalid-inodes", stats: core.FSStats{Files: 1, FreeFiles: 2, BlockSize: 4096}, want: syscall.EIO, wantCall: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			root, raw := metadataFixture(t, option.WithStatFSMode("physical"))
			provider := &statfsAccess{Access: root.FS, stats: test.stats, err: test.err}
			if test.absent {
				root.FS = remoteAccess{Access: root.FS}
			} else {
				root.FS = provider
			}
			var cancel <-chan struct{}
			if test.cancel {
				ch := make(chan struct{})
				close(ch)
				cancel = ch
			}
			out := gofuse.StatfsOut{Blocks: 99, Bfree: 88, Bavail: 77, Files: 66, Ffree: 55}
			if status := raw.StatFs(cancel, &gofuse.InHeader{NodeId: 1}, &out); status != gofuse.Status(test.want) {
				t.Fatalf("status %v want %v", status, test.want)
			}
			if out != (gofuse.StatfsOut{Bsize: 4096, Frsize: 4096, NameLen: 255}) {
				t.Fatalf("unknown/error response retained invalid capacity: %+v", out)
			}
			if provider.calls != test.wantCall {
				t.Fatalf("capacity provider called %d times, want %d", provider.calls, test.wantCall)
			}
		})
	}
}

func TestRawStatfsByteQuotaAndOverLimit(t *testing.T) {
	for _, test := range []struct {
		name     string
		initial  int64
		size     int64
		newLimit int64
	}{
		{name: "one-byte", initial: 1, size: 1, newLimit: 1},
		{name: "reduced-below-usage", initial: 4, size: 3, newLimit: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			root, raw := metadataFixture(t, option.WithQuotaBytes(test.initial))
			storage := fixtureStorage(root)
			read := func(total, free uint64) {
				t.Helper()
				out := gofuse.StatfsOut{}
				if status := raw.StatFs(nil, &gofuse.InHeader{NodeId: 1}, &out); !status.Ok() {
					t.Fatal(status)
				}
				want := gofuse.StatfsOut{Blocks: total, Bfree: free, Bavail: free, Bsize: 4096, Frsize: 1, NameLen: 255}
				if out != want {
					t.Fatalf("quota capacity: %+v want %+v", out, want)
				}
			}
			read(uint64(test.initial), uint64(test.initial))
			file, err := storage.CreateFile(ctx, 1, "quota-file", test.size)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := file.Close(ctx); err != nil {
					t.Error(err)
				}
			}()
			read(uint64(test.initial), uint64(test.initial-test.size))
			if err := storage.SetResourceLimits(test.newLimit, 0, 0); err != nil {
				t.Fatal(err)
			}
			read(uint64(test.newLimit), 0)
		})
	}
}

// Unknown physical capacity still has meaningful logical usage once files exist.
func TestRawStatfsDefaultLogicalUnknownBackend(t *testing.T) {
	ctx := context.Background()
	root, raw := metadataFixture(t)
	storage := fixtureStorage(root)
	read := func(used uint64) {
		t.Helper()
		out := gofuse.StatfsOut{}
		if status := raw.StatFs(nil, &gofuse.InHeader{NodeId: 1}, &out); !status.Ok() {
			t.Fatal(status)
		}
		want := gofuse.StatfsOut{Blocks: used, Bsize: 4096, Frsize: 1, NameLen: 255}
		if out != want {
			t.Fatalf("logical usage without physical discovery: %+v want %+v", out, want)
		}
	}
	read(0)
	file, err := storage.CreateFile(ctx, 1, "logical", 123)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := file.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	read(123)
}
