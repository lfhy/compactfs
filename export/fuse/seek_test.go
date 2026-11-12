package fuse

import (
	"context"
	"math"
	"path/filepath"
	"syscall"
	"testing"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

func TestSeekEOFThroughRawBridge(t *testing.T) {
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(engine, func(t *testing.T) {
			_, raw := metadataFixture(t, option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: engine, CacheBytes: 8 << 20}))
			out := gofuse.CreateOut{}
			if status := raw.Create(nil, &gofuse.CreateIn{InHeader: gofuse.InHeader{NodeId: 1}, Mode: 0o600}, "empty", &out); status != 0 {
				t.Fatal(status)
			}
			defer raw.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: out.NodeId}, Fh: out.Fh})
			for _, whence := range []uint32{3, 4} {
				for _, off := range []uint64{0, 1} {
					result := gofuse.LseekOut{}
					if status := raw.Lseek(nil, &gofuse.LseekIn{InHeader: gofuse.InHeader{NodeId: out.NodeId}, Fh: out.Fh, Offset: off, Whence: whence}, &result); status != gofuse.Status(syscall.ENXIO) {
						t.Fatalf("empty offset=%d whence=%d: got %d/%v, want ENXIO", off, whence, result.Offset, status)
					}
				}
			}
		})
	}
}

func TestSeekUsesPendingAndUnlinkedOpenFile(t *testing.T) {
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(engine, func(t *testing.T) {
			root, _ := metadataFixture(t, option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: engine, CacheBytes: 8 << 20}))
			ctx := context.Background()
			_, opened, _, status := root.Create(ctx, "file", 0, 0o600, &gofuse.EntryOut{})
			if status != 0 {
				t.Fatal(status)
			}
			handle := opened.(*Handle)
			seeker, ok := any(handle).(fusefs.FileLseeker)
			if !ok {
				t.Fatal("opened FUSE handle does not implement FileLseeker")
			}
			defer handle.Release(ctx)
			if count, status := handle.Write(ctx, []byte("end"), 4096); status != 0 || count != 3 {
				t.Fatalf("pending write: count=%d status=%v", count, status)
			}
			stored, err := fixtureStorage(root).Namespace().Get(handle.file.Inode())
			if err != nil || stored.Size != 0 || len(stored.Chunks) != 0 {
				t.Fatalf("write did not remain pending: %+v err=%v", stored, err)
			}
			assertSeek := func(off uint64, whence uint32, want uint64, wantStatus syscall.Errno) {
				t.Helper()
				if got, status := seeker.Lseek(ctx, off, whence); got != want || status != wantStatus {
					t.Fatalf("offset=%d whence=%d: got %d/%v, want %d/%v", off, whence, got, status, want, wantStatus)
				}
			}
			assertSeek(0, 3, 0, 0) // Conservative all-data policy includes implicit zero gaps.
			assertSeek(0, 4, 4099, 0)
			assertSeek(4096, 3, 4096, 0)
			assertSeek(4098, 4, 4099, 0)
			for _, whence := range []uint32{3, 4} {
				assertSeek(4099, whence, 0, syscall.ENXIO)
				assertSeek(4100, whence, 0, syscall.ENXIO)
			}
			if status := root.Unlink(ctx, "file"); status != 0 {
				t.Fatal(status)
			}
			if entry, err := handle.file.Stat(ctx); err != nil || entry.Nlink != 0 || entry.Size != 4099 {
				t.Fatalf("opened orphan attrs: %+v err=%v", entry, err)
			}
			_, replacement, _, status := root.Create(ctx, "file", 0, 0o600, &gofuse.EntryOut{})
			if status != 0 {
				t.Fatal(status)
			}
			defer replacement.(*Handle).Release(ctx)
			assertSeek(0, 4, 4099, 0)
			assertSeek(4096, 3, 4096, 0)
			if err := handle.file.Truncate(ctx, 0); err != nil {
				t.Fatal(err)
			}
			for _, whence := range []uint32{3, 4} {
				assertSeek(0, whence, 0, syscall.ENXIO)
			}
			assertSeek(math.MaxInt64+1, 3, 0, syscall.EINVAL)
		})
	}
}

type seekStatProbe struct {
	core.DataFile
	entry meta.Entry
	err   error
	calls int
}

func (p *seekStatProbe) Stat(context.Context) (meta.Entry, error) {
	p.calls++
	return p.entry, p.err
}

func TestSeekArgumentAndRequestErrors(t *testing.T) {
	probe := &seekStatProbe{entry: meta.Entry{Size: 9}}
	handle := newHandle(probe)
	ctx := context.Background()
	for _, input := range []struct {
		off    uint64
		whence uint32
	}{{0, 0}, {0, 1}, {0, 2}, {0, 5}, {math.MaxInt64 + 1, 3}, {math.MaxUint64, 4}} {
		if off, status := handle.Lseek(ctx, input.off, input.whence); off != 0 || status != syscall.EINVAL {
			t.Fatalf("invalid offset=%d whence=%d: got %d/%v", input.off, input.whence, off, status)
		}
	}
	if probe.calls != 0 {
		t.Fatal("invalid arguments queried metadata")
	}
	probe.err = syscall.EACCES
	if _, status := handle.Lseek(ctx, 0, 3); status != syscall.EACCES {
		t.Fatalf("Stat permission failure: %v", status)
	}
	probe.err = context.Canceled
	if _, status := handle.Lseek(ctx, 0, 4); status != syscall.EIO {
		t.Fatalf("healthy request/background cancellation: %v", status)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, status := handle.Lseek(canceled, 0, 3); status != syscall.EINTR {
		t.Fatalf("current request cancellation: %v", status)
	}
	probe.err, probe.entry.Size = nil, math.MaxInt64
	if off, status := handle.Lseek(ctx, math.MaxInt64-1, 4); status != 0 || off != math.MaxInt64 {
		t.Fatalf("largest valid size: got %d/%v", off, status)
	}
	for _, whence := range []uint32{3, 4} {
		if _, status := handle.Lseek(ctx, math.MaxInt64, whence); status != syscall.ENXIO {
			t.Fatalf("largest EOF whence=%d: %v", whence, status)
		}
	}
}
