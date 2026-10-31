//go:build linux

package fs

import (
	"bytes"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/hanwen/go-fuse/v2/splice"
)

func TestCachedReadSpliceCapacity(t *testing.T) {
	if !splice.Resizable() {
		t.Skip("splice unavailable")
	}
	size := splice.MaxPipeSize()
	if size > 16<<20 || size < 4*os.Getpagesize() {
		t.Skip("unusual host pipe limit")
	}
	raw := bytes.Repeat([]byte("cache"), (size+100)/5+1)
	for _, test := range []struct {
		name   string
		size   int
		offset int64
		closed bool
	}{
		{name: "small-fd", size: os.Getpagesize(), offset: 7},
		{name: "large-copy", size: size, offset: 13},
		{name: "short-read", size: size, offset: int64(len(raw) - 23)},
		{name: "io-error", size: size, closed: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			name := filepath.Join(t.TempDir(), "chunk")
			if err := os.WriteFile(name, raw, 0o600); err != nil {
				t.Fatal(err)
			}
			file, err := os.Open(name)
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			cached := &stagedReadResult{ReadResult: fuse.ReadResultFd(file.Fd(), test.offset, test.size), file: file, off: test.offset, size: test.size}
			if err := os.Remove(name); err != nil {
				t.Fatal(err)
			}
			if test.closed {
				_ = file.Close()
			}
			dest := make([]byte, test.size)
			result, status := prepareReadResult(cached, dest)
			if test.closed {
				if status != syscall.EBADF {
					t.Fatalf("read error = %v", status)
				}
				return
			}
			if status != 0 {
				t.Fatal(status)
			}
			defer result.Done()
			if (result == cached) != (test.size <= size-2*os.Getpagesize()) {
				t.Fatal("wrong splice/copy choice")
			}
			data, readStatus := result.Bytes(dest)
			end := min(len(raw), int(test.offset)+test.size)
			if !readStatus.Ok() || !bytes.Equal(data, raw[test.offset:end]) {
				t.Fatalf("read after unlink: bytes=%d status=%v", len(data), readStatus)
			}
			if result != cached {
				vector, ok := result.(interface {
					Slices() ([][]byte, fuse.Status)
				})
				if !ok {
					t.Fatal("go-fuse would attempt splice for the oversized byte reply")
				}
				vecs, vectorStatus := vector.Slices()
				if !vectorStatus.Ok() || len(vecs) != 1 || !bytes.Equal(vecs[0], data) {
					t.Fatal("invalid vector reply")
				}
				if _, err := file.Stat(); err == nil {
					t.Fatal("fallback fd was not closed")
				}
				if result.Size() != len(data) {
					t.Fatal("short read would have the wrong reply size")
				}
			}
		})
	}
}

func TestByteReadSkipsSplice(t *testing.T) {
	raw := []byte("cached or decoded bytes")
	result, status := prepareReadResult(fuse.ReadResultData(raw), make([]byte, len(raw)))
	if status != 0 {
		t.Fatal(status)
	}
	defer result.Done()
	vector, ok := result.(interface {
		Slices() ([][]byte, fuse.Status)
	})
	if !ok {
		t.Fatal("byte reply should bypass fd splice")
	}
	vecs, vectorStatus := vector.Slices()
	if !vectorStatus.Ok() || len(vecs) != 1 || &vecs[0][0] != &raw[0] {
		t.Fatal("byte reply should reuse its existing buffer")
	}
}
