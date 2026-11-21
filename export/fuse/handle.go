package fuse

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"syscall"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
)

type Handle struct {
	file     core.DataFile
	borrower borrowedReader
	remote   bool
}

// The kernel's offset can be stale across mounts. Use authoritative EOF for
// remote appends and defer to the existing bridge for other writes.
func (h *Handle) TryWriteWithFlags(ctx context.Context, data [][]byte, _ int64, flags uint32) (uint32, syscall.Errno, bool) {
	if !h.remote || flags&syscall.O_APPEND == 0 {
		return 0, 0, false
	}
	appender, ok := h.file.(core.AtomicAppender)
	if !ok {
		return 0, syscall.EOPNOTSUPP, true
	}
	var body []byte
	if len(data) == 1 {
		body = data[0]
	} else {
		body = bytes.Join(data, nil)
	}
	_, n, err := appender.Append(ctx, body)
	status := core.RequestErrno(ctx, err)
	if status == syscall.EINTR && errors.Is(err, core.ErrAppendOutcomeUnknown) {
		// EINTR may cause the kernel or libc to repeat an already-committed append.
		return uint32(n), syscall.EIO, true
	}
	if err == nil && n != len(body) {
		return uint32(n), syscall.EIO, true
	}
	return uint32(n), status, true
}

var _ fusefs.FileWriteWithFlags = (*Handle)(nil)

type borrowedReader interface {
	ReadBorrowed(context.Context, []byte, int64) (core.ReadResult, syscall.Errno)
}

func newHandle(file core.DataFile) *Handle {
	borrower, _ := file.(borrowedReader)
	return &Handle{file: file, borrower: borrower}
}

func (h *Handle) Read(ctx context.Context, dest []byte, off int64) (gofuse.ReadResult, syscall.Errno) {
	var result core.ReadResult
	var status syscall.Errno
	if h.borrower != nil {
		result, status = h.borrower.ReadBorrowed(ctx, dest, off)
	} else {
		result, status = h.file.Read(ctx, dest, off)
	}
	if status != 0 {
		if result != nil {
			result.Done()
		}
		return gofuse.ReadResultData(nil), core.RequestErrno(ctx, status)
	}
	if file, ok := result.(*core.FileReadResult); ok {
		return prepareReadResult((*fileReadResult)(file), dest)
	}
	if borrowed, ok := result.(*core.BorrowedReadResult); ok {
		return prepareBorrowedReadResult(borrowed, dest)
	}
	defer result.Done()
	data, status := result.Bytes(dest)
	if status != 0 {
		return gofuse.ReadResultData(nil), core.RequestErrno(ctx, status)
	}
	return prepareReadResult(gofuse.ReadResultData(data), dest)
}

func (h *Handle) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	n, err := h.file.WriteAt(ctx, data, off)
	if errors.Is(err, io.ErrShortWrite) {
		return uint32(n), syscall.EIO
	}
	return uint32(n), core.RequestErrno(ctx, err)
}

func (h *Handle) Flush(ctx context.Context) syscall.Errno {
	return core.RequestErrno(ctx, h.file.Flush(ctx))
}
func (h *Handle) Fsync(ctx context.Context, _ uint32) syscall.Errno {
	return core.RequestErrno(ctx, h.file.Fsync(ctx))
}
func (h *Handle) Release(ctx context.Context) syscall.Errno {
	return core.RequestErrno(ctx, h.file.Release(ctx))
}

// Lseek uses the permitted conservative representation: all bytes before EOF
// are data, including zero-filled gaps, and EOF is the only reported hole.
// Stat belongs to this open file, so pending writes and unlinked inodes retain
// their current size without flushing or looking up a pathname.
func (h *Handle) Lseek(ctx context.Context, off uint64, whence uint32) (uint64, syscall.Errno) {
	const seekData, seekHole = 3, 4 // FUSE SEEK_DATA and SEEK_HOLE protocol values.
	if (whence != seekData && whence != seekHole) || off > math.MaxInt64 {
		return 0, syscall.EINVAL
	}
	entry, err := h.file.Stat(ctx)
	if err != nil {
		return 0, core.RequestErrno(ctx, err)
	}
	if int64(off) >= entry.Size {
		return 0, syscall.ENXIO
	}
	if whence == seekData {
		return off, 0
	}
	return uint64(entry.Size), 0
}

var _ fusefs.FileLseeker = (*Handle)(nil)

// Convert the engine's file range without allocating another FD owner.
type fileReadResult core.FileReadResult

func (r *fileReadResult) Size() int { return r.Length }
func (r *fileReadResult) Seekable() (uintptr, int64, int) {
	return (*core.FileReadResult)(r).Seekable()
}
func (r *fileReadResult) Bytes(dest []byte) ([]byte, gofuse.Status) {
	data, status := (*core.FileReadResult)(r).Bytes(dest)
	return data, gofuse.Status(status)
}
func (r *fileReadResult) Done() { (*core.FileReadResult)(r).Done() }

// The vector path keeps the lease until go-fuse completes its writev, including
// a failed reply. go-fuse bypasses Done for zero-length payloads, so empty and
// failed results are consumed here instead of transferring their ownership.
func prepareBorrowedReadResult(result core.ReadResult, dest []byte) (gofuse.ReadResult, syscall.Errno) {
	data, status := result.Bytes(dest)
	if status != 0 || len(data) == 0 {
		result.Done()
		return gofuse.ReadResultData(nil), status
	}
	return &borrowedReadResult{owner: result, slices: [1][]byte{data}}, 0
}

type borrowedReadResult struct {
	owner  core.ReadResult
	slices [1][]byte
}

func (r *borrowedReadResult) Size() int { return len(r.slices[0]) }
func (r *borrowedReadResult) Bytes(dest []byte) ([]byte, gofuse.Status) {
	return append(dest[:0], r.slices[0]...), gofuse.OK
}
func (r *borrowedReadResult) Slices() ([][]byte, gofuse.Status) {
	return r.slices[:], gofuse.OK
}
func (r *borrowedReadResult) Done() {
	if owner := r.owner; owner != nil {
		r.owner = nil
		r.slices[0] = nil
		owner.Done()
	}
}
