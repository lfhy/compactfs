package fuse

import (
	"context"
	"errors"
	"io"
	"syscall"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
)

type Handle struct {
	file     core.DataFile
	borrower borrowedReader
}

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
