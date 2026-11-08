package fuse

import (
	"context"
	"errors"
	"io"
	"syscall"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
)

type Handle struct{ file core.DataFile }

func (h *Handle) Read(ctx context.Context, dest []byte, off int64) (gofuse.ReadResult, syscall.Errno) {
	result, status := h.file.Read(ctx, dest, off)
	if status != 0 {
		return gofuse.ReadResultData(nil), status
	}
	if file, ok := result.(*core.FileReadResult); ok {
		return prepareReadResult((*fileReadResult)(file), dest)
	}
	defer result.Done()
	data, status := result.Bytes(dest)
	if status != 0 {
		return gofuse.ReadResultData(nil), status
	}
	return prepareReadResult(gofuse.ReadResultData(data), dest)
}

func (h *Handle) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	n, err := h.file.WriteAt(ctx, data, off)
	if errors.Is(err, io.ErrShortWrite) {
		return uint32(n), syscall.EIO
	}
	return uint32(n), core.Errno(err)
}

func (h *Handle) Flush(ctx context.Context) syscall.Errno { return h.file.Flush(ctx) }
func (h *Handle) Fsync(ctx context.Context, _ uint32) syscall.Errno {
	return h.file.Fsync(ctx)
}
func (h *Handle) Release(ctx context.Context) syscall.Errno { return h.file.Release(ctx) }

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
