package fuse

import (
	"context"
	"syscall"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	storagefs "github.com/lfhy/compactfs/fs"
)

type Handle struct{ file *storagefs.Handle }

func (h *Handle) Read(ctx context.Context, dest []byte, off int64) (gofuse.ReadResult, syscall.Errno) {
	result, status := h.file.Read(ctx, dest, off)
	if status != 0 {
		return gofuse.ReadResultData(nil), status
	}
	if file, ok := result.(*storagefs.FileReadResult); ok {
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
	return h.file.Write(ctx, data, off)
}

func (h *Handle) Flush(ctx context.Context) syscall.Errno { return h.file.Flush(ctx) }
func (h *Handle) Fsync(ctx context.Context, _ uint32) syscall.Errno {
	return h.file.Fsync(ctx)
}
func (h *Handle) Release(ctx context.Context) syscall.Errno { return h.file.Release(ctx) }

// Convert the engine's file range without allocating another FD owner.
type fileReadResult storagefs.FileReadResult

func (r *fileReadResult) Size() int { return r.Length }
func (r *fileReadResult) Seekable() (uintptr, int64, int) {
	return (*storagefs.FileReadResult)(r).Seekable()
}
func (r *fileReadResult) Bytes(dest []byte) ([]byte, gofuse.Status) {
	data, status := (*storagefs.FileReadResult)(r).Bytes(dest)
	return data, gofuse.Status(status)
}
func (r *fileReadResult) Done() { (*storagefs.FileReadResult)(r).Done() }
