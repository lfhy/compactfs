package core

import (
	"context"
	"errors"
	"io"
	"os"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache/reader"
	"github.com/lfhy/compactfs/fs/chunk"
)

// A range owns either a pinned raw fd or an immutable backend reference.
// Mutable pending/active buffers are copied into dest while the inode/handle
// lock is held, so buffer reuse and concurrent truncation cannot change them.
type readRange struct {
	dest   []byte
	within int
	index  int
	ref    chunk.Ref
	file   *os.File
}

func closeReadRanges(ranges []readRange) {
	for _, r := range ranges {
		if r.file != nil {
			_ = r.file.Close()
		}
	}
}

func copyReadRange(dest, raw []byte, within int) {
	count := 0
	if within < len(raw) {
		count = copy(dest, raw[within:])
	}
	clear(dest[count:])
}

func (h *Handle) sequentialRead(off int64, size int) bool {
	h.readMu.Lock()
	defer h.readMu.Unlock()
	sequential := (!h.readSeen && off == 0) || (h.readSeen && off == h.readEnd)
	h.readSeen = true
	h.readEnd = off + int64(size)
	return sequential
}

func (h *Handle) finishRead(ctx context.Context, ranges []readRange, sequential bool) error {
	defer closeReadRanges(ranges)
	f := h.fs
	for _, r := range ranges {
		if r.file != nil {
			count := len(r.dest)
			if available := int(r.ref.RawSize) - r.within; available < count {
				count = available
			}
			if count < 0 {
				count = 0
			}
			n, err := r.file.ReadAt(r.dest[:count], int64(r.within))
			if err != nil && !errors.Is(err, io.EOF) {
				return err
			}
			if n != count {
				return errors.New("raw writeback chunk is shorter than requested range")
			}
			clear(r.dest[count:])
			continue
		}
		raw, err := f.readBackendChunk(ctx, r.ref)
		if err != nil {
			return err
		}
		copyReadRange(r.dest, raw, r.within)
		if sequential {
			f.prefetchChunks(h.inode, r.index)
		}
	}
	return nil
}

func (f *FileSystem) readBackendChunk(ctx context.Context, ref chunk.Ref) ([]byte, error) {
	if ref.RawSize <= 0 || ref.RawSize > int64(f.splitter.Size) {
		return nil, errors.New("invalid backend raw chunk size")
	}
	if f.decoded != nil {
		raw, err := f.decoded.Get(ctx, ref)
		if !errors.Is(err, reader.ErrCapacity) {
			return raw, err
		}
	}
	return f.loadBackendChunk(ctx, ref)
}

func (f *FileSystem) prefetchChunks(inode uint64, index int) {
	if f.decoded == nil {
		return
	}
	for next := index + 1; next <= index+f.readAhead; next++ {
		entry, ref, err := f.namespace.GetChunk(inode, next)
		if err != nil || int64(next)*int64(f.splitter.Size) >= entry.Size {
			return
		}
		if ref.Hash != "" && ref.Codec != chunk.StagedCodec && ref.RawSize > 0 && ref.RawSize <= int64(f.splitter.Size) {
			f.decoded.Prefetch(ref)
		}
	}
}

// finishReadResult resolves immutable ranges outside the inode/handle lock.
// A local raw FD takes precedence; an opted-in single-range reply can otherwise
// retain a decoded cache slice until Done, subject to the borrow budget.
func (h *Handle) finishReadResult(ctx context.Context, result ReadResult, ranges []readRange, sequential, borrow bool) (ReadResult, error) {
	if len(ranges) == 1 {
		r := ranges[0]
		if r.file == nil && len(r.dest) == result.Size() && int64(r.within)+int64(result.Size()) <= r.ref.RawSize {
			if r.ref.Codec == "raw" {
				file, err := h.fs.chunks.OpenRawRange(ctx, r.ref, int64(r.within), int64(result.Size()))
				if err == nil {
					return &FileReadResult{File: file, Offset: int64(r.within), Length: result.Size()}, nil
				}
				if !errors.Is(err, backend.ErrNotSupported) {
					return nil, err
				}
			}
			f := h.fs
			if borrow && f.decoded != nil && r.ref.RawSize <= int64(f.splitter.Size) {
				raw, err := f.decoded.Get(ctx, r.ref)
				if err == nil {
					if sequential {
						f.prefetchChunks(h.inode, r.index)
					}
					if view := f.borrowedReads.retain(raw, r.within, len(r.dest)); view != nil {
						return view, nil
					}
					copyReadRange(r.dest, raw, r.within)
					return result, nil
				}
				if !errors.Is(err, reader.ErrCapacity) {
					return nil, err
				}
			}
		}
	}
	if err := h.finishRead(ctx, ranges, sequential); err != nil {
		return nil, err
	}
	return result, nil
}
