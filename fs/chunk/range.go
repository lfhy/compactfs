package chunk

import (
	"context"
	"errors"
	"io"
	"os"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
)

// OpenRawRange opens a read-only local object without materializing its whole
// chunk. Only raw references qualify. The caller owns the immutable fd and may
// read the validated range [offset, offset+size). ErrNotSupported requests the
// normal cache/decode path without performing remote I/O. BackendGetBytes and
// BackendRangeBytes count requested logical range bytes, not disk sector I/O.
func (s *Store) OpenRawRange(ctx context.Context, ref Ref, offset, size int64) (*os.File, error) {
	if !IsRawCodec(ref.Codec) {
		return nil, backend.ErrNotSupported
	}
	opener, ok := s.Backend.(backend.FileOpener)
	if !ok {
		return nil, backend.ErrNotSupported
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if ref.RawSize < 0 || offset < 0 || size < 0 || offset > ref.RawSize || size > ref.RawSize-offset {
		return nil, io.ErrUnexpectedEOF
	}
	key, err := Key(ref.Hash)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	file, err := opener.OpenFile(ctx, key)
	if errors.Is(err, backend.ErrNotSupported) {
		return nil, err
	}
	s.metrics.backendGetOps.Add(1)
	defer func() { s.metrics.backendGetNanos.Add(time.Since(start).Nanoseconds()) }()
	if err == nil && file == nil {
		err = errors.New("backend returned a nil raw file")
	}
	if err == nil {
		info, statErr := file.Stat()
		if statErr != nil {
			err = statErr
		} else if !info.Mode().IsRegular() || info.Size() != ref.RawSize || ref.StoredSize != ref.RawSize {
			err = errors.New("raw backend file size mismatch")
		}
	}
	if err != nil {
		if file != nil {
			file.Close()
		}
		s.metrics.backendGetErrors.Add(1)
		return nil, err
	}
	s.metrics.backendGetBytes.Add(size)
	s.metrics.backendRangeOps.Add(1)
	s.metrics.backendRangeBytes.Add(size)
	return file, nil
}
