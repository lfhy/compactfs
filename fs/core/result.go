package core

import (
	"errors"
	"io"
	"os"
	"syscall"
)

// ReadResult owns immutable bytes or an open file range. The caller must call
// Done after consuming the result; file-backed replies can be sent without
// first copying the range into an application buffer.
type ReadResult interface {
	Size() int
	Bytes([]byte) ([]byte, syscall.Errno)
	Done()
}

// BytesReadResult retains a byte slice until Done. Its producer must not reuse
// the slice while the consumer is sending the result.
type BytesReadResult []byte

func (r BytesReadResult) Size() int                            { return len(r) }
func (r BytesReadResult) Bytes([]byte) ([]byte, syscall.Errno) { return r, 0 }
func (r BytesReadResult) Done()                                {}

type readResultData = BytesReadResult

// FileReadResult owns a read-only descriptor to an immutable range. Unlinking
// the source name does not affect the result's lifetime.
type FileReadResult struct {
	File   *os.File
	Offset int64
	Length int
}

func (r *FileReadResult) Size() int { return r.Length }

func (r *FileReadResult) Seekable() (uintptr, int64, int) {
	return r.File.Fd(), r.Offset, r.Length
}

func (r *FileReadResult) Bytes(dest []byte) ([]byte, syscall.Errno) {
	if len(dest) < r.Length {
		dest = make([]byte, r.Length)
	}
	n, err := r.File.ReadAt(dest[:r.Length], r.Offset)
	if errors.Is(err, os.ErrClosed) {
		return dest[:n], syscall.EBADF
	}
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return dest[:n], Errno(err)
}

func (r *FileReadResult) Done() { _ = r.File.Close() }
