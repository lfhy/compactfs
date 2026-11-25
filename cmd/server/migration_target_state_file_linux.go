//go:build linux

package server

import (
	"errors"
	"io"
	"os"
	"syscall"
)

// readServerBoundedRegularFile validates and reads the opened inode. Keeping
// the descriptor open prevents a final-path replacement from changing the
// bytes consumed by the canonical decoder.
func readServerBoundedRegularFile(path string, maxBytes int64, invalidMessage string) ([]byte, error) {
	if maxBytes <= 0 {
		return nil, errors.New("bounded file size must be positive")
	}
	if invalidMessage == "" {
		invalidMessage = "bounded regular file is invalid"
	}
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	before, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !before.Mode().IsRegular() || before.Size() <= 0 || before.Size() > maxBytes {
		return nil, errors.New(invalidMessage)
	}
	raw, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err != nil {
		return nil, err
	}
	after, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 || int64(len(raw)) > maxBytes || after.Size() != before.Size() || after.Size() != int64(len(raw)) {
		return nil, errors.New("bounded file changed during read")
	}
	return raw, nil
}
