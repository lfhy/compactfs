//go:build !linux

package server

import (
	"errors"
	"io"
	"os"
)

// Non-Linux keeps the command portable where O_NOFOLLOW is unavailable. The
// lstat check rejects the ordinary final-component symlink case; Linux also
// binds the open descriptor against a replacement race.
func readServerBoundedRegularFile(path string, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		return nil, errors.New("bounded file size must be positive")
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("state directory map must be a bounded regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	before, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !before.Mode().IsRegular() || before.Size() <= 0 || before.Size() > maxBytes {
		return nil, errors.New("state directory map must be a bounded regular file")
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
		return nil, errors.New("state directory map changed during read")
	}
	return raw, nil
}
