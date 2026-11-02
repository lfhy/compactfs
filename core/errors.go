package core

import (
	"context"
	"errors"
	"syscall"

	"github.com/lfhy/compactfs/backend"
	"github.com/lfhy/compactfs/fs/quota"
	"github.com/lfhy/compactfs/metadata"
)

// Errno maps storage failures to the corresponding operating-system error.
func Errno(err error) syscall.Errno {
	if err == nil {
		return 0
	}
	if errors.Is(err, quota.ErrExceeded) {
		return syscall.ENOSPC
	}
	if errors.Is(err, backend.ErrNotFound) || errors.Is(err, metadata.ErrNotFound) {
		return syscall.ENOENT
	}
	if errors.Is(err, metadata.ErrExists) {
		return syscall.EEXIST
	}
	if errors.Is(err, metadata.ErrNotDirectory) {
		return syscall.ENOTDIR
	}
	if errors.Is(err, metadata.ErrNotEmpty) {
		return syscall.ENOTEMPTY
	}
	if errors.Is(err, metadata.ErrInvalidName) {
		return syscall.EINVAL
	}
	if errors.Is(err, context.Canceled) {
		return syscall.EINTR
	}
	var systemErr syscall.Errno
	if errors.As(err, &systemErr) {
		return systemErr
	}
	return syscall.EIO
}
