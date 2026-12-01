package core

import (
	"context"
	"errors"
	"syscall"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/quota"
)

// ErrAppendOutcomeUnknown marks a potentially committed append whose response
// was not observed. Retrying it without checking can append the record twice.
var ErrAppendOutcomeUnknown = errors.New("append commit outcome unknown")

// Errno maps storage failures to the corresponding operating-system error.
func Errno(err error) syscall.Errno {
	if err == nil {
		return 0
	}
	// Home failures can follow a committed mutation with an uncertain durability
	// result. Never turn an attached retryable cause into permission to replay it.
	if errors.Is(err, meta.ErrHomeUnavailable) {
		return syscall.EIO
	}
	if errors.Is(err, meta.ErrMutationBackpressure) {
		return syscall.EAGAIN
	}
	if errors.Is(err, meta.ErrNamespaceRecoveryRequired) {
		return syscall.EBUSY
	}
	if errors.Is(err, meta.ErrHomeEpoch) {
		return syscall.ESTALE
	}
	if errors.Is(err, meta.ErrVersionConflict) {
		return syscall.ESTALE
	}
	if errors.Is(err, quota.ErrExceeded) || errors.Is(err, meta.ErrHistoryCapacity) {
		return syscall.ENOSPC
	}
	if errors.Is(err, backend.ErrNotFound) || errors.Is(err, meta.ErrNotFound) {
		return syscall.ENOENT
	}
	if errors.Is(err, meta.ErrExists) {
		return syscall.EEXIST
	}
	if errors.Is(err, meta.ErrNotDirectory) {
		return syscall.ENOTDIR
	}
	if errors.Is(err, meta.ErrIsDirectory) {
		return syscall.EISDIR
	}
	if errors.Is(err, meta.ErrNotEmpty) {
		return syscall.ENOTEMPTY
	}
	if errors.Is(err, meta.ErrRenameFlags) || errors.Is(err, meta.ErrInvalidName) || errors.Is(err, meta.ErrInvalidMove) || errors.Is(err, meta.ErrInvalidEntry) {
		return syscall.EINVAL
	}
	if errors.Is(err, meta.ErrRootMutation) {
		return syscall.EBUSY
	}
	if errors.Is(err, meta.ErrLinkDirectory) {
		return syscall.EPERM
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

// RequestErrno reserves EINTR for cancellation of the current operation. An
// earlier worker's sticky cancellation is an I/O failure: reporting EINTR to a
// healthy FUSE request makes the kernel replay an operation that cannot recover.
// Errno-only remote failures have already lost their cancellation cause.
func RequestErrno(ctx context.Context, err error) syscall.Errno {
	if err == nil {
		return 0
	}
	// Protocol file operations return an exact Errno even for success. Avoid
	// walking an error chain for that status; wrapped/custom errors still use
	// the existing precedence below.
	if status, ok := err.(syscall.Errno); ok {
		if status == syscall.EINTR && ctx.Err() == nil {
			return syscall.EIO
		}
		return status
	}
	if ctx.Err() == nil && (errors.Is(err, context.Canceled) || errors.Is(err, syscall.EINTR)) {
		return syscall.EIO
	}
	return Errno(err)
}

func regularFileError(kind meta.Kind) error {
	if kind == meta.KindDirectory {
		return syscall.EISDIR
	}
	if kind == meta.KindSymlink {
		return syscall.ELOOP
	}
	if kind != meta.KindFile {
		return syscall.EINVAL
	}
	return nil
}
