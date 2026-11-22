package core

import (
	"math"
	"syscall"

	"github.com/lfhy/compactfs/fs/meta"
)

// commitAdmissionEngine is implemented by the strict replicated metadata
// engine, which evaluates meta.CommitAdmission inside the authority gate.
type commitAdmissionEngine interface {
	HonorsCommitAdmission()
}

func implementsCommitAdmission(store meta.Engine) bool {
	_, ok := store.(commitAdmissionEngine)
	return ok
}

// maxFileSize leaves room for rounding a logical size up to a raw window and
// for computing the end of that window. It matches the existing truncate limit.
func (f *FileSystem) maxFileSize() int64 {
	return math.MaxInt64 - int64(f.splitter.Size)
}

func (f *FileSystem) checkFileSize(size int64) error {
	if size < 0 || size > f.maxFileSize() {
		return syscall.EFBIG
	}
	return nil
}

// checkWriteRange runs before accepting bytes, quota, history, or mutable state.
// Subtraction avoids overflow for offsets near MaxInt64. Empty writes retain
// their no-op behavior at any nonnegative offset.
func (f *FileSystem) checkWriteRange(off int64, length int) error {
	if off < 0 {
		return syscall.EINVAL
	}
	maxSize := f.maxFileSize()
	if length != 0 && (off > maxSize || int64(length) > maxSize-off) {
		return syscall.EFBIG
	}
	return nil
}
