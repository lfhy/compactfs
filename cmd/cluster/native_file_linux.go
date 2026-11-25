//go:build linux

package clusterruntime

import (
	"fmt"
	"os"
	"syscall"
)

// openNativeRegularFile binds native-source inspection to one descriptor. The
// no-follow and non-blocking flags reject final symlinks and special files
// before hashing or copying a stopped source database.
func openNativeRegularFile(path string) (*os.File, os.FileInfo, error) {
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, nil, err
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, nil, err
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() < 0 {
		_ = file.Close()
		return nil, nil, fmt.Errorf("source is not a bounded regular file")
	}
	return file, info, nil
}
