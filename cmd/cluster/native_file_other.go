//go:build !linux

package clusterruntime

import (
	"fmt"
	"os"
)

// Non-Linux keeps the package portable where O_NOFOLLOW is unavailable. The
// final-component lstat check rejects ordinary symlinks; Linux additionally
// binds the open descriptor against replacement races.
func openNativeRegularFile(path string) (*os.File, os.FileInfo, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, nil, err
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() < 0 {
		return nil, nil, fmt.Errorf("source is not a bounded regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	after, err := file.Stat()
	if err != nil || !after.Mode().IsRegular() || after.Mode()&os.ModeSymlink != 0 || after.Size() < 0 {
		_ = file.Close()
		if err != nil {
			return nil, nil, err
		}
		return nil, nil, fmt.Errorf("source is not a bounded regular file")
	}
	return file, after, nil
}
