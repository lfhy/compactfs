//go:build linux

package hashicorpraft

import (
	"fmt"
	"os"
	"syscall"
)

func openHashiCorpRegularFile(path string, maxBytes int64) (*os.File, os.FileInfo, error) {
	if maxBytes <= 0 {
		return nil, nil, fmt.Errorf("invalid file size bound")
	}
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, nil, err
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		_ = file.Close()
		if err != nil {
			return nil, nil, err
		}
		return nil, nil, fmt.Errorf("%s is %s, want regular file", path, info.Mode().Type())
	}
	if info.Size() > maxBytes {
		_ = file.Close()
		return nil, nil, fmt.Errorf("%s is %d bytes, limit %d", path, info.Size(), maxBytes)
	}
	return file, info, nil
}
