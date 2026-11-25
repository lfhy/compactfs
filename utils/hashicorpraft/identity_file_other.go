//go:build !linux

package hashicorpraft

import (
	"fmt"
	"os"
)

func openHashiCorpRegularFile(path string, maxBytes int64) (*os.File, os.FileInfo, error) {
	if maxBytes <= 0 {
		return nil, nil, fmt.Errorf("invalid file size bound")
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("%s is %s, want regular file", path, info.Mode().Type())
	}
	if info.Size() > maxBytes {
		return nil, nil, fmt.Errorf("%s is %d bytes, limit %d", path, info.Size(), maxBytes)
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	after, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, nil, err
	}
	if !after.Mode().IsRegular() || after.Size() > maxBytes {
		_ = file.Close()
		return nil, nil, fmt.Errorf("%s changed to a non-bounded file", path)
	}
	return file, after, nil
}
