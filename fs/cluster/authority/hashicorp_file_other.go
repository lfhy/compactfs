//go:build !linux

package authority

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
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() < 0 || info.Size() > maxBytes {
		return nil, nil, fmt.Errorf("not a bounded regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	after, err := file.Stat()
	if err != nil || !after.Mode().IsRegular() || after.Size() < 0 || after.Size() > maxBytes {
		_ = file.Close()
		if err != nil {
			return nil, nil, err
		}
		return nil, nil, fmt.Errorf("not a bounded regular file")
	}
	return file, after, nil
}
