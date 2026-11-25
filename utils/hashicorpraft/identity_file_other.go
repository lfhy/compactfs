//go:build !linux

package hashicorpraft

import (
	"fmt"
	"os"
)

func openIdentityFile(path string) (*os.File, os.FileInfo, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("%s is %s, want regular file", path, info.Mode().Type())
	}
	if info.Size() > maxIdentityBytes {
		return nil, nil, fmt.Errorf("%s is %d bytes, limit %d", path, info.Size(), maxIdentityBytes)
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
	if !after.Mode().IsRegular() || after.Size() > maxIdentityBytes {
		_ = file.Close()
		return nil, nil, fmt.Errorf("%s changed to a non-bounded file", path)
	}
	return file, after, nil
}
