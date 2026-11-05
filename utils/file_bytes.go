package utils

import (
	"errors"
	"os"
)

func copyFileBytes(source *os.File, size int) ([]byte, func(), error) {
	if size < 0 {
		return nil, nil, errors.New("negative immutable file size")
	}
	data := make([]byte, size)
	if _, err := source.ReadAt(data, 0); err != nil {
		return nil, nil, err
	}
	return data, func() {}, nil
}
