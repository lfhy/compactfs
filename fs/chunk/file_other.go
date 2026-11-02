//go:build !linux

package chunk

import "os"

func fileBytes(source *os.File, size int) ([]byte, func(), error) {
	return copyFileBytes(source, size)
}
