//go:build linux

package utils

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

// SyncFileData persists file contents and metadata required to retrieve the
// bytes (including the file length) without forcing unrelated timestamp and
// inode metadata to disk. Callers that publish a new name must still sync the
// containing directory after rename.
func SyncFileData(file *os.File) error {
	if file == nil {
		return errors.New("file is nil")
	}
	return unix.Fdatasync(int(file.Fd()))
}
