//go:build !linux

package utils

import "os"

// SyncFileData persists a file on platforms without a portable fdatasync
// primitive. The full file sync preserves the same durability contract.
func SyncFileData(file *os.File) error {
	if file == nil {
		return os.ErrInvalid
	}
	return file.Sync()
}
