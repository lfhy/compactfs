//go:build linux

package clusterruntime

import (
	"errors"
	"io"
	"os"
	"syscall"
)

// readMigrationEvidenceFile opens the final path component without following
// symlinks, then reads and validates the same opened inode. The fd remains
// stable if an operator replaces the path while proof validation is running.
func readMigrationEvidenceFile(path string) ([]byte, error) {
	return readMigrationBoundedFile(path, migrationRolloutMaxBytes)
}

func readMigrationBoundedFile(path string, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		return nil, errors.New("bounded file size must be positive")
	}
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return readMigrationBoundedFD(file, maxBytes)
}

func readMigrationEvidenceFD(file *os.File) ([]byte, error) {
	return readMigrationBoundedFD(file, migrationRolloutMaxBytes)
}

func readMigrationBoundedFD(file *os.File, maxBytes int64) ([]byte, error) {
	before, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !before.Mode().IsRegular() || before.Size() <= 0 || before.Size() > maxBytes {
		return nil, errors.New("evidence file must be a bounded regular non-symlink")
	}
	raw, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err != nil {
		return nil, err
	}
	after, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 || int64(len(raw)) > maxBytes || after.Size() != before.Size() {
		return nil, errors.New("evidence file changed during read")
	}
	return raw, nil
}
