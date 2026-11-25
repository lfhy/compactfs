//go:build !linux

package clusterruntime

import (
	"errors"
	"io"
	"os"
)

// Non-Linux keeps the rollout buildable where O_NOFOLLOW is unavailable. The
// pre-open lstat rejects the ordinary symlink case; Linux is the production
// path with descriptor-level no-follow protection.
func readMigrationEvidenceFile(path string) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("evidence file must be a bounded regular non-symlink")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return readMigrationEvidencePortable(file)
}

func readMigrationEvidencePortable(file *os.File) ([]byte, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > migrationRolloutMaxBytes {
		return nil, errors.New("evidence file must be a bounded regular non-symlink")
	}
	raw, err := io.ReadAll(io.LimitReader(file, migrationRolloutMaxBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 || int64(len(raw)) > migrationRolloutMaxBytes {
		return nil, errors.New("evidence file changed during read")
	}
	return raw, nil
}
