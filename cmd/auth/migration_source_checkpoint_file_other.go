//go:build !linux

package auth

import (
	"context"
	"errors"
	"os"
)

func readAuthMigrationSourceRegular(ctx context.Context, path string, maxBytes int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := authMigrationSourceExistingPath(path); err != nil {
		return nil, err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	// Portable preflight must reject FIFO/devices BEFORE os.Open, which could
	// otherwise wait indefinitely. Linux adds descriptor-bound open flags.
	if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > maxBytes {
		return nil, errors.New("source-checkpoint input must be a bounded regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	raw, readErr := readAuthMigrationSourceOpened(ctx, file, maxBytes)
	closeErr := file.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	return raw, nil
}
