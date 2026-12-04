//go:build linux

package auth

import (
	"context"
	"os"
	"syscall"
)

func readAuthMigrationSourceRegular(ctx context.Context, path string, maxBytes int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := authMigrationSourceExistingPath(path); err != nil {
		return nil, err
	}
	// O_NONBLOCK permits rejecting a FIFO without opening a writer; O_NOFOLLOW
	// rejects replacement of the final path by a symlink before open.
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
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
