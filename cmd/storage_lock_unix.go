//go:build linux || darwin || freebsd || openbsd || netbsd || dragonfly

package cmd

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/lfhy/compactfs/utils"
	"golang.org/x/sys/unix"
)

func lockStorageState(metadataPath string) (func(), error) {
	metadataPath = filepath.Clean(metadataPath)
	if err := utils.MkdirAll(filepath.Dir(metadataPath), 0o700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(metadataPath+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("storage metadata is already owned by another process: %w", err)
	}
	return func() { _ = unix.Flock(int(f.Fd()), unix.LOCK_UN); _ = f.Close() }, nil
}
