//go:build linux

package server

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

// renameSnapshotNoReplace is used for both halves of the retained-backup
// transaction. NOREPLACE prevents a concurrently appearing user path or backup
// from being overwritten between the owner's prior Lstat and the rename.
func renameSnapshotNoReplace(source, destination string) error {
	err := unix.Renameat2(unix.AT_FDCWD, source, unix.AT_FDCWD, destination, unix.RENAME_NOREPLACE)
	if err == nil {
		return nil
	}
	return &os.LinkError{Op: "rename", Old: source, New: destination, Err: errors.Join(err)}
}

func requireSnapshotTargetSwapSupport() error {
	return nil
}
