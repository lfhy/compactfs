//go:build !linux

package server

import (
	"errors"
	"os"
)

// renameSnapshotNoReplace has no portable no-replace directory rename. The
// non-Linux implementation retains the Lstat checks in the caller and rejects a
// race at this last boundary; production native snapshots are Linux-only.
func renameSnapshotNoReplace(source, destination string) error {
	if _, err := os.Lstat(destination); err == nil {
		return &os.LinkError{Op: "rename", Old: source, New: destination, Err: os.ErrExist}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.Rename(source, destination)
}
