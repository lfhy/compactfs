//go:build !linux

package server

import (
	"errors"
	"os"
)

// renameSnapshotNoReplace must not pretend that Lstat followed by os.Rename is
// an atomic no-replace operation. Native database replacement uses Linux
// renameat2(RENAME_NOREPLACE); other platforms fail closed before publication.
func renameSnapshotNoReplace(source, destination string) error {
	err := requireSnapshotTargetSwapSupport()
	return &os.LinkError{Op: "rename", Old: source, New: destination, Err: err}
}

func requireSnapshotTargetSwapSupport() error {
	return errors.New("snapshot target replacement requires Linux renameat2 RENAME_NOREPLACE")
}
