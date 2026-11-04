package meta

import (
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/lfhy/compactfs/utils"
	"golang.org/x/sys/unix"
)

// Both names are on the destination filesystem. NOREPLACE closes the race with
// another creator; EXCHANGE preserves an existing database even across a crash.
func installMetadata(stage, destination string, replace bool) (previous string, published bool, err error) {
	if replace {
		if _, err := os.Lstat(destination); err == nil {
			previous = destination + ".pre-rebuild-" + time.Now().UTC().Format("20060102T150405.000000000")
			if err := unix.Renameat2(unix.AT_FDCWD, stage, unix.AT_FDCWD, destination, unix.RENAME_EXCHANGE); err != nil {
				return "", false, err
			}
			if err := unix.Renameat2(unix.AT_FDCWD, stage, unix.AT_FDCWD, previous, unix.RENAME_NOREPLACE); err != nil {
				return stage, true, err
			}
			return previous, true, errors.Join(utils.SyncDir(filepath.Dir(stage)), utils.SyncDir(filepath.Dir(destination)))
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", false, err
		}
	}
	if err := unix.Renameat2(unix.AT_FDCWD, stage, unix.AT_FDCWD, destination, unix.RENAME_NOREPLACE); err != nil {
		return "", false, err
	}
	return "", true, errors.Join(utils.SyncDir(filepath.Dir(stage)), utils.SyncDir(filepath.Dir(destination)))
}
