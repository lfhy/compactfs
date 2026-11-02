//go:build linux

package backend

import (
	"errors"
	"os"
	"runtime"
	"strconv"
	"syscall"

	"golang.org/x/sys/unix"
)

// /proc/self/fd resolves the open inode, avoiding source-name races and a
// temporary link. This works without CAP_DAC_READ_SEARCH (AT_EMPTY_PATH would
// require it). A missing procfs or an unlinked source uses the validated
// pathname fallback. Linkat never replaces an existing immutable object.
func linkOpenFile(source *os.File, name string) (bool, error) {
	path := "/proc/self/fd/" + strconv.FormatUint(uint64(source.Fd()), 10)
	err := unix.Linkat(unix.AT_FDCWD, path, unix.AT_FDCWD, name, unix.AT_SYMLINK_FOLLOW)
	runtime.KeepAlive(source)
	if err == nil || errors.Is(err, os.ErrExist) {
		return true, err
	}
	if unsupportedLink(err) || errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.EACCES) {
		return false, nil
	}
	return true, err
}
