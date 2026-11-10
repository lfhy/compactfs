//go:build linux

package clustercli

import "golang.org/x/sys/unix"

func publishAuthReplacementDirectory(source, destination string) error {
	return unix.Renameat2(unix.AT_FDCWD, source, unix.AT_FDCWD, destination, unix.RENAME_NOREPLACE)
}
