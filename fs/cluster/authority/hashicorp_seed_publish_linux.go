//go:build linux

package authority

import "golang.org/x/sys/unix"

// publishHashiCorpDirectoryNoReplace atomically publishes a staged directory
// without allowing a concurrent operator or node start to replace it.
func publishHashiCorpDirectoryNoReplace(source, destination string) error {
	return unix.Renameat2(unix.AT_FDCWD, source, unix.AT_FDCWD, destination, unix.RENAME_NOREPLACE)
}
