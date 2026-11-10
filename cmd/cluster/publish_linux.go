//go:build linux

package clusterruntime

import "golang.org/x/sys/unix"

// PublishDirectory atomically publishes an owned directory without replacing a target.
func PublishDirectory(source, destination string) error {
	return unix.Renameat2(unix.AT_FDCWD, source, unix.AT_FDCWD, destination, unix.RENAME_NOREPLACE)
}
