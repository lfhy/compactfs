package backend

import (
	"os"
	"syscall"
)

// importCanLink reports whether a hard-link import from info's inode into
// directory is possible at the filesystem level. A device mismatch can never be
// published by link, so the caller may skip a staging sync whose bytes will be
// re-read and synced again by the streaming fallback inside directory.
// Unknown metadata keeps the conservative path: sync the source, then attempt
// the link and fall back only if the kernel refuses it.
func importCanLink(info os.FileInfo, directory string) bool {
	source, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return true
	}
	dir, err := os.Stat(directory)
	if err != nil {
		return true
	}
	destination, ok := dir.Sys().(*syscall.Stat_t)
	if !ok {
		return true
	}
	return source.Dev == destination.Dev
}
