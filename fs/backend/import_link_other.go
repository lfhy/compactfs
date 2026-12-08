//go:build !linux

package backend

import "os"

// importCanLink never skips the source sync off Linux: the pathname-link
// fallback in ImportFile may still succeed there, so the conservative ordering
// is retained.
func importCanLink(os.FileInfo, string) bool { return true }
