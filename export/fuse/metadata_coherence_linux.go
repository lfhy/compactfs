//go:build linux

package fuse

import (
	"syscall"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
)

func writeNeedsMetadataFence(in *gofuse.WriteIn) bool {
	// Async userspace O_DIRECT on an otherwise cached mount can complete an
	// error without Linux's ordinary cached-write version update.
	return in.WriteFlags&gofuse.WRITE_CACHE != 0 || in.Flags&syscall.O_DIRECT != 0
}
