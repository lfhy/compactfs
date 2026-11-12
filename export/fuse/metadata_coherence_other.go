//go:build !linux

package fuse

import gofuse "github.com/hanwen/go-fuse/v2/fuse"

// ExclusiveMetadataCache is rejected before mounting on other kernels.
func writeNeedsMetadataFence(*gofuse.WriteIn) bool { return true }
