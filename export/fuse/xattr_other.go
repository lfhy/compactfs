//go:build !linux

package fuse

import "context"

// A platform capability check is required before exposing trusted.* names.
func canListTrustedXattrs(context.Context) bool { return false }
