//go:build !linux && !darwin && !freebsd && !openbsd && !netbsd && !dragonfly

package cmd

import "errors"

func lockStorageState(string) (func(), error) {
	return nil, errors.New("storage ownership locking is unavailable on this platform")
}
