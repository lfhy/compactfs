//go:build !linux && !darwin && !freebsd && !openbsd && !netbsd && !dragonfly

package utils

import "errors"

// LockState requires a platform with advisory process-shared file locking.
func LockState(string) (func(), error) {
	return nil, errors.New("state ownership locking is unavailable on this platform")
}
