//go:build !linux

package clustercli

import "errors"

func dataFilesystemCapacity(string) (uint64, uint64, error) {
	return 0, 0, errors.New("Data filesystem capacity reporting is unsupported on this platform")
}
