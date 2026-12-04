//go:build !linux

package clusterruntime

import "os"

func openMigrationInitializationTransitionSync(path string) (*os.File, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, ErrMigrationRolloutState
	}
	return os.Open(path)
}
