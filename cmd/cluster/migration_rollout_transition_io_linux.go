//go:build linux

package clusterruntime

import (
	"os"
	"syscall"
)

func openMigrationInitializationTransitionSync(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
}
