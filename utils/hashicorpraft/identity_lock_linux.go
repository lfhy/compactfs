//go:build linux

package hashicorpraft

import (
	"fmt"
	"os"
	"syscall"
)

func claimIdentityDirectory(dir string) (func(), error) {
	fd, err := os.Open(dir)
	if err != nil {
		return nil, fmt.Errorf("%w: open identity directory: %v", ErrIdentityUnknown, err)
	}
	if err := syscall.Flock(int(fd.Fd()), syscall.LOCK_EX); err != nil {
		_ = fd.Close()
		return nil, fmt.Errorf("%w: lock identity directory: %v", ErrIdentityUnknown, err)
	}
	return func() {
		_ = syscall.Flock(int(fd.Fd()), syscall.LOCK_UN)
		_ = fd.Close()
	}, nil
}
