//go:build linux

package authority

import (
	"fmt"
	"os"
	"syscall"
)

// lockAuthorityEngineDirectory uses the same directory flock as
// utils/hashicorpraft. It serializes engine ownership checks and marker
// publication across Authority and the independent HashiCorp adapter.
func lockAuthorityEngineDirectory(directory string) (func(), error) {
	fd, err := os.Open(directory)
	if err != nil {
		return nil, fmt.Errorf("%w: open engine directory: %v", ErrEngineIdentity, err)
	}
	if err := syscall.Flock(int(fd.Fd()), syscall.LOCK_EX); err != nil {
		_ = fd.Close()
		return nil, fmt.Errorf("%w: lock engine directory: %v", ErrEngineIdentity, err)
	}
	return func() {
		_ = syscall.Flock(int(fd.Fd()), syscall.LOCK_UN)
		_ = fd.Close()
	}, nil
}
