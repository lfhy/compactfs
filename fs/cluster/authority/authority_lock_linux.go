//go:build linux

package authority

import (
	"fmt"
	"os"
	"sort"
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

// lockAuthorityEngineDirectories acquires two independent engine-directory
// flocks in a deterministic order. Callers must still validate the source
// contents after both locks are held because the first lock may be released
// and reacquired around an earlier single-directory inspection.
func lockAuthorityEngineDirectories(left, right string) (func(), error) {
	paths := []string{left, right}
	sort.Strings(paths)
	first, err := lockAuthorityEngineDirectory(paths[0])
	if err != nil {
		return nil, err
	}
	second, err := lockAuthorityEngineDirectory(paths[1])
	if err != nil {
		first()
		return nil, err
	}
	return func() {
		second()
		first()
	}, nil
}
