//go:build linux || darwin || freebsd || openbsd || netbsd || dragonfly

package utils

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
)

// LockState acquires a nonblocking process-shared exclusive lock on path+.lock.
// It owns the lock file descriptor until the returned idempotent release runs.
// The lock file stays in place so later owners lock the same inode.
func LockState(path string) (func(), error) {
	path = filepath.Clean(path)
	if err := MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("state is already owned by another process: %w", err)
	}
	var once sync.Once
	return func() { once.Do(func() { _ = syscall.Flock(int(file.Fd()), syscall.LOCK_UN); _ = file.Close() }) }, nil
}
