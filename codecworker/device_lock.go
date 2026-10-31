package codecworker

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"github.com/lfhy/compactfs/codec"
)

// DeviceLock gives cooperating workers of the same Unix user one owner for a
// card's user BAR. Multiple mounts should share that owner's worker socket.
// Linux releases the advisory lock even when its owner is killed.
type DeviceLock struct {
	mu   sync.Mutex
	file *os.File
}

func (l *DeviceLock) Acquire(device string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file != nil {
		return nil
	}
	resolved, err := filepath.EvalSymlinks(device)
	if err != nil {
		return err
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return err
	}
	key := fmt.Sprintf("%x", sha256.Sum256([]byte(resolved)))
	if info.Mode()&os.ModeDevice != 0 {
		if stat, ok := info.Sys().(*syscall.Stat_t); ok {
			key = fmt.Sprintf("device-%x", stat.Rdev)
		}
	}
	dir := filepath.Join(os.TempDir(), fmt.Sprintf("compactfs-devices-%d", os.Getuid()))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	file, err := os.OpenFile(filepath.Join(dir, key+".lock"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = file.Close()
		return fmt.Errorf("%w: card %s is owned by another codec worker: %v", codec.ErrUnavailable, device, err)
	}
	l.file = file
	return nil
}

func (l *DeviceLock) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return nil
	}
	err := l.file.Close()
	l.file = nil
	return err
}
