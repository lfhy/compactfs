//go:build linux

package backend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// AcquireOwner serializes with other Local owner operations in the same
// directory, then publishes a provider-unique immutable marker. The directory
// flock is advisory and process-lifetime independent: all new CompactFS owner
// operations participate before touching the marker namespace.
func (b *Local) AcquireOwner(ctx context.Context, key string) (OwnerLease, error) {
	if err := ctx.Err(); err != nil {
		return OwnerLease{}, err
	}
	token, err := newOwnerToken()
	if err != nil {
		return OwnerLease{}, err
	}
	data, err := ownerBytes(token)
	if err != nil {
		return OwnerLease{}, err
	}
	name, err := b.filename(key)
	if err != nil {
		return OwnerLease{}, err
	}
	directory, err := b.objectDirectory(name)
	if err != nil {
		return OwnerLease{}, err
	}
	dir, err := os.Open(directory)
	if err != nil {
		return OwnerLease{}, fmt.Errorf("open owner directory: %w", err)
	}
	defer dir.Close()
	if err := lockOwnerDirectory(ctx, dir); err != nil {
		return OwnerLease{}, err
	}
	defer unlockOwnerDirectory(dir)

	if err := ctx.Err(); err != nil {
		return OwnerLease{}, err
	}
	if err := b.PutImmutable(ctx, key, bytes.NewReader(data), int64(len(data))); err != nil {
		return OwnerLease{}, err
	}
	return OwnerLease{value: token}, nil
}

// ReleaseOwner compares the complete marker while holding the same directory
// flock used by acquisition. A replacement marker is never deleted.
func (b *Local) ReleaseOwner(ctx context.Context, key string, lease OwnerLease) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := ownerBytes(lease.value); err != nil {
		return ErrOwnerLost
	}
	name, err := b.filename(key)
	if err != nil {
		return err
	}
	directory := filepath.Dir(name)
	dir, err := os.Open(directory)
	if errors.Is(err, os.ErrNotExist) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("open owner directory: %w", err)
	}
	defer dir.Close()
	if err := lockOwnerDirectory(ctx, dir); err != nil {
		return err
	}
	defer unlockOwnerDirectory(dir)

	if err := ctx.Err(); err != nil {
		return err
	}
	marker, err := os.Open(name)
	if errors.Is(err, os.ErrNotExist) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("open owner marker: %w", err)
	}
	info, statErr := marker.Stat()
	data, readErr := io.ReadAll(io.LimitReader(marker, 65))
	closeErr := marker.Close()
	if err := errors.Join(statErr, readErr, closeErr); err != nil {
		return fmt.Errorf("read owner marker: %w", err)
	}
	if !info.Mode().IsRegular() || !sameOwnerToken(data, lease.value) {
		return ErrOwnerLost
	}
	if err := os.Remove(name); errors.Is(err, os.ErrNotExist) {
		return ErrNotFound
	} else if err != nil {
		return fmt.Errorf("delete owner marker: %w", err)
	}
	if err := unix.Fsync(int(dir.Fd())); err != nil {
		return fmt.Errorf("sync owner directory: %w", err)
	}
	return nil
}

func lockOwnerDirectory(ctx context.Context, dir *os.File) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := unix.Flock(int(dir.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			return nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
			return fmt.Errorf("lock owner directory: %w", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Millisecond):
		}
	}
}

func unlockOwnerDirectory(dir *os.File) {
	_ = unix.Flock(int(dir.Fd()), unix.LOCK_UN)
}

var _ ImmutableOwnerStore = (*Local)(nil)
