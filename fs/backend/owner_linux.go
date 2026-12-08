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
	if errors.Is(err, os.ErrNotExist) {
		// A changed directory cache must not turn an operator-replaced member
		// tree into a permanent failure: drop the stale entry and recreate it.
		if directory, err = b.recreateObjectDirectory(directory); err == nil {
			dir, err = os.Open(directory)
		}
	}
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
	marker, _, err := openOwnerMarkerFile(name)
	if err != nil {
		switch {
		case errors.Is(err, ErrNotFound):
			return ErrNotFound
		case errors.Is(err, ErrNotOwnerMarker), errors.Is(err, ErrOwnerChanged):
			return ErrOwnerLost
		default:
			return fmt.Errorf("open owner marker: %w", err)
		}
	}
	data, readErr := io.ReadAll(io.LimitReader(marker, 65))
	closeErr := marker.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return fmt.Errorf("read owner marker: %w", err)
	}
	if !sameOwnerToken(data, lease.value) {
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

// InspectOwner reads the exact marker under the directory lock shared with
// acquisition and release. It is diagnostic only and creates no lease.
func (b *Local) InspectOwner(ctx context.Context, key string) (OwnerMarker, error) {
	if err := ctx.Err(); err != nil {
		return OwnerMarker{}, err
	}
	clean, err := cleanKey(key)
	if err != nil {
		return OwnerMarker{}, err
	}
	name, err := b.filename(clean)
	if err != nil {
		return OwnerMarker{}, err
	}
	directory := filepath.Dir(name)
	dir, err := os.Open(directory)
	if errors.Is(err, os.ErrNotExist) {
		return OwnerMarker{}, ErrNotFound
	}
	if err != nil {
		return OwnerMarker{}, fmt.Errorf("open owner directory: %w", err)
	}
	defer dir.Close()
	if err := lockOwnerDirectory(ctx, dir); err != nil {
		return OwnerMarker{}, err
	}
	defer unlockOwnerDirectory(dir)
	if err := ctx.Err(); err != nil {
		return OwnerMarker{}, err
	}
	return readOwnerMarkerFile(ctx, clean, name)
}

// RemoveOwnerIfUnchanged re-reads and compares the complete marker while
// holding the directory lock, then deletes it and syncs the directory. It is
// an offline recovery primitive, not evidence that an owner is dead.
func (b *Local) RemoveOwnerIfUnchanged(ctx context.Context, key string, observed OwnerMarker) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	clean, err := cleanKey(key)
	if err != nil {
		return err
	}
	if !observed.Valid() || observed.key != clean {
		return ErrOwnerChanged
	}
	name, err := b.filename(clean)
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
	owner, err := readOwnerMarkerFile(ctx, clean, name)
	if err != nil {
		return err
	}
	if owner.Fingerprint() != observed.Fingerprint() || owner.condition != observed.condition {
		return ErrOwnerChanged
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

func readOwnerMarkerFile(ctx context.Context, key, name string) (OwnerMarker, error) {
	marker, info, err := openOwnerMarkerFile(name)
	if err != nil {
		return OwnerMarker{}, err
	}
	owner, readErr := inspectOwnerMarker(ctx, key, "", marker)
	closeErr := marker.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return OwnerMarker{}, fmt.Errorf("read owner marker: %w", err)
	}
	if owner.Size() != info.Size {
		return OwnerMarker{}, errors.New("owner marker changed while reading")
	}
	return owner, nil
}

// openOwnerMarkerFile avoids blocking on FIFOs or invoking device drivers. It
// first obtains an O_PATH descriptor, requires a regular file, then reopens the
// same inode read-only with O_NONBLOCK and verifies that path replacement did
// not occur between the two opens.
func openOwnerMarkerFile(name string) (*os.File, unix.Stat_t, error) {
	var expected unix.Stat_t
	pathFD, err := unix.Open(name, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if errors.Is(err, syscall.ENOENT) {
		return nil, expected, ErrNotFound
	}
	if err != nil {
		return nil, expected, fmt.Errorf("open owner marker path: %w", err)
	}
	statErr := unix.Fstat(pathFD, &expected)
	closeErr := unix.Close(pathFD)
	if err := errors.Join(statErr, closeErr); err != nil {
		return nil, expected, fmt.Errorf("stat owner marker path: %w", err)
	}
	if expected.Mode&uint32(unix.S_IFMT) != uint32(unix.S_IFREG) {
		return nil, expected, ErrNotOwnerMarker
	}
	fd, err := unix.Open(name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if errors.Is(err, syscall.ENOENT) {
		return nil, expected, ErrNotFound
	}
	if err != nil {
		return nil, expected, fmt.Errorf("open owner marker: %w", err)
	}
	var actual unix.Stat_t
	if err := unix.Fstat(fd, &actual); err != nil {
		_ = unix.Close(fd)
		return nil, expected, fmt.Errorf("stat owner marker: %w", err)
	}
	if actual.Mode&uint32(unix.S_IFMT) != uint32(unix.S_IFREG) || actual.Dev != expected.Dev || actual.Ino != expected.Ino || actual.Size != expected.Size {
		_ = unix.Close(fd)
		return nil, expected, ErrOwnerChanged
	}
	marker := os.NewFile(uintptr(fd), name)
	if marker == nil {
		_ = unix.Close(fd)
		return nil, expected, errors.New("open owner marker: invalid file descriptor")
	}
	return marker, actual, nil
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
var _ ImmutableOwnerMaintenance = (*Local)(nil)
