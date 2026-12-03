package authority

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	stdio "io"
	"os"
	"path/filepath"

	"github.com/lfhy/compactfs/utils"
)

// These dependencies are scoped to one call, never process-global hooks.
// Tests can fail a real durability edge and then resume through the public API.
type firstStartServingReleaseIO struct {
	SyncFile     func(*os.File) error
	SyncDir      func(string) error
	PublishGrant func(string, []byte) error
}

func defaultFirstStartServingReleaseIO() firstStartServingReleaseIO {
	return firstStartServingReleaseIO{
		SyncFile:     func(file *os.File) error { return file.Sync() },
		SyncDir:      utils.SyncDir,
		PublishGrant: publishHashicorpFirstStartActivationFile,
	}
}

func ensureFirstStartServingReleaseDurable(ctx context.Context, path string, raw []byte, limit int64, ops firstStartServingReleaseIO) (err error) {
	if err := servingReleaseContext(ctx); err != nil {
		return err
	}
	if err := rejectHashiCorpStatePathSymlinks(path); err != nil {
		return err
	}
	file, info, err := openHashiCorpRegularFile(path, limit)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	got, err := stdio.ReadAll(stdio.LimitReader(file, limit+1))
	if err != nil {
		return err
	}
	after, err := file.Stat()
	if err != nil {
		return err
	}
	if !bytes.Equal(got, raw) || after.Size() != info.Size() || after.Size() != int64(len(got)) {
		return ErrMigrationFork
	}
	if err := servingReleaseContext(ctx); err != nil {
		return err
	}
	if err := ops.SyncFile(file); err != nil {
		return err
	}
	if err := ops.SyncDir(filepath.Dir(path)); err != nil {
		return err
	}
	if err := servingReleaseContext(ctx); err != nil {
		return err
	}
	// Bind the synchronized descriptor to the still-current regular path and
	// reject a known replacement before treating this edge as durable.
	current, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !current.Mode().IsRegular() || !os.SameFile(after, current) {
		return ErrMigrationMismatch
	}
	check, err := readHashiCorpRegularFile(path, limit)
	if err != nil {
		return err
	}
	if !bytes.Equal(check, raw) {
		return ErrMigrationFork
	}
	return servingReleaseContext(ctx)
}

func publishFirstStartServingReleaseFile(path string, raw []byte, limit int64, ops firstStartServingReleaseIO) (err error) {
	if len(raw) == 0 || int64(len(raw)) > limit {
		return fmt.Errorf("%w: release record exceeds bound", ErrMigrationMismatch)
	}
	if err := rejectHashiCorpStatePathSymlinks(path); err != nil {
		return err
	}
	if _, err := os.Lstat(path); err == nil {
		got, err := readHashiCorpRegularFile(path, limit)
		if err != nil {
			return err
		}
		if !bytes.Equal(got, raw) {
			return ErrMigrationFork
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	temporary, err := os.CreateTemp(filepath.Dir(path), ".compactfs-serving-release-*")
	if err != nil {
		return err
	}
	name := temporary.Name()
	closed := false
	defer func() {
		if !closed {
			err = errors.Join(err, temporary.Close())
		}
		if removeErr := os.Remove(name); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			err = errors.Join(err, removeErr)
		}
	}()
	if err := temporary.Chmod(0600); err != nil {
		return err
	}
	if _, err := temporary.Write(raw); err != nil {
		return err
	}
	if err := ops.SyncFile(temporary); err != nil {
		return err
	}
	if err := temporary.Close(); err != nil {
		closed = true
		return err
	}
	closed = true
	if err := os.Link(name, path); err != nil {
		if errors.Is(err, os.ErrExist) {
			got, readErr := readHashiCorpRegularFile(path, limit)
			if readErr != nil {
				return readErr
			}
			if !bytes.Equal(got, raw) {
				return ErrMigrationFork
			}
			return nil
		}
		return err
	}
	return ops.SyncDir(filepath.Dir(path))
}
