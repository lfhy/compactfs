package clusterruntime

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// Dependencies are owned by one Step call. An error may follow a durable
// partial publication; the caller must reload the exact records on retry.
type migrationInitializationTransitionIO struct {
	WriteState                   func(string, migrationRolloutState) error
	PublishFile                  func(context.Context, string, []byte, int64) error
	ResumeServing                func(context.Context, string, map[string]string) (cm.HashiCorpFirstStartServingReleaseResult, error)
	ResumeServingWithMemberCheck func(context.Context, string, map[string]string, cm.HashiCorpFirstStartServingReleaseMemberCheck) (cm.HashiCorpFirstStartServingReleaseResult, error)
}

func defaultMigrationInitializationTransitionIO() migrationInitializationTransitionIO {
	return migrationInitializationTransitionIO{WriteState: writeMigrationRolloutState, PublishFile: publishMigrationInitializationTransitionFile, ResumeServing: cm.ResumeHashiCorpFirstStartServingRelease, ResumeServingWithMemberCheck: cm.ResumeHashiCorpFirstStartServingReleaseWithMemberCheck}
}

// Cancellation can follow a successful local state Sync. Report it to the
// caller without claiming that the visible state was rolled back.
func writeMigrationInitializationTransitionState(ctx context.Context, ops migrationInitializationTransitionIO, path string, state migrationRolloutState) error {
	if ctx == nil || ops.WriteState == nil {
		return ErrMigrationRolloutState
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return errors.Join(ops.WriteState(path, state), ctx.Err())
}

type migrationInitializationTransitionDurability struct {
	SyncFile      func(*os.File) error
	SyncDirectory func(*os.File) error
}

func publishMigrationInitializationTransitionFile(ctx context.Context, path string, raw []byte, limit int64) error {
	return publishMigrationInitializationTransitionFileWithIO(ctx, path, raw, limit, migrationInitializationTransitionDurability{func(f *os.File) error { return f.Sync() }, func(f *os.File) error { return f.Sync() }})
}

// Same-directory temporary file + hard-link provides no-replace publication.
// An exact visible file is re-synchronized before success, including the
// containing directory, so a failed prior Sync never becomes a false success.
func publishMigrationInitializationTransitionFileWithIO(ctx context.Context, path string, raw []byte, limit int64, ops migrationInitializationTransitionDurability) error {
	if ctx == nil || ops.SyncFile == nil || ops.SyncDirectory == nil || len(raw) == 0 || int64(len(raw)) > limit {
		return ErrMigrationRolloutState
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateMigrationRolloutPath("initialization record", path); err != nil {
		return err
	}
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		tmp, err := os.CreateTemp(filepath.Dir(path), ".compactfs-initialization-*")
		if err != nil {
			return err
		}
		name := tmp.Name()
		defer os.Remove(name)
		if err := tmp.Chmod(0600); err != nil {
			tmp.Close()
			return err
		}
		if _, err := tmp.Write(raw); err != nil {
			tmp.Close()
			return err
		}
		if err := ops.SyncFile(tmp); err != nil {
			tmp.Close()
			return err
		}
		if err := tmp.Close(); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := os.Link(name, path); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
	} else if err != nil {
		return err
	}
	// Read, compare and synchronize the same bounded regular descriptor.
	file, err := openMigrationInitializationTransitionSync(path)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > limit {
		return ErrMigrationRolloutState
	}
	check := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := validateMigrationRolloutPath("initialization record", path); err != nil {
			return err
		}
		named, err := os.Lstat(path)
		if err != nil {
			return err
		}
		current, err := file.Stat()
		if err != nil {
			return err
		}
		if !named.Mode().IsRegular() || !os.SameFile(info, named) || !os.SameFile(info, current) || current.Size() != int64(len(raw)) {
			return ErrMigrationRolloutState
		}
		if _, err := file.Seek(0, io.SeekStart); err != nil {
			return err
		}
		got, err := io.ReadAll(io.LimitReader(file, limit+1))
		if err != nil {
			return err
		}
		after, err := file.Stat()
		if err != nil {
			return err
		}
		if !bytes.Equal(got, raw) || after.Size() != current.Size() || !after.ModTime().Equal(current.ModTime()) {
			return ErrMigrationRolloutState
		}
		return nil
	}
	if err := check(); err != nil {
		return err
	}
	if err := ops.SyncFile(file); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	syncErr := ops.SyncDirectory(dir)
	closeErr := dir.Close()
	if err := errors.Join(syncErr, closeErr); err != nil {
		return err
	}
	if err := check(); err != nil {
		return err
	}
	return errors.Join(file.Close(), ctx.Err())
}
