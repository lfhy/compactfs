package core

import (
	"context"
	"errors"
	"syscall"

	"github.com/lfhy/compactfs/fs/meta"
)

// VersionedAccess is an optional Access extension for compare-and-swap
// publication without adding required methods to every existing adapter.
// Versions describe the accepted namespace image, not unflushed handle state.
// Callers must finish and synchronize data writes before taking a token they
// intend to publish or replace.
type VersionedAccess interface {
	EntryVersion(context.Context, uint64, string) (meta.EntryVersion, error)
	// RenameEntryCAS compares both the source dentry and the destination
	// dentry in one namespace transaction. A zero destination token requires
	// the name to be absent; a zero source token is invalid.
	RenameEntryCAS(context.Context, uint64, string, uint64, string, meta.EntryVersion, meta.EntryVersion) error
	UnlinkEntryCAS(context.Context, uint64, string, meta.UnlinkKind, meta.EntryVersion) error
}

// VersionedPathAccess is the path-safe extension used by adapters which resolve
// textual paths before the final comparison. Non-empty ancestry must be exactly
// the union of the root-to-final-parent chains and is checked in the same
// namespace transaction, so a moved ancestor or unrelated token cannot
// redirect publication.
type VersionedPathAccess interface {
	VersionedAccess
	RenameEntryPathCAS(context.Context, uint64, string, uint64, string, meta.EntryVersion, meta.EntryVersion, []meta.DentryVersion) error
	UnlinkEntryPathCAS(context.Context, uint64, string, meta.UnlinkKind, meta.EntryVersion, []meta.DentryVersion) error
}

func (f *FileSystem) EntryVersion(ctx context.Context, parent uint64, name string) (meta.EntryVersion, error) {
	if err := ctx.Err(); err != nil {
		return meta.EntryVersion{}, err
	}
	return f.namespace.EntryVersion(parent, name)
}

// RenameEntryCAS atomically moves the observed source over the observed
// destination only when both match. A zero destination token requires the
// destination to be absent, which makes a synced temporary file into an atomic
// create-if-absent publication. The destination's open orphan, history and raw
// retirement semantics use the same paths as ordinary rename.
func versionedError(err error) error {
	if errors.Is(err, meta.ErrVersionConflict) {
		return errors.Join(syscall.ESTALE, err)
	}
	return err
}

func (f *FileSystem) RenameEntryCAS(ctx context.Context, parent uint64, name string, newParent uint64, newName string, source, destination meta.EntryVersion) error {
	return f.RenameEntryPathCAS(ctx, parent, name, newParent, newName, source, destination, nil)
}

// RenameEntryPathCAS additionally checks every observed ancestor directory in
// the namespace commit. Root-relative adapters use this entry so resolving
// /a/b cannot publish into a directory moved away between resolution and CAS.
func (f *FileSystem) RenameEntryPathCAS(ctx context.Context, parent uint64, name string, newParent uint64, newName string, source, destination meta.EntryVersion, ancestry []meta.DentryVersion) error {
	if err := source.Validate(); err != nil {
		return versionedError(err)
	}
	if source.IsZero() {
		return versionedError(meta.ErrVersionConflict)
	}
	if err := destination.Validate(); err != nil {
		return versionedError(err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	plan := meta.MutationPlan{ExpectedSource: &source, Expected: &destination, Ancestry: append([]meta.DentryVersion(nil), ancestry...)}
	return versionedError(f.renameEntryFlagsWithPlan(ctx, parent, name, newParent, newName, 0, plan))
}

// UnlinkEntryCAS removes one name only while its current version equals
// expected. A zero token is rejected: callers must first observe the exact
// inode image they intend to delete.
func (f *FileSystem) UnlinkEntryCAS(ctx context.Context, parent uint64, name string, kind meta.UnlinkKind, expected meta.EntryVersion) error {
	return f.UnlinkEntryPathCAS(ctx, parent, name, kind, expected, nil)
}

// UnlinkEntryPathCAS also checks the adapter's observed directory ancestry in
// the same namespace transaction as the final unlink.
func (f *FileSystem) UnlinkEntryPathCAS(ctx context.Context, parent uint64, name string, kind meta.UnlinkKind, expected meta.EntryVersion, ancestry []meta.DentryVersion) error {
	if err := expected.Validate(); err != nil {
		return versionedError(err)
	}
	if expected.IsZero() {
		return versionedError(meta.ErrVersionConflict)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	plan := meta.MutationPlan{Expected: &expected, Ancestry: append([]meta.DentryVersion(nil), ancestry...)}
	return versionedError(f.unlinkWithPlan(ctx, parent, name, kind, plan))
}

func (f *FileSystem) verifyEntryVersion(parent uint64, name string, expected *meta.EntryVersion) error {
	if expected == nil {
		return nil
	}
	current, err := f.namespace.EntryVersion(parent, name)
	if expected.IsZero() {
		if errors.Is(err, meta.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		return meta.ErrVersionConflict
	}
	if errors.Is(err, meta.ErrNotFound) {
		return meta.ErrVersionConflict
	}
	if err != nil {
		return err
	}
	if current != *expected {
		return meta.ErrVersionConflict
	}
	return nil
}

var (
	_ VersionedAccess     = (*FileSystem)(nil)
	_ VersionedPathAccess = (*FileSystem)(nil)
)
