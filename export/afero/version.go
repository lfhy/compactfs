package afero

import (
	"errors"
	"os"
	"syscall"

	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// Conditional calls describe an observation, not a create-if-missing request.
// A path that vanished after EntryVersion is a stale observation and must be
// distinguishable from an unconditional ENOENT.
func versionResolutionError(err error) error {
	if errors.Is(err, meta.ErrNotFound) || errors.Is(err, os.ErrNotExist) {
		return meta.ErrVersionConflict
	}
	return err
}

// EntryVersion returns the opaque accepted version of the exact final path,
// without following a symlink. Callers use it with RenameCAS or RemoveCAS.
// Unflushed writes are not part of the accepted namespace image; Sync the file
// before taking a source token intended for publication. The call does not
// establish a metadata fsync barrier.
func (f *FS) EntryVersion(name string) (meta.EntryVersion, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.ready(); err != nil {
		return meta.EntryVersion{}, pathError("version", name, err)
	}
	versioned, ok := f.storage.(core.VersionedAccess)
	if !ok {
		return meta.EntryVersion{}, pathError("version", name, syscall.ENOTSUP)
	}
	clean, _, err := cleanName(name)
	if err != nil {
		return meta.EntryVersion{}, pathError("version", name, err)
	}
	parent, base, err := f.parent(clean)
	if err != nil {
		return meta.EntryVersion{}, pathError("version", name, err)
	}
	version, err := versioned.EntryVersion(f.ctx, parent.Inode, base)
	return version, pathError("version", name, err)
}

// pathAncestry records the actual root-to-parent directory chain. The final
// namespace transaction compares these observations together, so a moved
// directory cannot redirect a path after this adapter resolved it.
func (f *FS) pathAncestry(versioned core.VersionedAccess, parent uint64) ([]meta.DentryVersion, error) {
	var ancestry []meta.DentryVersion
	seen := make(map[uint64]bool)
	for parent != 1 {
		if seen[parent] || len(ancestry) >= 256 {
			return nil, syscall.ELOOP
		}
		seen[parent] = true
		dir, err := f.storage.GetAttr(f.ctx, parent)
		if err != nil {
			return nil, err
		}
		if dir.Kind != meta.KindDirectory {
			return nil, syscall.ENOTDIR
		}
		version, err := versioned.EntryVersion(f.ctx, dir.Parent, dir.Name)
		if err != nil {
			return nil, err
		}
		if version.Inode != parent {
			return nil, meta.ErrVersionConflict
		}
		ancestry = append(ancestry, meta.DentryVersion{Parent: dir.Parent, Name: dir.Name, Version: version})
		parent = dir.Parent
	}
	return ancestry, nil
}

func mergeAncestry(groups ...[]meta.DentryVersion) ([]meta.DentryVersion, error) {
	type dentryKey struct {
		parent uint64
		name   string
	}
	merged := make([]meta.DentryVersion, 0)
	seen := make(map[dentryKey]meta.DentryVersion)
	for _, group := range groups {
		for _, item := range group {
			key := dentryKey{parent: item.Parent, name: item.Name}
			if previous, ok := seen[key]; ok {
				if previous != item {
					return nil, meta.ErrVersionConflict
				}
				continue
			}
			seen[key] = item
			merged = append(merged, item)
		}
	}
	return merged, nil
}

// RenameCAS atomically publishes a prepared source only if both final entries
// and every observed ancestor directory still match. A zero destination token
// means the destination must not exist. This is an application extension to
// afero.Fs; the standard Rename method remains unconditional POSIX rename.
func (f *FS) RenameCAS(oldname, newname string, source, destination meta.EntryVersion) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	wrap := func(err error) error {
		if err == nil {
			return nil
		}
		return &os.LinkError{Op: "rename_cas", Old: oldname, New: newname, Err: storageError(versionResolutionError(err))}
	}
	if err := f.ready(); err != nil {
		return wrap(err)
	}
	versioned, ok := f.storage.(core.VersionedPathAccess)
	if !ok {
		return wrap(syscall.ENOTSUP)
	}
	oldclean, olddir, err := cleanName(oldname)
	if err != nil {
		return wrap(err)
	}
	newclean, newdir, err := cleanName(newname)
	if err != nil {
		return wrap(err)
	}
	sourceEntry, err := f.lookupNoFollow(oldclean, olddir)
	if err != nil {
		return wrap(err)
	}
	parent, base, err := f.parent(newclean)
	if err != nil {
		return wrap(err)
	}
	if newdir && sourceEntry.Kind != meta.KindDirectory {
		return wrap(syscall.ENOTDIR)
	}
	sourceAncestry, err := f.pathAncestry(versioned, sourceEntry.Parent)
	if err != nil {
		return wrap(err)
	}
	targetAncestry, err := f.pathAncestry(versioned, parent.Inode)
	if err != nil {
		return wrap(err)
	}
	ancestry, err := mergeAncestry(sourceAncestry, targetAncestry)
	if err != nil {
		return wrap(err)
	}
	// Ancestry is sampled after the initial walk. Re-resolve both textual paths
	// before committing so a directory moved during that sampling window cannot
	// turn an old pathname into a transaction against its new location. The CAS
	// itself rechecks the recorded ancestry and final dentries under one lock.
	againSource, err := f.lookupNoFollow(oldclean, olddir)
	if err != nil {
		if errors.Is(err, meta.ErrNotFound) {
			err = meta.ErrVersionConflict
		}
		return wrap(err)
	}
	againParent, againBase, err := f.parent(newclean)
	if err != nil {
		if errors.Is(err, meta.ErrNotFound) {
			err = meta.ErrVersionConflict
		}
		return wrap(err)
	}
	if againSource.Inode != sourceEntry.Inode || againSource.Parent != sourceEntry.Parent || againSource.Name != sourceEntry.Name ||
		againParent.Inode != parent.Inode || againBase != base {
		return wrap(meta.ErrVersionConflict)
	}
	// The caller supplies the source token after its own Sync/Close. This
	// adapter must not flush pending data here because that would advance the
	// source version the caller asked us to compare.
	err = versioned.RenameEntryPathCAS(f.ctx, sourceEntry.Parent, sourceEntry.Name, parent.Inode, base, source, destination, ancestry)
	return wrap(err)
}

// RemoveCAS removes one name only while it still matches expected. A zero
// expectation is rejected because callers must observe the present inode they
// intend to delete.
func (f *FS) RemoveCAS(name string, expected meta.EntryVersion) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.ready(); err != nil {
		return pathError("remove_cas", name, err)
	}
	versioned, ok := f.storage.(core.VersionedPathAccess)
	if !ok {
		return pathError("remove_cas", name, syscall.ENOTSUP)
	}
	if expected.IsZero() {
		return pathError("remove_cas", name, meta.ErrVersionConflict)
	}
	clean, directory, err := cleanName(name)
	if err != nil {
		return pathError("remove_cas", name, err)
	}
	entry, err := f.lookupNoFollow(clean, directory)
	if err == nil && entry.Inode == 1 {
		err = syscall.EBUSY
	}
	if err == nil {
		var ancestry []meta.DentryVersion
		ancestry, err = f.pathAncestry(versioned, entry.Parent)
		if err == nil {
			var again meta.Entry
			again, err = f.lookupNoFollow(clean, directory)
			if errors.Is(err, meta.ErrNotFound) {
				err = meta.ErrVersionConflict
			}
			if err == nil && (again.Inode != entry.Inode || again.Parent != entry.Parent || again.Name != entry.Name) {
				err = meta.ErrVersionConflict
			}
		}
		if err == nil {
			err = versioned.UnlinkEntryPathCAS(f.ctx, entry.Parent, entry.Name, meta.UnlinkAny, expected, ancestry)
		}
	}
	return pathError("remove_cas", name, versionResolutionError(err))
}

var (
	_ interface {
		EntryVersion(string) (meta.EntryVersion, error)
		RenameCAS(string, string, meta.EntryVersion, meta.EntryVersion) error
		RemoveCAS(string, meta.EntryVersion) error
	} = (*FS)(nil)
)
