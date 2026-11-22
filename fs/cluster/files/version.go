package files

import (
	"context"
	"errors"
	"syscall"

	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

func versionedAccess(fs core.Access) (core.VersionedAccess, bool) {
	versioned, ok := fs.(core.VersionedAccess)
	return versioned, ok
}

func versionedPathAccess(fs core.Access) (core.VersionedPathAccess, bool) {
	versioned, ok := fs.(core.VersionedPathAccess)
	return versioned, ok
}

func checkExpectedVersion(ctx context.Context, fs core.VersionedAccess, parent uint64, name string, expected meta.EntryVersion) error {
	if err := expected.Validate(); err != nil {
		return err
	}
	current, err := fs.EntryVersion(ctx, parent, name)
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
	if current != expected {
		return meta.ErrVersionConflict
	}
	return nil
}

func (c *Client) entryVersioning() bool {
	c.connectionMu.RLock()
	defer c.connectionMu.RUnlock()
	return c.info.EntryVersioning
}

func (c *Client) entryPathVersioning() bool {
	c.connectionMu.RLock()
	defer c.connectionMu.RUnlock()
	return c.info.EntryPathVersioning
}

func (c *Client) EntryVersion(ctx context.Context, parent uint64, name string) (meta.EntryVersion, error) {
	if !c.entryVersioning() {
		return meta.EntryVersion{}, syscall.ENOTSUP
	}
	r, err := c.call(ctx, "entry_version", request{Parent: parent, Name: name})
	if err != nil {
		return meta.EntryVersion{}, err
	}
	if r.Version == nil || r.Version.IsZero() {
		return meta.EntryVersion{}, errors.New("missing entry version")
	}
	if err := r.Version.Validate(); err != nil {
		return meta.EntryVersion{}, err
	}
	return *r.Version, nil
}

func (c *Client) RenameEntryCAS(ctx context.Context, parent uint64, name string, newParent uint64, newName string, source, destination meta.EntryVersion) error {
	if !c.entryVersioning() {
		return syscall.ENOTSUP
	}
	if err := source.Validate(); err != nil {
		return err
	}
	if source.IsZero() {
		return meta.ErrVersionConflict
	}
	if err := destination.Validate(); err != nil {
		return err
	}
	_, err := c.call(ctx, "rename_entry", request{Parent: parent, Name: name, NewParent: newParent, NewName: newName, SourceExpected: &source, Expected: &destination})
	return err
}

func (c *Client) RenameEntryPathCAS(ctx context.Context, parent uint64, name string, newParent uint64, newName string, source, destination meta.EntryVersion, ancestry []meta.DentryVersion) error {
	if !c.entryPathVersioning() {
		return syscall.ENOTSUP
	}
	if err := source.Validate(); err != nil {
		return err
	}
	if source.IsZero() {
		return meta.ErrVersionConflict
	}
	if err := destination.Validate(); err != nil {
		return err
	}
	_, err := c.call(ctx, "rename_entry", request{Parent: parent, Name: name, NewParent: newParent, NewName: newName, SourceExpected: &source, Expected: &destination, PathGuarded: true, Ancestry: append([]meta.DentryVersion(nil), ancestry...)})
	return err
}

func (c *Client) UnlinkEntryCAS(ctx context.Context, parent uint64, name string, kind meta.UnlinkKind, expected meta.EntryVersion) error {
	if !c.entryVersioning() {
		return syscall.ENOTSUP
	}
	if err := expected.Validate(); err != nil {
		return err
	}
	if expected.IsZero() {
		return meta.ErrVersionConflict
	}
	_, err := c.call(ctx, "unlink", request{Parent: parent, Name: name, UnlinkKind: kind, Expected: &expected})
	return err
}

func (c *Client) UnlinkEntryPathCAS(ctx context.Context, parent uint64, name string, kind meta.UnlinkKind, expected meta.EntryVersion, ancestry []meta.DentryVersion) error {
	if !c.entryPathVersioning() {
		return syscall.ENOTSUP
	}
	if err := expected.Validate(); err != nil {
		return err
	}
	if expected.IsZero() {
		return meta.ErrVersionConflict
	}
	_, err := c.call(ctx, "unlink", request{Parent: parent, Name: name, UnlinkKind: kind, Expected: &expected, PathGuarded: true, Ancestry: append([]meta.DentryVersion(nil), ancestry...)})
	return err
}

var (
	_ core.VersionedAccess     = (*Client)(nil)
	_ core.VersionedPathAccess = (*Client)(nil)
)
