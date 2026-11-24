package core

import (
	"bytes"
	"context"
	"syscall"
)

const unsupportedCapabilityXattr = "security.capability"

// GetXattr returns an owned copy of an inode attribute, including an empty
// value. A missing attribute returns ENODATA, independently of inode ENOENT.
func (f *FileSystem) GetXattr(ctx context.Context, inode uint64, name string) ([]byte, error) {
	if name == unsupportedCapabilityXattr {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, _, err := f.namespace.GetChunk(inode, -1); err != nil {
			return nil, err
		}
		// Shared killpriv is not yet implemented for direct I/O. Never expose
		// an executable file capability supplied through a lower-level image.
		return nil, syscall.ENODATA
	}
	return f.namespace.GetXattr(ctx, inode, name)
}

// ListXattr returns byte-sorted names with one NUL after each name. Permission
// filtering belongs to the export; remote identities retain whole-volume access.
func (f *FileSystem) ListXattr(ctx context.Context, inode uint64) ([]byte, error) {
	names, err := f.namespace.ListXattr(ctx, inode)
	if err != nil {
		return nil, err
	}
	// The namespace list is caller-owned; compact it without another buffer.
	out, remaining := names[:0], names
	for len(remaining) != 0 {
		i := bytes.IndexByte(remaining, 0)
		if string(remaining[:i]) != unsupportedCapabilityXattr {
			out = append(out, remaining[:i+1]...)
		}
		remaining = remaining[i+1:]
	}
	return out, nil
}

// SetXattr atomically replaces one attribute and ctime. Flags are Linux
// XATTR_CREATE=1 / XATTR_REPLACE=2; zero creates or replaces.
func (f *FileSystem) SetXattr(ctx context.Context, inode uint64, name string, value []byte, flags uint32) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if name == unsupportedCapabilityXattr {
		return syscall.EOPNOTSUPP
	}
	return f.mutateXattr(ctx, inode, "setxattr", func() error {
		return f.namespace.CheckSetXattr(ctx, inode, name, value, flags)
	}, func() error {
		return f.namespace.SetXattr(ctx, inode, name, value, flags)
	})
}

func (f *FileSystem) RemoveXattr(ctx context.Context, inode uint64, name string) error {
	return f.mutateXattr(ctx, inode, "removexattr", func() error {
		return f.namespace.CheckRemoveXattr(ctx, inode, name)
	}, func() error {
		return f.namespace.RemoveXattr(ctx, inode, name)
	})
}

func (f *FileSystem) mutateXattr(ctx context.Context, inode uint64, operation string, preflight, mutate func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.history == nil {
		if err := mutate(); err != nil {
			return err
		}
		f.markHandleDirty(inode)
		return nil
	}
	f.history.topology.Lock()
	defer f.history.topology.Unlock()
	if err := f.checkpointHistoryJournalLocked(ctx); err != nil {
		return err
	}
	// Under the same history gate, reject invalid flags, missing/repeated names
	// and capacity failures before retaining an otherwise unnecessary preimage.
	if err := preflight(); err != nil {
		return err
	}
	if inode != 1 {
		if _, err := f.recordHistory(ctx, inode, operation, "", 0, 0); err != nil {
			return err
		}
	}
	if err := mutate(); err != nil {
		return err
	}
	f.markHandleDirty(inode)
	return f.syncHistoryMetadata(ctx)
}
