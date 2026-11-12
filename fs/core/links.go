package core

import (
	"context"
	"errors"
	"path"

	"github.com/lfhy/compactfs/fs/meta"
)

func (f *FileSystem) Link(ctx context.Context, inode, parent uint64, name string) (meta.Entry, error) {
	if f.history != nil {
		f.history.topology.Lock()
		defer f.history.topology.Unlock()
		if err := f.checkpointHistoryJournalLocked(ctx); err != nil {
			return meta.Entry{}, err
		}
	}
	f.topologyMu.Lock()
	entry, err := f.namespace.Link(ctx, inode, parent, name)
	f.topologyMu.Unlock()
	if err != nil {
		return meta.Entry{}, err
	}
	entry, err = f.Attr(inode)
	entry.Parent, entry.Name = parent, name
	if err == nil && f.history != nil {
		err = f.syncHistoryMetadata(ctx)
	}
	return entry, err
}

func (f *FileSystem) Unlink(ctx context.Context, parent uint64, name string) error {
	if f.history != nil {
		f.history.topology.Lock()
		defer f.history.topology.Unlock()
		if err := f.checkpointHistoryJournalLocked(ctx); err != nil {
			return err
		}
		v, err := f.historyImageAt(ctx, parent, name, "unlink")
		if err != nil {
			return err
		}
		if _, err := f.namespace.Store().RecordHistory(ctx, []meta.HistoryVersion{v}, f.history.retention); err != nil {
			return err
		}
		if err := f.unlinkEntry(ctx, parent, name); err != nil {
			return err
		}
		return f.syncHistoryMetadata(ctx)
	}
	return f.unlinkEntry(ctx, parent, name)
}

func (f *FileSystem) unlinkEntry(ctx context.Context, parent uint64, name string) error {
	removed, err := f.mutateDentry(ctx, func() (meta.Entry, error) {
		return f.namespace.LookupAttr(parent, name)
	}, func(retain bool) (meta.Entry, error) {
		if retain {
			return f.namespace.UnlinkRetained(ctx, parent, name)
		}
		return f.namespace.Unlink(ctx, parent, name)
	})
	if err != nil || removed.Inode == 0 {
		return err
	}
	f.retireReplaced(removed)
	if len(removed.Chunks) != 0 && f.staging != nil && f.staging.UnderPressure() {
		return f.syncStagedMetadata(ctx)
	}
	return nil
}

func (f *FileSystem) RenameEntry(ctx context.Context, parent uint64, name string, newParent uint64, newName string) error {
	if f.history != nil {
		f.history.topology.Lock()
		defer f.history.topology.Unlock()
		if err := f.checkpointHistoryJournalLocked(ctx); err != nil {
			return err
		}
		source, err := f.historyImageAt(ctx, parent, name, "rename")
		if err != nil {
			return err
		}
		versions := []meta.HistoryVersion{source}
		target, err := f.namespace.LookupAttr(newParent, newName)
		if err == nil {
			if target.Inode == source.Entry.Inode {
				return nil
			}
			image, err := f.historyImageAt(ctx, newParent, newName, "replace")
			if err != nil {
				return err
			}
			versions = append(versions, image)
		} else if !errors.Is(err, meta.ErrNotFound) {
			return err
		}
		if _, err := f.namespace.Store().RecordHistory(ctx, versions, f.history.retention); err != nil {
			return err
		}
		if err := f.renameEntry(ctx, parent, name, newParent, newName); err != nil {
			return err
		}
		return f.syncHistoryMetadata(ctx)
	}
	return f.renameEntry(ctx, parent, name, newParent, newName)
}

func (f *FileSystem) renameEntry(ctx context.Context, parent uint64, name string, newParent uint64, newName string) error {
	removed, err := f.mutateDentry(ctx, func() (meta.Entry, error) {
		source, err := f.namespace.LookupAttr(parent, name)
		if err != nil {
			return meta.Entry{}, err
		}
		return f.renameTarget(source.Inode, newParent, newName)
	}, func(retain bool) (meta.Entry, error) {
		if retain {
			return f.namespace.RenameEntryRetained(ctx, parent, name, newParent, newName)
		}
		return f.namespace.RenameEntry(ctx, parent, name, newParent, newName)
	})
	if err != nil || removed.Inode == 0 {
		return err
	}
	f.retireReplaced(removed)
	if f.staging != nil && f.staging.UnderPressure() {
		return f.syncStagedMetadata(ctx)
	}
	return nil
}

func (f *FileSystem) historyImageAt(ctx context.Context, parent uint64, name, operation string) (meta.HistoryVersion, error) {
	entry, err := f.namespace.LookupAttr(parent, name)
	if err != nil {
		return meta.HistoryVersion{}, err
	}
	v, err := f.historyImage(ctx, entry.Inode, operation, "", 0, 0)
	if err != nil {
		return meta.HistoryVersion{}, err
	}
	dir, err := f.namespace.Path(parent)
	if err != nil {
		return meta.HistoryVersion{}, err
	}
	v.Entry.Parent, v.Entry.Name = parent, name
	v.Path = path.Join(dir, name)
	return v, nil
}

func (f *FileSystem) renameTarget(source, parent uint64, name string) (meta.Entry, error) {
	entry, err := f.namespace.LookupAttr(parent, name)
	if errors.Is(err, meta.ErrNotFound) || (err == nil && entry.Inode == source) {
		return meta.Entry{}, nil
	}
	return entry, err
}

// mutateDentry prevents publishing a new open after the final-link check. A
// released handle's jobs drain outside both topologyMu and openMu; retry then
// revalidates the target and any opens which arrived while it was draining.
func (f *FileSystem) mutateDentry(ctx context.Context, target func() (meta.Entry, error), change func(bool) (meta.Entry, error)) (meta.Entry, error) {
	for {
		if err := ctx.Err(); err != nil {
			return meta.Entry{}, err
		}
		f.topologyMu.Lock()
		entry, err := target()
		if err != nil {
			f.topologyMu.Unlock()
			return meta.Entry{}, err
		}
		var drain *Handle
		retain := entry.Inode != 0 && f.metadataRefs[entry.Inode] > 0
		if entry.Inode != 0 && (entry.Kind == meta.KindDirectory || entry.Nlink <= 1) {
			f.openMu.Lock()
			h := f.openHandles[entry.Inode]
			if h != nil && h.refs > 0 {
				retain = true
			} else if !retain {
				drain = h
			}
			f.openMu.Unlock()
		}
		if drain != nil {
			f.topologyMu.Unlock()
			// flushMu orders pending writes; taking opMu here would invert the
			// history topology -> opMu order against a new history writer.
			if err := drain.flush(ctx); err != nil {
				return meta.Entry{}, err
			}
			drain.forgetIfIdle()
			continue
		}
		removed, err := change(retain)
		if err == nil && retain && removed.Inode != 0 {
			f.orphansPending.Store(true)
		}
		f.topologyMu.Unlock()
		if err == nil && retain && removed.Inode != 0 {
			f.requestOrphanReap()
			return meta.Entry{}, nil
		}
		return removed, err
	}
}
