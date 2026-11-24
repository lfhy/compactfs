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
	f.markHandleDirty(inode)
	// Namespace.Link returns the complete current inode attributes. When no
	// staging state or open handle can contribute a newer size/time snapshot,
	// keep that value and avoid a second namespace/handle lookup. Open or
	// staged files still go through Attr so pending writes retain their
	// established visibility semantics.
	if f.staging != nil || f.openHandleCount.Load() != 0 {
		entry, err = f.Attr(inode)
	}
	entry.Parent, entry.Name = parent, name
	if err == nil && f.history != nil {
		err = f.syncHistoryMetadata(ctx)
	}
	return entry, err
}

func (f *FileSystem) Unlink(ctx context.Context, parent uint64, name string, kind meta.UnlinkKind) error {
	return f.unlinkWithPlan(ctx, parent, name, kind, meta.MutationPlan{})
}

func (f *FileSystem) unlinkWithPlan(ctx context.Context, parent uint64, name string, kind meta.UnlinkKind, plan meta.MutationPlan) error {
	if err := kind.Validate(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if plan.Expected != nil {
		if err := plan.Expected.Validate(); err != nil {
			return err
		}
	}
	if f.history != nil {
		f.history.topology.Lock()
		defer f.history.topology.Unlock()
		// Reject a wrong operation type before a history checkpoint can flush
		// data or record a preimage. The final namespace edit rechecks it.
		if _, err := f.unlinkTarget(parent, name, kind, plan.Expected); err != nil {
			return err
		}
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
		if err := f.unlinkEntry(ctx, parent, name, kind, plan); err != nil {
			return err
		}
		return f.syncHistoryMetadata(ctx)
	}
	return f.unlinkEntry(ctx, parent, name, kind, plan)
}

func (f *FileSystem) unlinkTarget(parent uint64, name string, kind meta.UnlinkKind, expected *meta.EntryVersion) (meta.Entry, error) {
	entry, err := f.namespace.LookupAttr(parent, name)
	if err != nil {
		return meta.Entry{}, err
	}
	if err := kind.Check(entry.Kind); err != nil {
		return meta.Entry{}, err
	}
	if err := f.verifyEntryVersion(parent, name, expected); err != nil {
		return meta.Entry{}, err
	}
	return entry, nil
}

func (f *FileSystem) unlinkEntry(ctx context.Context, parent uint64, name string, kind meta.UnlinkKind, plan meta.MutationPlan) error {
	if removed, fast, err := f.tryClosedDentry(ctx, func(_ bool) (meta.Entry, error) {
		return f.namespace.UnlinkWithPlan(ctx, parent, name, kind, plan)
	}); fast {
		if err != nil || removed.Inode == 0 {
			return err
		}
		f.retireReplaced(removed)
		f.markHandleDirty(removed.Inode)
		if len(removed.Chunks) != 0 && f.staging != nil && f.staging.UnderPressure() {
			return f.syncStagedMetadata(ctx)
		}
		return nil
	}
	removed, err := f.mutateDentry(ctx, func() (meta.Entry, error) {
		// mutateDentry retries this check before any released-handle drain.
		return f.unlinkTarget(parent, name, kind, plan.Expected)
	}, func(retain bool) (meta.Entry, error) {
		next := plan
		next.Retain = retain
		return f.namespace.UnlinkWithPlan(ctx, parent, name, kind, next)
	})
	if err != nil || removed.Inode == 0 {
		return err
	}
	f.retireReplaced(removed)
	f.markHandleDirty(removed.Inode)
	if len(removed.Chunks) != 0 && f.staging != nil && f.staging.UnderPressure() {
		return f.syncStagedMetadata(ctx)
	}
	return nil
}

func (f *FileSystem) RenameEntry(ctx context.Context, parent uint64, name string, newParent uint64, newName string) error {
	return f.RenameEntryFlags(ctx, parent, name, newParent, newName, 0)
}

func (f *FileSystem) RenameEntryFlags(ctx context.Context, parent uint64, name string, newParent uint64, newName string, flags meta.RenameFlags) error {
	return f.renameEntryFlagsWithPlan(ctx, parent, name, newParent, newName, flags, meta.MutationPlan{})
}

func (f *FileSystem) renameEntryFlagsWithPlan(ctx context.Context, parent uint64, name string, newParent uint64, newName string, flags meta.RenameFlags, plan meta.MutationPlan) error {
	if err := meta.ValidateRenameFlags(flags); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, expected := range []*meta.EntryVersion{plan.ExpectedSource, plan.Expected} {
		if expected != nil {
			if err := expected.Validate(); err != nil {
				return err
			}
		}
	}
	if plan.ExpectedSource != nil && plan.ExpectedSource.IsZero() {
		return meta.ErrVersionConflict
	}
	if flags == meta.RenameExchange && (plan.ExpectedSource != nil || plan.Expected != nil || len(plan.Ancestry) != 0) {
		return meta.ErrRenameFlags
	}
	if f.history != nil {
		// History topology mutations (including Link) must finish before the
		// preflight observes either name. Checking before this lock can miss
		// an alias published while Rename waits, then mistake it for a no-op.
		f.history.topology.Lock()
		defer f.history.topology.Unlock()
	}
	if err := f.verifyEntryVersion(parent, name, plan.ExpectedSource); err != nil {
		return err
	}
	if err := f.verifyEntryVersion(newParent, newName, plan.Expected); err != nil {
		return err
	}
	if flags != 0 {
		if _, err := f.namespace.LookupAttr(parent, name); err != nil {
			return err
		}
		if _, err := f.namespace.LookupAttr(newParent, newName); err == nil {
			if flags == meta.RenameNoReplace {
				return meta.ErrExists
			}
		} else if flags == meta.RenameExchange || !errors.Is(err, meta.ErrNotFound) {
			return err
		}
	}
	if f.history != nil {
		if err := f.checkpointHistoryJournalLocked(ctx); err != nil {
			return err
		}
		operation := "rename"
		if flags == meta.RenameExchange {
			operation = "exchange"
		}
		source, err := f.historyImageAt(ctx, parent, name, operation)
		if err != nil {
			return err
		}
		versions := []meta.HistoryVersion{source}
		target, err := f.namespace.LookupAttr(newParent, newName)
		if err == nil {
			if flags == meta.RenameNoReplace {
				return meta.ErrExists
			}
			if target.Inode == source.Entry.Inode {
				// Even a same-inode rename is a conditional operation at the
				// protocol boundary. Route it through the namespace mutation so
				// the expectation is compared under the commit lock; recording a
				// history preimage would be wrong because the namespace no-ops.
				return f.renameEntryFlags(ctx, parent, name, newParent, newName, flags, plan)
			}
			targetOperation := "replace"
			if flags == meta.RenameExchange {
				targetOperation = "exchange"
			}
			image, err := f.historyImageAt(ctx, newParent, newName, targetOperation)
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
		if err := f.renameEntryFlags(ctx, parent, name, newParent, newName, flags, plan); err != nil {
			return err
		}
		f.markRenamedHandles(parent, name, newParent, newName, flags)
		return f.syncHistoryMetadata(ctx)
	}
	if err := f.renameEntryFlags(ctx, parent, name, newParent, newName, flags, plan); err != nil {
		return err
	}
	f.markRenamedHandles(parent, name, newParent, newName, flags)
	return nil
}

func (f *FileSystem) renameEntry(ctx context.Context, parent uint64, name string, newParent uint64, newName string) error {
	return f.renameEntryFlags(ctx, parent, name, newParent, newName, 0, meta.MutationPlan{})
}

func (f *FileSystem) renameEntryFlags(ctx context.Context, parent uint64, name string, newParent uint64, newName string, flags meta.RenameFlags, plan meta.MutationPlan) error {
	if removed, fast, err := f.tryClosedDentry(ctx, func(_ bool) (meta.Entry, error) {
		return f.namespace.RenameEntryFlagsWithPlan(ctx, parent, name, newParent, newName, flags, plan)
	}); fast {
		if err != nil {
			return err
		}
		f.markHandleDirty(removed.Inode)
		if removed.Inode == 0 {
			return nil
		}
		f.retireReplaced(removed)
		if f.staging != nil && f.staging.UnderPressure() {
			return f.syncStagedMetadata(ctx)
		}
		return nil
	}
	removed, err := f.mutateDentry(ctx, func() (meta.Entry, error) {
		source, err := f.namespace.LookupAttr(parent, name)
		if err != nil {
			return meta.Entry{}, err
		}
		if err := f.verifyEntryVersion(parent, name, plan.ExpectedSource); err != nil {
			return meta.Entry{}, err
		}
		if flags == meta.RenameExchange {
			return meta.Entry{}, nil
		}
		if flags == meta.RenameNoReplace {
			if _, err := f.namespace.LookupAttr(newParent, newName); err == nil {
				return meta.Entry{}, meta.ErrExists
			} else if !errors.Is(err, meta.ErrNotFound) {
				return meta.Entry{}, err
			}
			return meta.Entry{}, f.verifyEntryVersion(newParent, newName, plan.Expected)
		}
		target, err := f.renameTarget(source.Inode, newParent, newName)
		if err != nil {
			return meta.Entry{}, err
		}
		if err := f.verifyEntryVersion(newParent, newName, plan.Expected); err != nil {
			return meta.Entry{}, err
		}
		return target, nil
	}, func(retain bool) (meta.Entry, error) {
		next := plan
		next.Retain = retain
		return f.namespace.RenameEntryFlagsWithPlan(ctx, parent, name, newParent, newName, flags, next)
	})
	if err != nil {
		return err
	}
	f.markHandleDirty(removed.Inode)
	if removed.Inode == 0 {
		return nil
	}
	f.retireReplaced(removed)
	if f.staging != nil && f.staging.UnderPressure() {
		return f.syncStagedMetadata(ctx)
	}
	return nil
}

func (f *FileSystem) markRenamedHandles(parent uint64, name string, newParent uint64, newName string, flags meta.RenameFlags) {
	if entry, err := f.namespace.LookupAttr(newParent, newName); err == nil {
		f.markHandleDirty(entry.Inode)
	}
	if flags == meta.RenameExchange {
		if entry, err := f.namespace.LookupAttr(parent, name); err == nil {
			f.markHandleDirty(entry.Inode)
		}
	}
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
			// A zero open-handle count proves that the map cannot contain a
			// live regular-file handle. Directory lifetimes are represented by
			// metadataRefs and already make retain true, so avoid taking openMu
			// on the overwhelmingly common closed-file mutation path.
			if !retain && f.openHandleCount.Load() != 0 {
				f.openMu.Lock()
				h := f.openHandles[entry.Inode]
				if h != nil && h.refs > 0 {
					retain = true
				} else {
					drain = h
				}
				f.openMu.Unlock()
			}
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

// tryClosedDentry admits a topology operation that can prove no inode owner
// needs retention. The topology lock prevents a new Open or metadata retain
// from arriving after the proof. Namespace then performs its complete target
// validation and commit once under the mutation lock, avoiding the old
// caller-side lookup plus operation-side lookup pair. A false result leaves
// all owner/staging/history cases on mutateDentry's drain-and-retry path.
func (f *FileSystem) tryClosedDentry(ctx context.Context, change func(bool) (meta.Entry, error)) (meta.Entry, bool, error) {
	if err := ctx.Err(); err != nil {
		return meta.Entry{}, true, err
	}
	if f.staging != nil || f.history != nil || f.openHandleCount.Load() != 0 {
		return meta.Entry{}, false, nil
	}
	f.topologyMu.Lock()
	if len(f.metadataRefs) != 0 || f.openHandleCount.Load() != 0 {
		f.topologyMu.Unlock()
		return meta.Entry{}, false, nil
	}
	removed, err := change(false)
	f.topologyMu.Unlock()
	return removed, true, err
}
