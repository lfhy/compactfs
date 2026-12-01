package meta

import (
	"context"
	"errors"
	"fmt"
	"math"
)

var ErrLinkDirectory = errors.New("cannot hard link a directory")

// MutationPlan carries the ownership decision made by the caller while it
// holds its topology admission lock. The namespace still validates the
// dentry, type, destination and all other mutation rules while holding its
// own mutation lock; Retain only controls whether a final unlink/replace is
// recorded as an orphan for an active owner.
//
// Keeping this decision in the plan lets closed-file callers avoid a lookup
// followed by a second lookup inside the topology operation. Callers that
// cannot prove the inode has no owner must use Retain=true or the existing
// preflight path.
type MutationPlan struct {
	Retain bool
	// Expected conditionally checks the destination dentry. For rename it is
	// the overwritten destination; for unlink it is the deleted target. A zero
	// token means the destination must be absent. Nil preserves the existing
	// unconditional mutation semantics.
	Expected *EntryVersion
	// ExpectedSource conditionally checks the source dentry of a rename. A zero
	// token is invalid because publication cannot create its source. The source
	// and destination comparisons share the namespace commit lock.
	ExpectedSource *EntryVersion
	// Ancestry binds the resolved directory chain to the same transaction. Path
	// adapters use it so a concurrent rename of an ancestor cannot redirect a
	// conditional operation after the caller resolved its final parent inode.
	Ancestry []DentryVersion
}

func snapshotDentries(snapshot Snapshot) []Dentry {
	if snapshot.Dentries != nil {
		return snapshot.Dentries
	}
	result := make([]Dentry, 0, len(snapshot.Entries))
	for inode, entry := range snapshot.Entries {
		if inode != 1 && snapshot.Orphans[inode] == "" {
			result = append(result, Dentry{Parent: entry.Parent, Name: entry.Name, Inode: inode})
		}
	}
	return result
}

func validateSnapshotDentries(snapshot Snapshot) error {
	names := make(map[Dentry]struct{})
	counts := make(map[uint64]uint64)
	canonical := make(map[uint64]bool)
	for _, dentry := range snapshotDentries(snapshot) {
		if err := validateName(dentry.Name); err != nil {
			return err
		}
		entry, ok := snapshot.Entries[dentry.Inode]
		parent, parentOK := snapshot.Entries[dentry.Parent]
		if !ok || dentry.Inode == 1 || !parentOK || parent.Kind != KindDirectory || snapshot.Orphans[dentry.Inode] != "" || snapshot.Orphans[dentry.Parent] != "" {
			return fmt.Errorf("invalid dentry %d/%s: %w", dentry.Parent, dentry.Name, ErrInvalidEntry)
		}
		key := Dentry{Parent: dentry.Parent, Name: dentry.Name}
		if _, exists := names[key]; exists {
			return fmt.Errorf("duplicate dentry: %w", ErrInvalidEntry)
		}
		names[key] = struct{}{}
		counts[dentry.Inode]++
		if counts[dentry.Inode] > math.MaxUint32 || (entry.Kind == KindDirectory && counts[dentry.Inode] > 1) {
			return fmt.Errorf("invalid inode link count: %w", ErrInvalidEntry)
		}
		if entry.Parent == dentry.Parent && entry.Name == dentry.Name {
			canonical[dentry.Inode] = true
		}
	}
	for inode, oldPath := range snapshot.Orphans {
		if inode == 1 || oldPath == "" || oldPath[0] != '/' || oldPath == "/" {
			return fmt.Errorf("invalid orphan %d: %w", inode, ErrInvalidEntry)
		}
		if _, ok := snapshot.Entries[inode]; !ok {
			return fmt.Errorf("orphan references absent inode %d: %w", inode, ErrInvalidEntry)
		}
	}
	for inode := range snapshot.Entries {
		if inode != 1 && !canonical[inode] && snapshot.Orphans[inode] == "" {
			return fmt.Errorf("inode %d has no canonical dentry: %w", inode, ErrInvalidEntry)
		}
	}
	return nil
}

func setSnapshotNlinks(snapshot *Snapshot) {
	for inode, entry := range snapshot.Entries {
		entry.Nlink = 0
		if entry.Kind == KindDirectory && snapshot.Orphans[inode] == "" {
			entry.Nlink = 2
		}
		snapshot.Entries[inode] = entry
	}
	for _, dentry := range snapshotDentries(*snapshot) {
		entry := snapshot.Entries[dentry.Inode]
		if entry.Kind == KindDirectory {
			parent := snapshot.Entries[dentry.Parent]
			parent.Nlink++
			snapshot.Entries[dentry.Parent] = parent
		} else {
			entry.Nlink++
			snapshot.Entries[dentry.Inode] = entry
		}
	}
}

func buildLinks(snapshot Snapshot) map[uint64]map[Dentry]struct{} {
	links := make(map[uint64]map[Dentry]struct{})
	for _, dentry := range snapshotDentries(snapshot) {
		if links[dentry.Inode] == nil {
			links[dentry.Inode] = make(map[Dentry]struct{})
		}
		links[dentry.Inode][dentry] = struct{}{}
	}
	return links
}

func (n *Namespace) addDentryLocked(dentry Dentry) {
	if n.links[dentry.Inode] == nil {
		n.links[dentry.Inode] = make(map[Dentry]struct{})
	}
	n.links[dentry.Inode][dentry] = struct{}{}
	if n.children[dentry.Parent] == nil {
		n.children[dentry.Parent] = make(map[string]uint64)
	}
	n.children[dentry.Parent][dentry.Name] = dentry.Inode
	entry := n.snapshot.Entries[dentry.Inode]
	var attr *Entry
	if n.directoryAttrs != nil {
		attr = n.directoryAttrs[dentry.Inode]
	}
	n.directoryIndex[dentry.Parent] = directoryInsert(n.directoryIndex[dentry.Parent], dentry.Name, dentry.Inode, entry.Kind, attr)
	if entry.Kind == KindDirectory {
		if entry.Nlink == 0 {
			entry.Nlink = 2
		}
		parent := n.snapshot.Entries[dentry.Parent]
		parent.Nlink++
		n.publishEntryLocked(parent)
	} else {
		entry.Nlink = uint32(len(n.links[dentry.Inode]))
	}
	n.publishEntryLocked(entry)
}

// removeDentryIndexLocked only removes a name from Namespace-owned indices.
// It does not publish inode attributes; the caller must do so in this same
// exclusive mu section, or remove the final inode before releasing mu.
func (n *Namespace) removeDentryIndexLocked(dentry Dentry) {
	delete(n.links[dentry.Inode], dentry)
	delete(n.children[dentry.Parent], dentry.Name)
	root := directoryDelete(n.directoryIndex[dentry.Parent], dentry.Name)
	if root == nil {
		delete(n.directoryIndex, dentry.Parent)
	} else {
		n.directoryIndex[dentry.Parent] = root
	}
}

func (n *Namespace) removeDentryLocked(dentry Dentry) {
	n.removeDentryIndexLocked(dentry)
	entry := n.snapshot.Entries[dentry.Inode]
	if entry.Kind == KindDirectory {
		parent := n.snapshot.Entries[dentry.Parent]
		parent.Nlink--
		n.publishEntryLocked(parent)
	} else {
		entry.Nlink = uint32(len(n.links[dentry.Inode]))
		n.publishEntryLocked(entry)
	}
}

func (n *Namespace) remainingCanonicalLocked(entry Entry, removed Dentry) Entry {
	if entry.Parent != removed.Parent || entry.Name != removed.Name {
		return entry
	}
	var selected Dentry
	for dentry := range n.links[entry.Inode] {
		if dentry == removed {
			continue
		}
		if selected.Inode == 0 || dentry.Parent < selected.Parent || (dentry.Parent == selected.Parent && dentry.Name < selected.Name) {
			selected = dentry
		}
	}
	if selected.Inode != 0 {
		entry.Parent, entry.Name = selected.Parent, selected.Name
	}
	return entry
}

// Link publishes an additional name for one non-directory inode.
func (n *Namespace) Link(ctx context.Context, inode, parent uint64, name string) (Entry, error) {
	if err := validateName(name); err != nil {
		return Entry{}, err
	}
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	if err := n.recoveryErrLocked(); err != nil {
		return Entry{}, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	entry, ok := n.snapshot.Entries[inode]
	if !ok || n.snapshot.Orphans[inode] != "" {
		return Entry{}, ErrNotFound
	}
	if entry.Kind == KindDirectory {
		return Entry{}, ErrLinkDirectory
	}
	dir, ok := n.snapshot.Entries[parent]
	if !ok || n.snapshot.Orphans[parent] != "" {
		return Entry{}, ErrNotFound
	}
	if dir.Kind != KindDirectory {
		return Entry{}, ErrNotDirectory
	}
	if _, exists := n.children[parent][name]; exists {
		return Entry{}, ErrExists
	}
	if len(n.links[inode]) >= math.MaxUint32 {
		return Entry{}, ErrInvalidEntry
	}
	dentry := Dentry{Parent: parent, Name: name, Inode: inode}
	stamp := n.NewWriteStamp()
	entry.ChangeTime = stamp.ChangeTime
	dir.ModTime, dir.ChangeTime = stamp.ModTime, stamp.ChangeTime
	if err := n.acceptPreparedLocked(func() error {
		return n.store.applyTopology(ctx, []Entry{entry, dir}, nil, func(tx Tx) error {
			return tx.Put([]byte(dentriesBucket), dentryKey(parent, name), inodeKey(inode))
		})
	}); err != nil {
		return Entry{}, err
	}
	n.publishEntryLocked(entry)
	n.publishDirectoryTimesLocked(parent, stamp)
	n.acceptTimesLocked(inode, stamp, false, true)
	n.addDentryLocked(dentry)
	n.recordChangeLocked(true, dentry, Dentry{}, parent, inode)
	entry = n.snapshot.Entries[inode]
	entry.Parent, entry.Name = parent, name
	entry.Chunks = nil
	entry.Xattrs = nil
	return entry, nil
}

// Unlink removes exactly one name. Only the last link returns a removed inode.
func (n *Namespace) Unlink(ctx context.Context, parent uint64, name string, kind UnlinkKind) (Entry, error) {
	return n.UnlinkWithPlan(ctx, parent, name, kind, MutationPlan{})
}

// UnlinkWithPlan validates and commits one unlink while holding the
// namespace mutation lock. The target is looked up exactly once.
func (n *Namespace) UnlinkWithPlan(ctx context.Context, parent uint64, name string, kind UnlinkKind, plan MutationPlan) (Entry, error) {
	if err := kind.Validate(); err != nil {
		return Entry{}, err
	}
	if err := validateName(name); err != nil {
		return Entry{}, err
	}
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	if err := n.recoveryErrLocked(); err != nil {
		return Entry{}, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.unlinkLocked(ctx, parent, name, kind, plan)
}

func (n *Namespace) unlinkCanonical(ctx context.Context, inode uint64) (Entry, error) {
	return n.UnlinkInodeWithPlan(ctx, inode, MutationPlan{})
}

// UnlinkInode removes the current canonical name atomically with its lookup.
func (n *Namespace) UnlinkInode(ctx context.Context, inode uint64) (Entry, error) {
	return n.unlinkCanonical(ctx, inode)
}

// UnlinkInodeWithPlan removes the current canonical name while using the
// caller's owner-retention plan. Source validation and the topology commit
// remain one namespace mutation operation.
func (n *Namespace) UnlinkInodeWithPlan(ctx context.Context, inode uint64, plan MutationPlan) (Entry, error) {
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	if err := n.recoveryErrLocked(); err != nil {
		return Entry{}, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if inode == 1 {
		return Entry{}, ErrRootMutation
	}
	entry, ok := n.snapshot.Entries[inode]
	if !ok || n.snapshot.Orphans[inode] != "" {
		return Entry{}, ErrNotFound
	}
	return n.unlinkLocked(ctx, entry.Parent, entry.Name, UnlinkAny, plan)
}

func (n *Namespace) unlinkLocked(ctx context.Context, parent uint64, name string, kind UnlinkKind, plan MutationPlan) (Entry, error) {
	if err := n.checkAncestryLocked(plan.Ancestry, parent); err != nil {
		return Entry{}, err
	}
	inode := n.children[parent][name]
	if err := n.checkExpectedLocked(parent, name, inode, plan.Expected); err != nil {
		return Entry{}, err
	}
	entry, ok := n.snapshot.Entries[inode]
	if !ok {
		return Entry{}, ErrNotFound
	}
	// Resolve and check the same dentry before preparing times, history-free
	// topology edits, or an orphan. A caller's earlier lookup may be stale.
	if err := kind.Check(entry.Kind); err != nil {
		return Entry{}, err
	}
	if len(n.children[inode]) != 0 {
		return Entry{}, ErrNotEmpty
	}
	dentry := Dentry{Parent: parent, Name: name, Inode: inode}
	stamp := n.NewWriteStamp()
	entry.ChangeTime = stamp.ChangeTime
	dir := n.snapshot.Entries[parent]
	dir.ModTime, dir.ChangeTime = stamp.ModTime, stamp.ChangeTime
	puts := []Entry{dir}
	var deletes []uint64
	removed := Entry{}
	var orphanPath string
	if len(n.links[inode]) == 1 {
		removed = cloneEntry(entry)
		removed.Nlink = 0
		if plan.Retain {
			var err error
			orphanPath, err = n.pathLocked(inode)
			if err != nil {
				return Entry{}, err
			}
			puts = append(puts, entry)
		} else {
			deletes = []uint64{inode}
		}
	} else {
		entry = n.remainingCanonicalLocked(entry, dentry)
		puts = append(puts, entry)
	}
	var removedEntries []Entry
	if len(deletes) > 0 {
		removedEntries = []Entry{entry}
	}
	if err := n.acceptPreparedLocked(func() error {
		return n.store.applyTopology(ctx, puts, removedEntries, func(tx Tx) error {
			if orphanPath != "" {
				if err := tx.Put([]byte(orphansBucket), inodeKey(inode), []byte(orphanPath)); err != nil {
					return err
				}
			}
			return tx.Delete([]byte(dentriesBucket), dentryKey(parent, name))
		})
	}); err != nil {
		return Entry{}, err
	}
	if removed.Inode != 0 && !plan.Retain && entry.Kind == KindFile {
		// This final, unretained regular inode is deleted below before mu is
		// released. Publishing its changed ctime and then its zero Nlink would
		// be unobservable intermediate states and only adds map writes.
		n.publishDirectoryTimesLocked(parent, stamp)
		n.removeDentryIndexLocked(dentry)
	} else {
		n.publishEntryLocked(entry)
		n.publishDirectoryTimesLocked(parent, stamp)
		n.acceptTimesLocked(inode, stamp, false, true)
		n.removeDentryLocked(dentry)
	}
	if removed.Inode != 0 {
		if orphanPath != "" {
			if n.snapshot.Orphans == nil {
				n.snapshot.Orphans = make(map[uint64]string)
			}
			n.snapshot.Orphans[inode] = orphanPath
			entry.Nlink = 0
			n.publishEntryLocked(entry)
		} else {
			n.removeEntryLocked(inode)
			delete(n.timeOrders, inode)
		}
		delete(n.links, inode)
		delete(n.children, inode)
	}
	n.recordChangeLocked(true, dentry, Dentry{}, parent, inode)
	return removed, nil
}

func (n *Namespace) RenameEntry(ctx context.Context, parent uint64, name string, newParent uint64, newName string) (Entry, error) {
	return n.RenameEntryWithPlan(ctx, parent, name, newParent, newName, MutationPlan{})
}

// RenameEntryWithPlan validates and commits one dentry rename while holding
// the namespace mutation lock. The source and destination are checked by
// renameEntryLocked; no caller-side destination lookup is required.
func (n *Namespace) RenameEntryWithPlan(ctx context.Context, parent uint64, name string, newParent uint64, newName string, plan MutationPlan) (Entry, error) {
	if err := validateName(name); err != nil {
		return Entry{}, err
	}
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	if err := n.recoveryErrLocked(); err != nil {
		return Entry{}, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.renameEntryLocked(ctx, parent, name, newParent, newName, true, plan)
}

func (n *Namespace) renameCanonical(ctx context.Context, inode, newParent uint64, newName string, replace bool) (Entry, error) {
	return n.renameCanonicalWithPlan(ctx, inode, newParent, newName, replace, MutationPlan{})
}

func (n *Namespace) renameCanonicalWithPlan(ctx context.Context, inode, newParent uint64, newName string, replace bool, plan MutationPlan) (Entry, error) {
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	if err := n.recoveryErrLocked(); err != nil {
		return Entry{}, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if inode == 1 {
		return Entry{}, ErrRootMutation
	}
	entry, ok := n.snapshot.Entries[inode]
	if !ok || n.snapshot.Orphans[inode] != "" {
		return Entry{}, ErrNotFound
	}
	return n.renameEntryLocked(ctx, entry.Parent, entry.Name, newParent, newName, replace, plan)
}

func (n *Namespace) renameEntryLocked(ctx context.Context, parent uint64, name string, newParent uint64, newName string, replace bool, plan MutationPlan) (Entry, error) {
	if err := validateName(newName); err != nil {
		return Entry{}, err
	}
	if err := ctx.Err(); err != nil {
		return Entry{}, err
	}
	if err := n.checkAncestryLocked(plan.Ancestry, parent, newParent); err != nil {
		return Entry{}, err
	}
	inode := n.children[parent][name]
	if err := n.checkSourceExpectedLocked(parent, name, inode, plan.ExpectedSource); err != nil {
		return Entry{}, err
	}
	entry, ok := n.snapshot.Entries[inode]
	if !ok {
		return Entry{}, ErrNotFound
	}
	dir, ok := n.snapshot.Entries[newParent]
	if !ok || n.snapshot.Orphans[newParent] != "" {
		return Entry{}, ErrNotFound
	}
	if dir.Kind != KindDirectory {
		return Entry{}, ErrNotDirectory
	}
	if !replace && n.children[newParent][newName] != 0 {
		return Entry{}, ErrExists
	}
	if entry.Kind == KindDirectory {
		for ancestor := newParent; ancestor != 0; ancestor = n.snapshot.Entries[ancestor].Parent {
			if ancestor == inode {
				return Entry{}, ErrInvalidMove
			}
		}
	}
	source := Dentry{Parent: parent, Name: name, Inode: inode}
	destination := Dentry{Parent: newParent, Name: newName, Inode: inode}
	var puts []Entry
	var deletes []uint64
	var removed, target Entry
	var orphanPath string
	targetID := n.children[newParent][newName]
	if err := n.checkExpectedLocked(newParent, newName, targetID, plan.Expected); err != nil {
		return Entry{}, err
	}
	// A rename onto another name of the same inode is an atomic no-op. Avoid
	// allocating a write stamp until after this check: no timestamps, change
	// journal entry or ordering clock advance belong to the no-op.
	if targetID == inode {
		return Entry{}, nil
	}
	stamp := n.NewWriteStamp()
	if targetID != 0 {
		if !replace {
			return Entry{}, ErrExists
		}
		target = n.snapshot.Entries[targetID]
		if target.Kind == KindDirectory && entry.Kind != KindDirectory {
			return Entry{}, ErrIsDirectory
		}
		if target.Kind != KindDirectory && entry.Kind == KindDirectory {
			return Entry{}, ErrNotDirectory
		}
		if len(n.children[targetID]) != 0 {
			return Entry{}, ErrNotEmpty
		}
		target.ChangeTime = stamp.ChangeTime
		if len(n.links[targetID]) == 1 {
			removed = cloneEntry(target)
			removed.Nlink = 0
			if plan.Retain {
				var err error
				orphanPath, err = n.pathLocked(targetID)
				if err != nil {
					return Entry{}, err
				}
				puts = append(puts, target)
			} else {
				deletes = []uint64{targetID}
			}
		} else {
			target = n.remainingCanonicalLocked(target, Dentry{Parent: newParent, Name: newName, Inode: targetID})
			puts = append(puts, target)
		}
	}
	if entry.Parent == parent && entry.Name == name {
		entry.Parent, entry.Name = newParent, newName
	}
	entry.ChangeTime = stamp.ChangeTime
	puts = append(puts, entry)
	for _, parentID := range uniqueParents(parent, newParent) {
		parentEntry := n.snapshot.Entries[parentID]
		parentEntry.ModTime, parentEntry.ChangeTime = stamp.ModTime, stamp.ChangeTime
		puts = append(puts, parentEntry)
	}
	var removedEntries []Entry
	if len(deletes) > 0 {
		removedEntries = []Entry{target}
	}
	if err := n.acceptPreparedLocked(func() error {
		return n.store.applyTopology(ctx, puts, removedEntries, func(tx Tx) error {
			if orphanPath != "" {
				if err := tx.Put([]byte(orphansBucket), inodeKey(target.Inode), []byte(orphanPath)); err != nil {
					return err
				}
			}
			if err := tx.Delete([]byte(dentriesBucket), dentryKey(parent, name)); err != nil {
				return err
			}
			return tx.Put([]byte(dentriesBucket), dentryKey(newParent, newName), inodeKey(inode))
		})
	}); err != nil {
		return Entry{}, err
	}
	for _, parentID := range uniqueParents(parent, newParent) {
		n.publishDirectoryTimesLocked(parentID, stamp)
	}
	n.acceptTimesLocked(inode, stamp, false, true)
	if target.Inode != 0 {
		n.acceptTimesLocked(target.Inode, stamp, false, true)
		n.publishEntryLocked(target)
		n.removeDentryLocked(Dentry{Parent: newParent, Name: newName, Inode: target.Inode})
		if removed.Inode != 0 {
			if orphanPath != "" {
				if n.snapshot.Orphans == nil {
					n.snapshot.Orphans = make(map[uint64]string)
				}
				n.snapshot.Orphans[target.Inode] = orphanPath
				target.Nlink = 0
				n.publishEntryLocked(target)
			} else {
				n.removeEntryLocked(target.Inode)
				delete(n.timeOrders, target.Inode)
			}
			delete(n.links, target.Inode)
			delete(n.children, target.Inode)
		}
	}
	n.removeDentryLocked(source)
	entry.Nlink = n.snapshot.Entries[inode].Nlink
	n.publishEntryLocked(entry)
	n.addDentryLocked(destination)
	n.recordChangeLocked(true, source, destination, parent, newParent, inode, target.Inode)
	return removed, nil
}

// applyTopology changes only inode attributes and names. A non-final unlink
// or rename never copies/re-encodes an existing file's potentially huge manifest.
func (s *EngineStore) applyTopology(ctx context.Context, puts, deletes []Entry, extra func(Tx) error) error {
	type encoded struct {
		inode uint64
		data  []byte
	}
	type deletion struct {
		inode  uint64
		chunks int
		xattrs []string
	}
	values := make([]encoded, 0, len(puts))
	for _, entry := range puts {
		data, err := encodeEntryMetadata(entry)
		if err != nil {
			return err
		}
		values = append(values, encoded{entry.Inode, data})
	}
	removed := make([]deletion, 0, len(deletes))
	for _, entry := range deletes {
		removed = append(removed, deletion{entry.Inode, len(entry.Chunks), sortedXattrNames(entry.Xattrs)})
	}
	return updateNamespace(ctx, s.Engine, func(tx Tx) error {
		for _, item := range removed {
			for _, name := range item.xattrs {
				if err := tx.Delete([]byte(xattrsBucket), xattrKey(item.inode, name)); err != nil {
					return err
				}
			}
			if err := tx.Delete([]byte(entriesBucket), inodeKey(item.inode)); err != nil {
				return err
			}
			for index := 0; index < item.chunks; index++ {
				if err := tx.Delete([]byte(chunksBucket), chunkKey(item.inode, uint64(index))); err != nil {
					return err
				}
			}
		}
		for _, item := range values {
			if err := tx.Put([]byte(entriesBucket), inodeKey(item.inode), item.data); err != nil {
				return err
			}
		}
		return extra(tx)
	})
}
