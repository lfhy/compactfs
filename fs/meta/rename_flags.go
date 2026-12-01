package meta

import (
	"context"
	"errors"
)

// RenameFlags uses the Linux renameat2 bit values at the shared API boundary.
type RenameFlags uint32

const (
	RenameNoReplace RenameFlags = 1
	RenameExchange  RenameFlags = 2
)

var ErrRenameFlags = errors.New("invalid rename flags")

func ValidateRenameFlags(flags RenameFlags) error {
	switch flags {
	case 0, RenameNoReplace, RenameExchange:
		return nil
	default:
		return ErrRenameFlags
	}
}

// RenameEntryFlags moves or exchanges names in one namespace transaction.
func (n *Namespace) RenameEntryFlags(ctx context.Context, parent uint64, name string, newParent uint64, newName string, flags RenameFlags) (Entry, error) {
	return n.RenameEntryFlagsWithPlan(ctx, parent, name, newParent, newName, flags, MutationPlan{})
}

// RenameEntryFlagsWithPlan validates and commits one flagged rename while
// holding the namespace mutation lock. The caller supplies only the owner
// retention decision; all dentry and flag checks remain in this package.
func (n *Namespace) RenameEntryFlagsWithPlan(ctx context.Context, parent uint64, name string, newParent uint64, newName string, flags RenameFlags, plan MutationPlan) (Entry, error) {
	return n.renameFlags(ctx, parent, name, newParent, newName, flags, plan)
}

// RenameEntryFlagsRetained preserves an overwritten last-link target for owners.
// Exchange never detaches either inode, so it requires no orphan marker.
func (n *Namespace) RenameEntryFlagsRetained(ctx context.Context, parent uint64, name string, newParent uint64, newName string, flags RenameFlags) (Entry, error) {
	return n.RenameEntryFlagsWithPlan(ctx, parent, name, newParent, newName, flags, MutationPlan{Retain: true})
}

func (n *Namespace) renameFlags(ctx context.Context, parent uint64, name string, newParent uint64, newName string, flags RenameFlags, plan MutationPlan) (Entry, error) {
	if err := ValidateRenameFlags(flags); err != nil {
		return Entry{}, err
	}
	if err := validateName(name); err != nil {
		return Entry{}, err
	}
	if err := validateName(newName); err != nil {
		return Entry{}, err
	}
	if flags == RenameExchange && (plan.Expected != nil || plan.ExpectedSource != nil || len(plan.Ancestry) != 0) {
		return Entry{}, ErrRenameFlags
	}
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	if err := n.recoveryErrLocked(); err != nil {
		return Entry{}, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if flags == RenameExchange {
		return Entry{}, n.exchangeLocked(ctx, parent, name, newParent, newName)
	}
	return n.renameEntryLocked(ctx, parent, name, newParent, newName, flags != RenameNoReplace, plan)
}

func (n *Namespace) exchangeLocked(ctx context.Context, parent uint64, name string, newParent uint64, newName string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, id := range []uint64{parent, newParent} {
		dir, ok := n.snapshot.Entries[id]
		if !ok || n.snapshot.Orphans[id] != "" {
			return ErrNotFound
		}
		if dir.Kind != KindDirectory {
			return ErrNotDirectory
		}
	}
	sourceID, targetID := n.children[parent][name], n.children[newParent][newName]
	source, sourceOK := n.snapshot.Entries[sourceID]
	target, targetOK := n.snapshot.Entries[targetID]
	if !sourceOK || !targetOK {
		return ErrNotFound
	}
	if sourceID == targetID {
		return nil
	}
	// Simulate both directory parent changes before walking ancestors. Checking
	// each against the old tree alone is insufficient for a two-way operation.
	moved := make(map[uint64]uint64, 2)
	if source.Kind == KindDirectory {
		moved[sourceID] = newParent
	}
	if target.Kind == KindDirectory {
		moved[targetID] = parent
	}
	for inode := range moved {
		seen := make(map[uint64]bool)
		for ancestor := inode; ancestor != 0; {
			if seen[ancestor] {
				return ErrInvalidMove
			}
			seen[ancestor] = true
			next, changed := moved[ancestor]
			if !changed {
				next = n.snapshot.Entries[ancestor].Parent
			}
			ancestor = next
		}
	}
	oldSource := Dentry{Parent: parent, Name: name, Inode: sourceID}
	oldTarget := Dentry{Parent: newParent, Name: newName, Inode: targetID}
	if source.Parent == parent && source.Name == name {
		source.Parent, source.Name = newParent, newName
	}
	if target.Parent == newParent && target.Name == newName {
		target.Parent, target.Name = parent, name
	}
	stamp := n.NewWriteStamp()
	source.ChangeTime, target.ChangeTime = stamp.ChangeTime, stamp.ChangeTime
	puts := []Entry{source, target}
	for _, parentID := range uniqueParents(parent, newParent) {
		dir := n.snapshot.Entries[parentID]
		dir.ModTime, dir.ChangeTime = stamp.ModTime, stamp.ChangeTime
		puts = append(puts, dir)
	}
	if err := n.acceptPreparedLocked(func() error {
		return n.store.applyTopology(ctx, puts, nil, func(tx Tx) error {
			if err := tx.Put([]byte(dentriesBucket), dentryKey(parent, name), inodeKey(targetID)); err != nil {
				return err
			}
			return tx.Put([]byte(dentriesBucket), dentryKey(newParent, newName), inodeKey(sourceID))
		})
	}); err != nil {
		return err
	}
	for _, parentID := range uniqueParents(parent, newParent) {
		n.publishDirectoryTimesLocked(parentID, stamp)
	}
	n.acceptTimesLocked(sourceID, stamp, false, true)
	n.acceptTimesLocked(targetID, stamp, false, true)
	n.removeDentryLocked(oldSource)
	n.removeDentryLocked(oldTarget)
	source.Nlink = n.snapshot.Entries[sourceID].Nlink
	target.Nlink = n.snapshot.Entries[targetID].Nlink
	n.publishEntryLocked(source)
	n.publishEntryLocked(target)
	n.addDentryLocked(Dentry{Parent: parent, Name: name, Inode: targetID})
	n.addDentryLocked(Dentry{Parent: newParent, Name: newName, Inode: sourceID})
	n.recordChangeLocked(true, oldSource, oldTarget, parent, newParent, sourceID, targetID)
	return nil
}
