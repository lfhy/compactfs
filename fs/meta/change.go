package meta

import (
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
)

const (
	MaxChangeJournalCapacity = 65536
	MaxChangeReadLimit       = 4096
	MaxChangeNameBytes       = 255
	maxChangeInodes          = 4
	maxChangeDentries        = 2
)

var ErrChangeJournalDisabled = errors.New("metadata change journal is disabled")

// ChangeCursor identifies a successful RAM publication in one enabled journal.
// It is unrelated to durability, WriteStamp, replicated log or RPC sequences.
// Incarnation changes across Namespace instances or journal replacement;
// Generation changes when Load replaces RAM or retained history is reset.
// The zero cursor is returned while journaling is disabled.
type ChangeCursor struct {
	Incarnation [16]byte
	Generation  uint64
	Sequence    uint64
}

// InodeChange invalidates attributes of an inode and therefore all its aliases.
// Content is conservative: it may also invalidate unchanged content. Removed
// means the inode was absent after this publication, not just that one name was
// removed. An open orphan remains present until ReapOrphan.
// For a directory, Content invalidates directory pages and derived child-name,
// negative-name and virtual "."/".." mappings, including its changed parent.
// Consumers must also invalidate any paths derived from a moved directory.
type InodeChange struct {
	Inode   uint64
	Content bool
	Removed bool
}

// DentryChange invalidates one actual parent/name, including negative lookups.
// An inode's canonical Entry.Name is not a substitute for this name.
type DentryChange struct {
	Parent uint64
	Name   string
}

// ChangeBatch describes one complete logical RAM publication. Inodes contains
// at most four distinct IDs; Dentries contains at most two actual names. It has
// no file data, chunk manifests or full Entry snapshots.
type ChangeBatch struct {
	Cursor   ChangeCursor
	Inodes   []InodeChange
	Dentries []DentryChange
}

// ChangePage is an independent bounded copy of journal records after a cursor.
// Next advances only through returned complete batches; Head is the publication
// boundary observed under the same RAM read lock. Reset means no batches can be
// used: discard the dependent cache and obtain fresh attribute/name snapshots.
// Next equals Head on reset and is not proof that any snapshot was refreshed.
type ChangePage struct {
	Head    ChangeCursor
	Next    ChangeCursor
	Reset   bool
	Batches []ChangeBatch
}

type changeRecord struct {
	sequence    uint64
	inodes      [maxChangeInodes]InodeChange
	dentries    [maxChangeDentries]DentryChange
	inodeCount  int
	dentryCount int
}

type changeJournal struct {
	incarnation [16]byte
	generation  uint64
	sequence    uint64
	records     []changeRecord
}

// EnableChangeJournal opts this Namespace into an ephemeral, fixed-capacity
// invalidation ring. The default disabled path has no ring or goroutine.
// Repeating the same capacity preserves the journal; changing capacity replaces
// its incarnation and invalidates every old cursor. Callers own activation and
// must coordinate Disable with other readers; there are no subscriber ACKs.
func (n *Namespace) EnableChangeJournal(capacity int) (ChangeCursor, error) {
	if capacity < 1 || capacity > MaxChangeJournalCapacity {
		return ChangeCursor{}, fmt.Errorf("change journal capacity must be in 1..%d", MaxChangeJournalCapacity)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.changes != nil && len(n.changes.records) == capacity {
		return n.changeCursorLocked(), nil
	}
	journal := &changeJournal{records: make([]changeRecord, capacity)}
	if _, err := rand.Read(journal.incarnation[:]); err != nil {
		return ChangeCursor{}, fmt.Errorf("generate metadata journal incarnation: %w", err)
	}
	n.changes = journal
	return n.changeCursorLocked(), nil
}

// DisableChangeJournal releases retained history. A later enable creates a new
// incarnation. It does not stop exports or change any metadata read guarantees.
func (n *Namespace) DisableChangeJournal() {
	n.mu.Lock()
	n.changes = nil
	n.mu.Unlock()
}

func (n *Namespace) changeCursorLocked() ChangeCursor {
	if n.changes == nil {
		return ChangeCursor{}
	}
	return ChangeCursor{Incarnation: n.changes.incarnation, Generation: n.changes.generation, Sequence: n.changes.sequence}
}

// resetChangesLocked requires exclusive mu, after a successful RAM replacement.
// It is also the bounded fallback for names outside the journal's byte limit.
// The metadata naming contract itself is unchanged.
func (n *Namespace) resetChangesLocked() {
	if n.changes != nil {
		n.changes.generation++
		n.changes.sequence = 0
		clear(n.changes.records)
	}
}

// recordChangeLocked runs only after the complete successful RAM publication,
// with exclusive mu held. It neither waits for readers nor calls external code.
// Call it once for a logical transaction, never from add/removeDentry helpers.
func (n *Namespace) recordChangeLocked(content bool, first, second Dentry, inodes ...uint64) {
	journal := n.changes
	if journal == nil {
		return
	}
	if len(first.Name) > MaxChangeNameBytes || len(second.Name) > MaxChangeNameBytes {
		n.resetChangesLocked()
		return
	}
	var record changeRecord
	for _, inode := range inodes {
		if inode == 0 {
			continue
		}
		duplicate := false
		for _, previous := range record.inodes[:record.inodeCount] {
			duplicate = duplicate || previous.Inode == inode
		}
		if duplicate {
			continue
		}
		if record.inodeCount == len(record.inodes) {
			n.resetChangesLocked()
			return
		}
		_, exists := n.snapshot.Entries[inode]
		record.inodes[record.inodeCount] = InodeChange{Inode: inode, Content: content || !exists, Removed: !exists}
		record.inodeCount++
	}
	for _, dentry := range [2]Dentry{first, second} {
		if dentry.Parent == 0 || dentry.Name == "" {
			continue
		}
		if record.dentryCount > 0 && record.dentries[0].Parent == dentry.Parent && record.dentries[0].Name == dentry.Name {
			continue
		}
		// Clone bounded names so a short substring cannot pin an arbitrarily
		// large caller-owned backing string in the ring.
		record.dentries[record.dentryCount] = DentryChange{Parent: dentry.Parent, Name: strings.Clone(dentry.Name)}
		record.dentryCount++
	}
	if journal.sequence == ^uint64(0) {
		n.resetChangesLocked()
	}
	journal.sequence++
	record.sequence = journal.sequence
	journal.records[(record.sequence-1)%uint64(len(journal.records))] = record
}

// recordCreateBatchChangesLocked publishes one journal record when the bounded
// width permits it. Larger create groups fall back to one generation reset so
// consumers never mistake K members for K independent namespace transactions.
func (n *Namespace) recordCreateBatchChangesLocked(entries []Entry) {
	if len(entries) == 0 {
		return
	}
	if len(entries) > maxChangeDentries {
		n.resetChangesLocked()
		return
	}
	var first, second Dentry
	if len(entries) > 0 {
		first = Dentry{Parent: entries[0].Parent, Name: entries[0].Name, Inode: entries[0].Inode}
	}
	if len(entries) > 1 {
		second = Dentry{Parent: entries[1].Parent, Name: entries[1].Name, Inode: entries[1].Inode}
	}
	inodes := make([]uint64, 0, len(entries)+1)
	seenParents := make(map[uint64]struct{})
	for _, entry := range entries {
		if _, seen := seenParents[entry.Parent]; !seen {
			seenParents[entry.Parent] = struct{}{}
			inodes = append(inodes, entry.Parent)
		}
	}
	for _, entry := range entries {
		inodes = append(inodes, entry.Inode)
	}
	n.recordChangeLocked(true, first, second, inodes...)
}

// ReadChanges returns immediately; stalled readers never delay a publisher.
// A foreign, reset, future or overwritten cursor returns Reset rather than a
// partial history. Disable returns Reset with ErrChangeJournalDisabled.
func (n *Namespace) ReadChanges(after ChangeCursor, limit int) (ChangePage, error) {
	if limit < 1 || limit > MaxChangeReadLimit {
		return ChangePage{}, fmt.Errorf("change page limit must be in 1..%d", MaxChangeReadLimit)
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	head := n.changeCursorLocked()
	page := ChangePage{Head: head, Next: after}
	journal := n.changes
	if journal == nil {
		page.Reset = true
		page.Next = head
		return page, ErrChangeJournalDisabled
	}
	if after.Incarnation != head.Incarnation || after.Generation != head.Generation || after.Sequence > head.Sequence || head.Sequence-after.Sequence > uint64(len(journal.records)) {
		page.Reset = true
		page.Next = head
		return page, nil
	}
	count := min(uint64(limit), head.Sequence-after.Sequence)
	if count == 0 {
		return page, nil
	}
	page.Batches = make([]ChangeBatch, 0, count)
	for offset := uint64(1); offset <= count; offset++ {
		sequence := after.Sequence + offset
		record := &journal.records[(sequence-1)%uint64(len(journal.records))]
		cursor := head
		cursor.Sequence = sequence
		page.Batches = append(page.Batches, ChangeBatch{Cursor: cursor,
			Inodes:   append([]InodeChange(nil), record.inodes[:record.inodeCount]...),
			Dentries: append([]DentryChange(nil), record.dentries[:record.dentryCount]...),
		})
		page.Next = cursor
	}
	return page, nil
}

// GetAttrSnapshot returns only Namespace's accepted RAM attributes and their
// cursor under one lock. Chunks is nil. It does not include core handle/staged
// pending size/times, establish an engine/quorum barrier, or promise durability.
// A negative query also returns the observed cursor; disabled journals return
// the zero cursor. An asynchronous event stream alone cannot authorize strongly
// consistent client cache reads.
func (n *Namespace) GetAttrSnapshot(inode uint64) (Entry, ChangeCursor, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	cursor := n.changeCursorLocked()
	entry, ok := n.snapshot.Entries[inode]
	if !ok {
		return Entry{}, cursor, ErrNotFound
	}
	entry.Chunks = nil
	entry.Xattrs = nil
	return entry, cursor, nil
}

// LookupAttrSnapshot is the point-name equivalent of GetAttrSnapshot, preserving
// the actual requested dentry and returning a cursor even for ErrNotFound.
func (n *Namespace) LookupAttrSnapshot(parent uint64, name string) (Entry, ChangeCursor, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	entry, err := n.lookupLocked(parent, name, false)
	return entry, n.changeCursorLocked(), err
}
