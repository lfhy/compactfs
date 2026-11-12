package meta

import (
	"encoding/binary"
	"errors"
	"time"
)

// WriteStamp identifies one foreground data mutation. Its sequence is local to
// this Namespace; it is deliberately absent from persisted inode attributes.
// A delayed chunk publication may commit its reference without undoing newer
// chmod, utimens, link or directory operations.
type WriteStamp struct {
	ModTime    time.Time
	ChangeTime time.Time
	order      uint64
	owner      *Namespace
	epoch      uint64
}

// ErrStaleWriteStamp rejects work owned by a replaced or reloaded Namespace.
var ErrStaleWriteStamp = errors.New("stale metadata write timestamp")

func (n *Namespace) checkWriteStamp(stamp WriteStamp) error {
	if stamp.order != 0 && (stamp.owner != n || stamp.epoch != n.timeEpoch.Load()) {
		return ErrStaleWriteStamp
	}
	return nil
}

type inodeTimeOrder struct {
	mod, change uint64
}

// NewWriteStamp allocates a timestamp without changing or persisting an inode.
func (n *Namespace) NewWriteStamp() WriteStamp {
	now := time.Now().UTC()
	return WriteStamp{ModTime: now, ChangeTime: now, order: n.writeSequence.Add(1), owner: n, epoch: n.timeEpoch.Load()}
}

// ReplayWriteStamp assigns recovery scan order to the exact journaled times.
// Recovery must quiesce exports and process records in their original order.
func (n *Namespace) ReplayWriteStamp(modTime, changeTime time.Time) WriteStamp {
	return WriteStamp{ModTime: modTime, ChangeTime: changeTime, order: n.writeSequence.Add(1), owner: n, epoch: n.timeEpoch.Load()}
}

// mergeWriteTimesLocked requires mu held for reading or writing.
func (n *Namespace) mergeWriteTimesLocked(entry *Entry, stamp WriteStamp) {
	if stamp.order == 0 {
		return
	}
	order := n.timeOrders[entry.Inode]
	if stamp.order >= order.mod {
		entry.ModTime = stamp.ModTime
	}
	if stamp.order >= order.change {
		entry.ChangeTime = stamp.ChangeTime
	}
}

// acceptTimesLocked is called only after the engine accepts a mutation, with mu
// held exclusively. Explicit setters and data writes advance independent clocks.
func (n *Namespace) acceptTimesLocked(inode uint64, stamp WriteStamp, mod, change bool) {
	if stamp.order == 0 {
		return
	}
	if n.timeOrders == nil {
		n.timeOrders = make(map[uint64]inodeTimeOrder)
	}
	order := n.timeOrders[inode]
	if mod && stamp.order > order.mod {
		order.mod = stamp.order
	}
	if change && stamp.order > order.change {
		order.change = stamp.order
	}
	n.timeOrders[inode] = order
}

// AttrWithWrite returns a bounded attribute snapshot combined with uncommitted
// foreground size/times. It never clones or exposes a chunk manifest. Comparing
// each time under the same read lock preserves a later explicit metadata change.
func (n *Namespace) AttrWithWrite(inode uint64, size int64, stamp WriteStamp) (Entry, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if err := n.checkWriteStamp(stamp); err != nil {
		return Entry{}, err
	}
	entry, ok := n.snapshot.Entries[inode]
	if !ok {
		return Entry{}, ErrNotFound
	}
	entry.Chunks = nil
	entry.Xattrs = nil
	entry.Size = size
	n.mergeWriteTimesLocked(&entry, stamp)
	return entry, nil
}

// A presence byte distinguishes Go's absent time from the Unix epoch. Signed
// seconds and a separate nanosecond field avoid UnixNano's limited year range.
func appendTimestamp(data []byte, value time.Time) []byte {
	if value.IsZero() {
		return append(data, 0)
	}
	data = append(data, 1)
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutVarint(buf[:], value.Unix())
	data = append(data, buf[:n]...)
	return appendUvarint(data, uint64(value.Nanosecond()))
}

func readTimestamp(data []byte, offset *int) (time.Time, error) {
	invalid := errors.New("invalid metadata timestamp")
	if *offset >= len(data) {
		return time.Time{}, invalid
	}
	present := data[*offset]
	*offset += 1
	if present == 0 {
		return time.Time{}, nil
	}
	if present != 1 {
		return time.Time{}, invalid
	}
	seconds, n := binary.Varint(data[*offset:])
	if n <= 0 {
		return time.Time{}, invalid
	}
	*offset += n
	nanos, n := binary.Uvarint(data[*offset:])
	if n <= 0 || nanos >= uint64(time.Second) {
		return time.Time{}, invalid
	}
	*offset += n
	value := time.Unix(seconds, int64(nanos)).UTC()
	if value.Unix() != seconds || value.Nanosecond() != int(nanos) {
		return time.Time{}, invalid
	}
	return value, nil
}

// publishDirectoryTimesLocked preserves link-count changes made in this same
// namespace publication while installing the attributes committed with it.
func (n *Namespace) publishDirectoryTimesLocked(inode uint64, stamp WriteStamp) {
	entry := n.snapshot.Entries[inode]
	entry.ModTime, entry.ChangeTime = stamp.ModTime, stamp.ChangeTime
	n.snapshot.Entries[inode] = entry
	n.acceptTimesLocked(inode, stamp, true, true)
}

func uniqueParents(first, second uint64) []uint64 {
	if first == second {
		return []uint64{first}
	}
	return []uint64{first, second}
}
