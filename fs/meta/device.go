package meta

import "context"

// CreateDevice publishes the device number and name in one transaction.
func (n *Namespace) CreateDevice(ctx context.Context, parent uint64, name string, kind Kind, mode, uid, gid, rdev uint32) (Entry, error) {
	if kind != KindCharDevice && kind != KindBlockDevice {
		return Entry{}, ErrInvalidEntry
	}
	return n.create(ctx, parent, name, kind, mode, uid, gid, "", rdev)
}
