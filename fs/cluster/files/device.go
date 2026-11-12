package files

import (
	"context"

	"github.com/lfhy/compactfs/fs/meta"
)

func (c *Client) CreateDevice(ctx context.Context, parent uint64, name string, kind meta.Kind, mode, uid, gid, rdev uint32) (meta.Entry, error) {
	r, err := c.call(ctx, "mknod", request{Parent: parent, Name: name, Kind: kind, Mode: mode, UID: uid, GID: gid, Rdev: rdev})
	return r.Entry, err
}
