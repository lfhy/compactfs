package files

import (
	"context"
	"sync"

	"github.com/lfhy/compactfs/fs/core"
)

type inodeReference struct {
	client     *Client
	id         string
	generation uint64
	mu         sync.Mutex
	closed     bool
}

func (c *Client) RetainInode(ctx context.Context, inode uint64) (core.InodeReference, error) {
	r, generation, err := c.callGeneration(ctx, "inode.retain", request{Inode: inode})
	if err != nil {
		return nil, err
	}
	return &inodeReference{client: c, id: r.Handle, generation: generation}, nil
}

func (r *inodeReference) Close(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	_, err := r.client.handleCall(ctx, r.generation, "inode.release", request{Handle: r.id})
	if err == nil {
		r.closed = true
	}
	return err
}

var _ core.InodeRetainer = (*Client)(nil)
