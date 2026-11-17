package meta

import (
	"context"
	"errors"
)

// ViewPublished samples external state after every admitted Namespace mutation
// has finished publishing its RAM indexes. It excludes new mutations for fn's
// lifetime, but does not hold the RAM read lock or add work to ordinary reads.
// fn may read Namespace state and its Engine cursor; it must not mutate this
// Namespace, re-enter ViewPublished, or retain the publication boundary.
// Engine durability and health remain the callback's responsibility.
func (n *Namespace) ViewPublished(ctx context.Context, fn func() error) error {
	if fn == nil {
		return errors.New("published namespace view requires a callback")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	return fn()
}
