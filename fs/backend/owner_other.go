//go:build !linux

package backend

import (
	"context"
	"fmt"
)

func (b *Local) AcquireOwner(context.Context, string) (OwnerLease, error) {
	return OwnerLease{}, fmt.Errorf("%w: owner-safe markers require Linux directory flock", ErrNotSupported)
}

func (b *Local) ReleaseOwner(context.Context, string, OwnerLease) error {
	return fmt.Errorf("%w: owner-safe markers require Linux directory flock", ErrNotSupported)
}

var _ ImmutableOwnerStore = (*Local)(nil)
