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

func (b *Local) InspectOwner(context.Context, string) (OwnerMarker, error) {
	return OwnerMarker{}, fmt.Errorf("%w: owner inspection requires Linux directory flock", ErrNotSupported)
}

func (b *Local) RemoveOwnerIfUnchanged(context.Context, string, OwnerMarker) error {
	return fmt.Errorf("%w: owner cleanup requires Linux directory flock", ErrNotSupported)
}

var _ ImmutableOwnerStore = (*Local)(nil)
var _ ImmutableOwnerMaintenance = (*Local)(nil)
