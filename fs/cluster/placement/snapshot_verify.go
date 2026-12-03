package placement

import (
	"context"
	"fmt"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

// Verify compares the original image plus exact committed domain tail with the
// full current native state. Authority owns provenance and the global apply
// guard; these operation/apply guards protect local resources only. Unlike
// Restore, success never pins the active storage identity or recovery state.
func (p *SnapshotParticipant) Verify(ctx context.Context, image authority.SnapshotDomain, replay authority.NativeSnapshotReplay) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validatePlacementSnapshotDomain(image); err != nil {
		return err
	}
	if len(image.Payload) == 0 || int64(len(image.Payload)) > p.limits.MaxBytes {
		return fmt.Errorf("%w: payload size %d", ErrSnapshotIntegrity, len(image.Payload))
	}
	if replay.Version != 1 || replay.SourceLast < image.Applied || replay.Applied < image.Applied {
		return fmt.Errorf("%w: invalid online replay cut source=%d applied=%d image=%d version=%d", ErrSnapshotCut, replay.SourceLast, replay.Applied, image.Applied, replay.Version)
	}
	previous := replay.SourceLast
	for _, entry := range replay.Entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Domain != SnapshotDomain || entry.Decision != "commit" || entry.Sequence <= previous || entry.Sequence > replay.Applied {
			return fmt.Errorf("%w: invalid online replay entry %d", ErrSnapshotCut, entry.Sequence)
		}
		previous = entry.Sequence
	}
	if (len(replay.Entries) == 0 && replay.Applied != image.Applied) || (len(replay.Entries) != 0 && previous != replay.Applied) {
		return fmt.Errorf("%w: incomplete online replay from %d to %d", ErrSnapshotCut, image.Applied, replay.Applied)
	}
	if err := p.store.beginOperation(ctx); err != nil {
		return err
	}
	defer p.store.endOperation()
	if err := p.store.lockApply(ctx); err != nil {
		return err
	}
	defer p.store.unlockApply()
	if identity := p.store.StorageIdentity(); identity != p.identity {
		return fmt.Errorf("%w: store %q expected %q", ErrSnapshotIdentity, identity, p.identity)
	}
	current, err := p.store.appliedSequence(ctx)
	if err != nil {
		return err
	}
	if current != replay.Applied {
		return fmt.Errorf("%w: online store applied %d expected %d", ErrSnapshotCut, current, replay.Applied)
	}
	if err := p.compareSnapshotReplay(ctx, image, current, replay.Entries); err != nil {
		return err
	}
	return ctx.Err()
}
