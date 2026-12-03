package writerlease

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

// VerifySnapshot reconstructs an independent complete lease state from the
// original snapshot and exact committed tail. Authority holds its apply barrier;
// this callback never restores or changes the active manager and does not use
// the local lease clock to discard absolute deadlines from the supplied state.
func (m *Manager) VerifySnapshot(ctx context.Context, image authority.SnapshotDomain, replay authority.NativeSnapshotReplay) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if image.Version != authority.SnapshotDomainVersion || image.Domain != Domain || replay.Version != 1 || replay.SourceLast < image.Applied || replay.Applied < image.Applied {
		return fmt.Errorf("%w: invalid writerlease native verification cut", ErrInvalid)
	}
	previous := replay.SourceLast
	for _, entry := range replay.Entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Domain != Domain || entry.Decision != "commit" || entry.Sequence <= previous || entry.Sequence > replay.Applied {
			return fmt.Errorf("%w: invalid writerlease native verification entry", ErrInvalid)
		}
		previous = entry.Sequence
	}
	if (len(replay.Entries) == 0 && replay.Applied != image.Applied) || (len(replay.Entries) != 0 && previous != replay.Applied) {
		return fmt.Errorf("%w: incomplete writerlease native verification tail", ErrInvalid)
	}
	var base SnapshotState
	if err := json.Unmarshal(image.Payload, &base); err != nil {
		return fmt.Errorf("%w: decode writerlease snapshot: %v", ErrInvalid, err)
	}
	if base.Applied != image.Applied {
		return fmt.Errorf("%w: writerlease payload watermark differs from verification cut", ErrInvalid)
	}
	// Reuse only the private, read-only shadow reconstruction, not Restore or
	// the startup context capability. Equal/zero-tail cuts still compare every
	// lease field, absolute deadline and the global fence/epoch/applied marks.
	return m.verifyStartupSnapshotReplay(ctx, base, authority.SnapshotStartupReplayProof{
		Version: replay.Version, Applied: replay.Applied, Entries: replay.Entries,
	})
}
