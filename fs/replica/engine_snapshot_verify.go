package replica

import (
	"context"
	"fmt"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/meta"
)

// verifySnapshotReplay is the non-destructive online participant callback. Its
// caller owns the committed image/range and Authority's apply guard; snapshotMu
// excludes this engine's native Apply. Direct calls only compare supplied
// contents and provide no provenance, quorum or serving authorization.
func (e *Engine) verifySnapshotReplay(ctx context.Context, image clustermeta.SnapshotDomain, replay clustermeta.NativeSnapshotReplay) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := e.validateSnapshotDomain(image); err != nil {
		return err
	}
	if len(image.Payload) == 0 || int64(len(image.Payload)) > clustermeta.MaxSnapshotBytes {
		return fmt.Errorf("%w: invalid payload size %d", errNamespaceSnapshot, len(image.Payload))
	}
	if replay.Version != 1 || replay.SourceLast < image.Applied || replay.Applied < image.Applied {
		return fmt.Errorf("%w: invalid online replay cut source=%d applied=%d image=%d version=%d", errNamespaceSnapshot, replay.SourceLast, replay.Applied, image.Applied, replay.Version)
	}
	previous := replay.SourceLast
	for _, entry := range replay.Entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Domain != e.domain || entry.Decision != "commit" || entry.Sequence <= previous || entry.Sequence > replay.Applied {
			return fmt.Errorf("%w: invalid online replay entry at sequence %d", errNamespaceSnapshot, entry.Sequence)
		}
		previous = entry.Sequence
	}
	if (len(replay.Entries) == 0 && replay.Applied != image.Applied) || (len(replay.Entries) != 0 && previous != replay.Applied) {
		return fmt.Errorf("%w: incomplete online replay from %d to %d", errNamespaceSnapshot, image.Applied, replay.Applied)
	}
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	applied, err := meta.ReadReplicatedSequence(ctx, e.base, e.domain)
	if err != nil {
		return err
	}
	if applied != replay.Applied {
		return fmt.Errorf("%w: online native applied %d expected %d", errNamespaceSnapshot, applied, replay.Applied)
	}
	// Even an empty tail reconstructs and compares every native record.
	if err := e.compareSnapshotReplay(ctx, image, applied, replay.Entries); err != nil {
		return err
	}
	return ctx.Err()
}
