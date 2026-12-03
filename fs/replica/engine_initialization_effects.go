package replica

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils/raftstore"
)

// classifyInitialization only classifies owned inputs. Authority must first
// perform the existing full native Verify in its same gate/apply window and
// revalidate the frontier afterward. This callback does not read the live native
// engine, enter a Gate, create a restore receipt, or confer serving permission.
func (e *Engine) classifyInitialization(ctx context.Context, image clustermeta.SnapshotDomain, replay clustermeta.NativeSnapshotReplay) (clustermeta.NativeInitializationEffects, error) {
	zero := clustermeta.NativeInitializationEffects{}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := e.validateSnapshotDomain(image); err != nil {
		return zero, err
	}
	if len(replay.Entries) > raftstore.MaxObservationRecords || len(image.Payload) == 0 || int64(len(image.Payload)) > clustermeta.MaxSnapshotBytes || replay.Version != 1 || replay.SourceLast < image.Applied || replay.Applied < image.Applied {
		return zero, fmt.Errorf("%w: invalid initialization replay bounds", errNamespaceSnapshot)
	}
	previous := replay.SourceLast
	entries := make([]meta.InitializationReplicationEntry, 0, len(replay.Entries))
	for _, entry := range replay.Entries {
		if entry.Domain != e.domain || entry.Decision != "commit" || entry.Sequence <= previous || entry.Sequence > replay.Applied {
			return zero, fmt.Errorf("%w: invalid initialization replay sequence %d", errNamespaceSnapshot, entry.Sequence)
		}
		entries = append(entries, meta.InitializationReplicationEntry{Sequence: entry.Sequence, Payload: entry.Payload})
		previous = entry.Sequence
	}
	if len(entries) == 0 && replay.Applied != image.Applied || len(entries) != 0 && previous != replay.Applied {
		return zero, fmt.Errorf("%w: incomplete initialization replay", errNamespaceSnapshot)
	}
	digest := sha256.Sum256(image.Payload)
	backendSHA256, err := meta.ClassifyInitializationReplication(ctx, image.Payload, meta.NamespaceExpectation{
		Domain: image.Domain, AppliedSequence: image.Applied, Bytes: int64(len(image.Payload)), SHA256: hex.EncodeToString(digest[:]),
	}, meta.NamespaceLimits{MaxBytes: clustermeta.MaxSnapshotBytes}, entries)
	if err != nil {
		return zero, err
	}
	return clustermeta.NativeInitializationEffects{Version: 1, Domain: e.domain, SourceApplied: image.Applied, Applied: replay.Applied, Entries: uint64(len(entries)), Kind: "namespace_markers", BackendIdentitySHA256: backendSHA256}, nil
}
