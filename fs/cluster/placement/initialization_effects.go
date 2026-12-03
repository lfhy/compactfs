package placement

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

// ClassifyInitialization accepts only original scalar identity-initialization
// commands that retain the proven source storage identity. Authority must have
// independently verified the complete source/native state and global journal;
// this callback describes application effects, never caller intent, controls,
// prior serving, grants or transition authorization. The stricter same-identity
// profile does not narrow the separate existing Verify/Restore contracts.
func (p *SnapshotParticipant) ClassifyInitialization(ctx context.Context, image authority.SnapshotDomain, replay authority.NativeSnapshotReplay) (out authority.NativeInitializationEffects, err error) {
	var zero authority.NativeInitializationEffects
	if ctx == nil {
		return zero, errors.New("placement initialization effects context required")
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := validatePlacementSnapshotDomain(image); err != nil {
		return zero, err
	}
	if len(image.Payload) == 0 || int64(len(image.Payload)) > p.limits.MaxBytes || replay.Version != 1 || replay.SourceLast < image.Applied || replay.Applied < image.Applied {
		return zero, fmt.Errorf("%w: invalid initialization source or range", ErrSnapshotCut)
	}
	previous := replay.SourceLast
	for _, entry := range replay.Entries {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		if entry.Domain != SnapshotDomain || entry.Decision != "commit" || entry.Sequence <= previous || entry.Sequence > replay.Applied {
			return zero, fmt.Errorf("%w: invalid initialization entry", ErrSnapshotCut)
		}
		previous = entry.Sequence
	}
	if len(replay.Entries) == 0 && replay.Applied != image.Applied || len(replay.Entries) != 0 && previous != replay.Applied {
		return zero, fmt.Errorf("%w: incomplete initialization range", ErrSnapshotCut)
	}
	if err := p.store.beginOperation(ctx); err != nil {
		return zero, err
	}
	defer p.store.endOperation()
	// Inspect the original payload under its existing explicit bounds. All
	// temporary ownership is checked, including on cancellation or rejection.
	stream, err := newParticipantSnapshotFile("compactfs-placement-init-effects-*", p.limits.MaxBytes)
	if err != nil {
		return zero, err
	}
	defer func() {
		err = errors.Join(err, stream.discardChecked(), ctx.Err())
		if err != nil {
			out = zero
		}
	}()
	if err := stream.writeAll(ctx, image.Payload); err != nil {
		return zero, err
	}
	if err := stream.close(); err != nil {
		return zero, err
	}
	info, err := stream.inspect(ctx, p.limits)
	if err != nil {
		return zero, err
	}
	if info.Bytes != int64(len(image.Payload)) || info.AppliedSequence != image.Applied {
		return zero, fmt.Errorf("%w: initialization payload cut differs", ErrSnapshotCut)
	}
	identity := info.StorageIdentity
	if identity != p.sourceIdentity || identity != p.identity || identity != p.store.StorageIdentity() {
		return zero, fmt.Errorf("%w: initialization requires the original storage identity", ErrSnapshotIdentity)
	}
	for _, entry := range replay.Entries {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		var mutation indexMutation
		if len(entry.Payload) == 0 || len(entry.Payload) > 64<<10 || json.Unmarshal(entry.Payload, &mutation) != nil {
			return zero, errors.New("invalid placement initialization command")
		}
		canonical, err := json.Marshal(mutation)
		if err != nil || !bytes.Equal(canonical, entry.Payload) {
			return zero, errors.New("noncanonical placement initialization command")
		}
		if mutation.Version != 1 || !mutation.Init || mutation.Identity != identity || mutation.Key != "" || mutation.Record != nil || mutation.Delete || mutation.Expected != "" || mutation.Volume != nil || mutation.VolumeExpected != "" || mutation.VolumeEpoch != 0 {
			return zero, errors.New("placement command has non-initialization effects")
		}
	}
	digest := sha256.Sum256([]byte(identity))
	return authority.NativeInitializationEffects{Version: 1, Domain: SnapshotDomain, SourceApplied: image.Applied, Applied: replay.Applied, Entries: uint64(len(replay.Entries)), Kind: "placement_identity", BackendIdentitySHA256: hex.EncodeToString(digest[:])}, nil
}
