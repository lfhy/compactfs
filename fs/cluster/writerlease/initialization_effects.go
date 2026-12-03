package writerlease

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

// ClassifyInitialization recognizes only the application effects of full fence
// events above an independently verified original snapshot. Authority must also
// verify the complete source/journal/current native state in the same window.
// The reason's syntax is not evidence of its caller, a term or an activation;
// this does not prove that serving or other control operations never occurred.
// It reads owned inputs only, never live RAM or a clock.
func (m *Manager) ClassifyInitialization(ctx context.Context, image authority.SnapshotDomain, replay authority.NativeSnapshotReplay) (authority.NativeInitializationEffects, error) {
	var zero authority.NativeInitializationEffects
	if ctx == nil || m == nil {
		return zero, fmt.Errorf("%w: initialization classifier context/owner required", ErrInvalid)
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if image.Version != authority.SnapshotDomainVersion || image.Domain != Domain || replay.Version != 1 || replay.SourceLast < image.Applied || replay.Applied < image.Applied {
		return zero, fmt.Errorf("%w: initialization fence cut differs", ErrInvalid)
	}
	// The mandatory original native verifier has already validated every lease
	// and complete contents. Classification only needs this source header;
	// do not allocate/validate the whole lease set again for each capture.
	var base struct {
		Version int    `json:"version"`
		Fence   uint64 `json:"fence"`
		Epoch   uint64 `json:"epoch"`
		Applied uint64 `json:"applied"`
	}
	if err := json.Unmarshal(image.Payload, &base); err != nil {
		return zero, fmt.Errorf("%w: initialization source snapshot: %v", ErrInvalid, err)
	}
	if base.Applied != image.Applied {
		return zero, fmt.Errorf("%w: initialization source watermark differs", ErrInvalid)
	}
	if base.Version != snapshotVersion || base.Fence > base.Epoch || base.Epoch > base.Applied || base.Applied != 0 && base.Epoch == 0 {
		return zero, fmt.Errorf("%w: initialization source event header differs", ErrInvalid)
	}
	previous, fence, epoch := replay.SourceLast, base.Fence, base.Epoch
	for _, entry := range replay.Entries {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		if entry.Domain != Domain || entry.Decision != "commit" || entry.Sequence <= previous || entry.Sequence > replay.Applied {
			return zero, fmt.Errorf("%w: initialization fence entry differs", ErrInvalid)
		}
		e, err := decodeLeaseEvent(entry.Payload)
		if err != nil {
			return zero, fmt.Errorf("%w: initialization fence encoding: %v", ErrInvalid, err)
		}
		canonical, err := json.Marshal(e)
		if err != nil || !bytes.Equal(canonical, entry.Payload) {
			return zero, fmt.Errorf("%w: initialization fence must be exact canonical event", ErrInvalid)
		}
		if e.Version != eventVersion || e.Operation != "fence" || e.Record != (Record{}) || len(e.Targets) != 0 || len(e.Remove) != 0 || !e.Expires.IsZero() || fence == math.MaxUint64 || epoch == math.MaxUint64 || e.Fence != fence+1 || e.Epoch != epoch+1 {
			return zero, fmt.Errorf("%w: initialization may only advance and clear the full fence", ErrInvalid)
		}
		var term, activation uint64
		if n, err := fmt.Sscanf(e.Reason, "Meta activation term=%d activation=%d", &term, &activation); err != nil || n != 2 || term == 0 || activation == 0 || e.Reason != fmt.Sprintf("Meta activation term=%d activation=%d", term, activation) {
			return zero, fmt.Errorf("%w: initialization fence reason differs", ErrInvalid)
		}
		previous, fence, epoch = entry.Sequence, e.Fence, e.Epoch
	}
	if len(replay.Entries) == 0 && replay.Applied != image.Applied || len(replay.Entries) != 0 && previous != replay.Applied {
		return zero, fmt.Errorf("%w: initialization fence tail is incomplete", ErrInvalid)
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return authority.NativeInitializationEffects{Version: 1, Domain: Domain, SourceApplied: image.Applied, Applied: replay.Applied, Entries: uint64(len(replay.Entries)), Kind: "writerlease_fences"}, nil
}
