package auth

import (
	"context"
	"errors"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

// classifyInitialization describes only the supplied application effects after
// Authority's complete native/durable comparison. Existing CPFSAIM1 sources
// have a nonzero global prefix, so the real activation Bootstrap is a no-op.
// Authority additionally rejects any global tail (including aborts); this
// per-domain callback cannot infer absence of other-domain or control records.
// It supplies no assertion about earlier Issue calls, grants or serving.
func (s *Server) classifyInitialization(ctx context.Context, image authority.SnapshotDomain, replay authority.NativeSnapshotReplay) (authority.NativeInitializationEffects, error) {
	var zero authority.NativeInitializationEffects
	if ctx == nil {
		return zero, errors.New("Auth initialization effects context required")
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := validateAuthSnapshotCut(image); err != nil {
		return zero, err
	}
	if s.closed.Load() || len(image.Payload) == 0 || len(image.Payload) > maxAuthoritySnapshotBytes {
		return zero, errors.New("Auth initialization effects source unavailable")
	}
	if replay.Version != 1 || replay.SourceLast < image.Applied || replay.Applied != image.Applied || len(replay.Entries) != 0 {
		return zero, errors.New("Auth initialization requires an unchanged application state")
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if s.closed.Load() {
		return zero, errors.New("Auth closed")
	}
	return authority.NativeInitializationEffects{Version: 1, Domain: "auth", SourceApplied: image.Applied, Applied: replay.Applied, Kind: "auth_unchanged"}, nil
}
