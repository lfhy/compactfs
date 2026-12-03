package auth

import (
	"context"
	"errors"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

// verifyAuthoritySnapshot is a read-only native participant callback. Authority
// owns the same-cut apply barrier and validates the supplied image and exact
// persisted journal prefix/tail; this callback reconstructs all native contents.
// It neither calls Restore nor accepts a startup replay capability.
func (s *Server) verifyAuthoritySnapshot(ctx context.Context, image authority.SnapshotDomain, replay authority.NativeSnapshotReplay) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateAuthSnapshotCut(image); err != nil {
		return err
	}
	if replay.Version != 1 || replay.SourceLast < image.Applied || replay.Applied < image.Applied {
		return errors.New("invalid Auth native verification cut")
	}
	previous := replay.SourceLast
	for _, entry := range replay.Entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Domain != "auth" || entry.Decision != "commit" || entry.Sequence <= previous || entry.Sequence > replay.Applied {
			return errors.New("invalid Auth native verification entry")
		}
		previous = entry.Sequence
	}
	if len(replay.Entries) == 0 {
		if replay.Applied != image.Applied {
			return errors.New("incomplete Auth native verification tail")
		}
	} else if previous != replay.Applied {
		return errors.New("incomplete Auth native verification tail")
	}
	tables, err := decodeAuthAuthoritySnapshot(image.Payload)
	if err != nil {
		return err
	}
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	if s.closed.Load() {
		return errors.New("Auth closed")
	}
	// The private shadow path preserves every fixed-schema field and the exact
	// original Apply payload/hash. The DTO is not installed in any context and
	// never relaxes the separate Restore/startup admission rules.
	if err := s.verifyAuthorityStartupReplay(ctx, image, tables, authority.SnapshotStartupReplayProof{
		Version: replay.Version, Applied: replay.Applied, Entries: replay.Entries,
	}); err != nil {
		return err
	}
	// Also cover cancellation during checked scratch close/removal.
	return ctx.Err()
}
