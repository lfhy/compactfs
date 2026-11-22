package placement

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"strings"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

// SnapshotDomain is the placement authority event domain and participant name.
// It must match the domain registered with Authority.
const SnapshotDomain = "placement"

var (
	ErrSnapshotIdentity  = errors.New("placement snapshot storage identity mismatch")
	ErrSnapshotCut       = errors.New("placement snapshot cut or domain mismatch")
	ErrSnapshotBehind    = errors.New("placement store is behind the snapshot cut")
	ErrSnapshotMismatch  = errors.New("placement store does not match the canonical snapshot stream")
	ErrSnapshotAhead     = errors.New("placement store advanced beyond the cut without independently replayed state")
	ErrSnapshotIntegrity = errors.New("placement snapshot is invalid")
)

// AdvancedReplay reconstructs the canonical placement stream at currentApplied
// from the base payload and the retained Authority tail. It is required before
// a Store ahead of the cut can be accepted. The callback must reconstruct the
// state independently: returning bytes from the current Store, or deriving them
// only from its marker, does not prove the required prefix relationship. The
// reconstructed stream embeds currentApplied; after this check, the outer
// Authority tail and final DomainApplied comparison still own the commit
// watermark boundary.
type AdvancedReplay func(context.Context, authority.SnapshotDomain, uint64) ([]byte, error)

// SnapshotParticipantConfig binds one open placement Store to the trusted local
// storage identity and explicit restore budgets. StorageIdentity must come from
// durable local configuration, not from the candidate snapshot. Limits apply to
// both the captured stream and the stream reconstructed during restore.
// ReplayAdvanced is optional for equal cuts and mandatory before a Store ahead
// of the cut can be accepted.
type SnapshotParticipantConfig struct {
	Store           *Store
	StorageIdentity string
	Limits          SnapshotLimits
	ReplayAdvanced  AdvancedReplay
}

// SnapshotParticipant implements the placement side of an Authority local
// snapshot. Capture emits the Store's canonical bbolt stream at the exact cut.
// Restore verifies a Store that was installed before Open; it never replaces or
// rewrites the active database.
type SnapshotParticipant struct {
	store    *Store
	identity string
	limits   SnapshotLimits
	replay   AdvancedReplay
}

// NewSnapshotParticipant validates a root Store binding and explicit limits.
// StorageIdentity is a durable local expectation, not a value learned from the
// candidate image. ReplayAdvanced may be nil until a Store ahead of the cut is
// supplied; in that case only exact-cut restore is accepted.
func NewSnapshotParticipant(cfg SnapshotParticipantConfig) (*SnapshotParticipant, error) {
	if cfg.Store == nil || cfg.Store.db == nil || cfg.Store.borrowed || cfg.Store.namespaceID != "" {
		return nil, errors.New("placement snapshot participant requires the root open store")
	}
	if cfg.StorageIdentity == "" || len(cfg.StorageIdentity) > 64<<10 {
		return nil, errors.New("placement snapshot participant requires the persisted storage identity")
	}
	limits, err := explicitSnapshotLimits(cfg.Limits)
	if err != nil {
		return nil, err
	}
	return &SnapshotParticipant{store: cfg.Store, identity: cfg.StorageIdentity, limits: limits, replay: cfg.ReplayAdvanced}, nil
}

// Callbacks returns the callbacks accepted by Authority.RegisterSnapshotParticipant.
func (p *SnapshotParticipant) Callbacks() authority.SnapshotParticipant {
	return authority.SnapshotParticipant{Capture: p.Capture, Restore: p.Restore}
}

// Capture validates the Authority cut against the live placement watermark and
// writes one bounded canonical Store.Snapshot stream. Authority serializes this
// callback with Apply; the second watermark read rejects accidental concurrent
// advancement outside that contract.
func (p *SnapshotParticipant) Capture(ctx context.Context, cut authority.SnapshotDomain) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validatePlacementSnapshotDomain(cut); err != nil {
		return nil, err
	}
	if len(cut.Payload) != 0 {
		return nil, fmt.Errorf("%w: capture cut carries a payload", ErrSnapshotCut)
	}
	if identity := p.store.StorageIdentity(); identity != p.identity {
		return nil, fmt.Errorf("%w: store %q expected %q", ErrSnapshotIdentity, identity, p.identity)
	}
	if err := p.store.lockApply(ctx); err != nil {
		return nil, err
	}
	defer p.store.unlockApply()
	before, err := p.store.AppliedSequence(ctx)
	if err != nil {
		return nil, err
	}
	if before != cut.Applied {
		return nil, fmt.Errorf("%w: cut applied %d store applied %d", ErrSnapshotCut, cut.Applied, before)
	}
	var output boundedSnapshotBuffer
	output.limit = p.limits.MaxBytes
	if err = p.store.Snapshot(ctx, &output); err != nil {
		return nil, err
	}
	after, err := p.store.AppliedSequence(ctx)
	if err != nil {
		return nil, err
	}
	if after != cut.Applied {
		return nil, fmt.Errorf("%w: store advanced from %d to %d during capture", ErrSnapshotCut, cut.Applied, after)
	}
	if identity := p.store.StorageIdentity(); identity != p.identity {
		return nil, fmt.Errorf("%w: store %q expected %q", ErrSnapshotIdentity, identity, p.identity)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return output.Bytes(), nil
}

// Restore verifies a Store that the caller installed with InstallSnapshot and
// opened before Raft starts. Equal cuts require exact canonical stream equality.
// A Store ahead of the cut is accepted only when ReplayAdvanced independently
// reconstructs its canonical stream from the base payload and retained tail;
// a marker or a local receipt is not sufficient evidence. Restore never writes
// or advances the database. The outer Authority tail replay and final
// DomainApplied check remain responsible for the final watermark.
func (p *SnapshotParticipant) Restore(ctx context.Context, image authority.SnapshotDomain) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validatePlacementSnapshotDomain(image); err != nil {
		return err
	}
	if len(image.Payload) == 0 || int64(len(image.Payload)) > p.limits.MaxBytes {
		return fmt.Errorf("%w: payload size %d", ErrSnapshotIntegrity, len(image.Payload))
	}
	digest := sha256.Sum256(image.Payload)
	payloadDigest := hex.EncodeToString(digest[:])

	if identity := p.store.StorageIdentity(); identity != p.identity {
		return fmt.Errorf("%w: store %q expected %q", ErrSnapshotIdentity, identity, p.identity)
	}
	if err := p.store.lockApply(ctx); err != nil {
		return err
	}
	defer p.store.unlockApply()
	if identity := p.store.StorageIdentity(); identity != p.identity {
		return fmt.Errorf("%w: store %q expected %q", ErrSnapshotIdentity, identity, p.identity)
	}
	current, err := p.store.AppliedSequence(ctx)
	if err != nil {
		return err
	}
	switch {
	case current < image.Applied:
		return fmt.Errorf("%w: store applied %d cut applied %d", ErrSnapshotBehind, current, image.Applied)
	case current == image.Applied:
		actualBytes, actualDigest, err := p.currentStream(ctx)
		if err != nil {
			return err
		}
		if actualBytes != int64(len(image.Payload)) || !strings.EqualFold(actualDigest, payloadDigest) {
			return fmt.Errorf("%w: store %d bytes/%s payload %d bytes/%s", ErrSnapshotMismatch, actualBytes, actualDigest, len(image.Payload), payloadDigest)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		return nil
	case current > image.Applied:
		if p.replay == nil {
			return fmt.Errorf("%w: store applied %d cut applied %d", ErrSnapshotAhead, current, image.Applied)
		}
		expected, err := p.replay(ctx, image, current)
		if err != nil {
			return err
		}
		if len(expected) == 0 || int64(len(expected)) > p.limits.MaxBytes {
			return fmt.Errorf("%w: replayed stream size %d", ErrSnapshotIntegrity, len(expected))
		}
		expectedDigest := sha256.Sum256(expected)
		actualBytes, actualDigest, err := p.currentStream(ctx)
		if err != nil {
			return err
		}
		if actualBytes != int64(len(expected)) || !strings.EqualFold(actualDigest, hex.EncodeToString(expectedDigest[:])) {
			return fmt.Errorf("%w: store %d bytes/%s independently replayed %d bytes", ErrSnapshotMismatch, actualBytes, actualDigest, len(expected))
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		return nil
	default:
		return fmt.Errorf("%w: unreachable applied state", ErrSnapshotIntegrity)
	}
}

func validatePlacementSnapshotDomain(image authority.SnapshotDomain) error {
	if image.Version != authority.SnapshotDomainVersion || image.Domain != SnapshotDomain {
		return fmt.Errorf("%w: version %d domain %q", ErrSnapshotCut, image.Version, image.Domain)
	}
	return nil
}

func (p *SnapshotParticipant) currentStream(ctx context.Context) (int64, string, error) {
	var output snapshotDigestWriter
	output.hash = sha256.New()
	output.limit = p.limits.MaxBytes
	if err := p.store.Snapshot(ctx, &output); err != nil {
		return 0, "", err
	}
	if err := ctx.Err(); err != nil {
		return 0, "", err
	}
	return output.size, hex.EncodeToString(output.hash.Sum(nil)), nil
}

type boundedSnapshotBuffer struct {
	bytes.Buffer
	limit int64
}

func (w *boundedSnapshotBuffer) Write(p []byte) (int, error) {
	if int64(len(p)) > w.limit-int64(w.Len()) {
		return 0, errors.New("cluster index snapshot exceeds size limit")
	}
	return w.Buffer.Write(p)
}

type snapshotDigestWriter struct {
	hash  hash.Hash
	size  int64
	limit int64
}

func (w *snapshotDigestWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > w.limit-w.size {
		return 0, errors.New("cluster index snapshot exceeds size limit")
	}
	n, err := w.hash.Write(p)
	w.size += int64(n)
	return n, err
}
