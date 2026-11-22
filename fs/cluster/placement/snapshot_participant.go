package placement

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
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
	ErrSnapshotAhead     = errors.New("placement store advanced beyond the snapshot cut; exact-cut restore required")
	ErrSnapshotIntegrity = errors.New("placement snapshot is invalid")
)

// SnapshotParticipantConfig binds one open placement Store to the trusted local
// storage identity and explicit restore budgets. StorageIdentity must come from
// durable local configuration, not from the candidate snapshot. An optional
// SourceStorageIdentity identifies the CPFSAUS1 stream; it must also come from
// an independent install/snapshot intent, never from candidate metadata. An
// empty SourceStorageIdentity preserves the exact same-path behavior. Limits
// apply to both captured streams and restore payloads.
//
// The domain image comes from the CPFSAUS1 local persisted checkpoint. This API
// treats it as trusted local state, not as Byzantine-authenticated data from a
// remote peer. Exact-cut verification proves that the installed Store and the
// supplied payload contain the same complete logical placement cut. Same-
// identity payloads additionally require exact canonical bbolt bytes; cross-
// identity payloads are compared by a domain-separated logical fingerprint that
// omits only format/storage-identity. It does not reconstruct or authenticate
// that stream from the Authority WAL.
type SnapshotParticipantConfig struct {
	Store                 *Store
	StorageIdentity       string
	SourceStorageIdentity string
	Limits                SnapshotLimits
}

// SnapshotParticipant implements the placement side of an Authority local
// snapshot. Capture emits the Store's canonical bbolt stream at the exact cut.
// Restore verifies a Store that was installed before Open; it never replaces or
// rewrites the active database.
type SnapshotParticipant struct {
	store          *Store
	identity       string
	sourceIdentity string
	limits         SnapshotLimits
}

// NewSnapshotParticipant validates a root Store binding and explicit limits.
// StorageIdentity is a durable local expectation, not a value learned from the
// candidate image. SourceStorageIdentity is an independent trusted expectation
// for the incoming CPFSAUS1 image and defaults to StorageIdentity. Restore
// accepts only the exact-cut Store installed before Open; a Store already ahead
// of the cut is never treated as reconstructed state.
func NewSnapshotParticipant(cfg SnapshotParticipantConfig) (*SnapshotParticipant, error) {
	if cfg.Store == nil || cfg.Store.borrowed || cfg.Store.namespaceID != "" {
		return nil, errors.New("placement snapshot participant requires the root open store")
	}
	if err := cfg.Store.beginOperation(context.Background()); err != nil {
		return nil, errors.New("placement snapshot participant requires the root open store")
	}
	open := cfg.Store.db != nil
	cfg.Store.endOperation()
	if !open {
		return nil, errors.New("placement snapshot participant requires the root open store")
	}
	if err := validateSnapshotStorageIdentity("placement snapshot local", cfg.StorageIdentity); err != nil {
		return nil, err
	}
	sourceIdentity := cfg.SourceStorageIdentity
	if sourceIdentity == "" {
		sourceIdentity = cfg.StorageIdentity
	}
	if err := validateSnapshotStorageIdentity("placement snapshot source", sourceIdentity); err != nil {
		return nil, err
	}
	limits, err := explicitSnapshotLimits(cfg.Limits)
	if err != nil {
		return nil, err
	}
	return &SnapshotParticipant{store: cfg.Store, identity: cfg.StorageIdentity, sourceIdentity: sourceIdentity, limits: limits}, nil
}

// Callbacks returns the callbacks accepted by Authority.RegisterSnapshotParticipant.
func (p *SnapshotParticipant) Callbacks() authority.SnapshotParticipant {
	return authority.SnapshotParticipant{Capture: p.Capture, Restore: p.Restore}
}

// Capture validates the Authority cut against the live placement watermark and
// writes one canonical Store.Snapshot stream into a private temporary file.
// The stream is reopened with canonicalSize=true and inspected under every
// SnapshotLimits value before any bytes are returned. Authority serializes this
// callback with Apply; the second watermark read rejects accidental concurrent
// advancement outside that contract.
func (p *SnapshotParticipant) Capture(ctx context.Context, cut authority.SnapshotDomain) ([]byte, error) {
	if err := p.store.beginOperation(ctx); err != nil {
		return nil, err
	}
	defer p.store.endOperation()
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
	before, err := p.store.appliedSequence(ctx)
	if err != nil {
		return nil, err
	}
	if before != cut.Applied {
		return nil, fmt.Errorf("%w: cut applied %d store applied %d", ErrSnapshotCut, cut.Applied, before)
	}
	stream, err := p.snapshotStore(ctx, "capture")
	if err != nil {
		return nil, err
	}
	defer stream.discard()
	if stream.info.AppliedSequence != cut.Applied {
		return nil, fmt.Errorf("%w: captured applied %d cut applied %d", ErrSnapshotCut, stream.info.AppliedSequence, cut.Applied)
	}
	after, err := p.store.appliedSequence(ctx)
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
	data, err := os.ReadFile(stream.path)
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != stream.info.Bytes {
		return nil, fmt.Errorf("%w: captured stream read %d bytes, inspected %d", ErrSnapshotIntegrity, len(data), stream.info.Bytes)
	}
	digest := sha256.Sum256(data)
	if !strings.EqualFold(hex.EncodeToString(digest[:]), stream.digest()) {
		return nil, fmt.Errorf("%w: captured stream changed after inspection", ErrSnapshotIntegrity)
	}
	return data, nil
}

// Restore verifies a Store that the caller installed with InstallSnapshot and
// opened before Raft starts. The CPFSAUS1 payload is trusted local persisted
// state, not Byzantine authentication from a remote peer. Equal cuts require the
// payload's independently configured source identity and the Store's local
// identity, then validate both complete streams under all SnapshotLimits values.
// Equal source/local identities retain exact canonical byte/SHA-256 equality.
// Different identities require equality of the complete logical fingerprint,
// which excludes only format/storage-identity; it still includes every object,
// data-volume entry, format marker and the authority watermark. Equal-cut
// success does not reconstruct or authenticate the image from the Authority WAL.
//
// A behind marker reports ErrSnapshotBehind. An ahead marker always reports
// ErrSnapshotAhead: production opens the exact-cut candidate installed before
// Raft starts, so there is no advanced-replay path here. Restore never writes
// or advances the database. The outer Authority tail replay and final
// DomainApplied check remain responsible for the final watermark.
// A successful cross-identity restore pins the local identity in process so
// subsequent source-authored tail mutations cannot overwrite it.
func (p *SnapshotParticipant) Restore(ctx context.Context, image authority.SnapshotDomain) error {
	if err := p.store.beginOperation(ctx); err != nil {
		return err
	}
	defer p.store.endOperation()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validatePlacementSnapshotDomain(image); err != nil {
		return err
	}
	if len(image.Payload) == 0 || int64(len(image.Payload)) > p.limits.MaxBytes {
		return fmt.Errorf("%w: payload size %d", ErrSnapshotIntegrity, len(image.Payload))
	}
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
	current, err := p.store.appliedSequence(ctx)
	if err != nil {
		return err
	}
	if current < image.Applied {
		return fmt.Errorf("%w: store applied %d cut applied %d", ErrSnapshotBehind, current, image.Applied)
	}
	if current > image.Applied {
		return fmt.Errorf("%w: store applied %d cut applied %d", ErrSnapshotAhead, current, image.Applied)
	}

	payload, err := p.inspectPayload(ctx, image)
	if err != nil {
		return err
	}
	defer payload.discard()
	actual, err := p.snapshotStore(ctx, "current")
	if err != nil {
		return err
	}
	defer actual.discard()
	if actual.info.AppliedSequence != image.Applied {
		return fmt.Errorf("%w: current applied %d cut applied %d", ErrSnapshotCut, actual.info.AppliedSequence, image.Applied)
	}
	if p.sourceIdentity == p.identity {
		if actual.info.Bytes != payload.info.Bytes || !strings.EqualFold(actual.digest(), payload.digest()) {
			return fmt.Errorf("%w: store %d bytes/%s payload %d bytes/%s", ErrSnapshotMismatch, actual.info.Bytes, actual.digest(), payload.info.Bytes, payload.digest())
		}
	} else if actual.logicalFingerprint == "" || payload.logicalFingerprint == "" || actual.logicalFingerprint != payload.logicalFingerprint {
		return fmt.Errorf("%w: store logical %s payload logical %s", ErrSnapshotMismatch, actual.logicalFingerprint, payload.logicalFingerprint)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.sourceIdentity != p.identity && !p.store.pinStorageIdentity(p.identity) {
		return fmt.Errorf("%w: store changed before local identity pin", ErrSnapshotIdentity)
	}
	return nil
}

func validatePlacementSnapshotDomain(image authority.SnapshotDomain) error {
	if image.Version != authority.SnapshotDomainVersion || image.Domain != SnapshotDomain {
		return fmt.Errorf("%w: version %d domain %q", ErrSnapshotCut, image.Version, image.Domain)
	}
	return nil
}

// snapshotStore writes the live Store image to a private temporary file, then
// validates the complete file with inspectSnapshot(canonicalSize=true). This is
// what applies MaxRecords and MaxObjectBytes to Capture and to the current
// exact-cut comparison in Restore; the file is never published or reused.
func (p *SnapshotParticipant) snapshotStore(ctx context.Context, label string) (_ *participantSnapshotFile, err error) {
	stream, err := newParticipantSnapshotFile("compactfs-placement-"+label+"-*", p.limits.MaxBytes)
	if err != nil {
		return nil, err
	}
	keep := false
	defer func() {
		if !keep {
			stream.discard()
		}
	}()
	if err = p.store.snapshot(ctx, stream); err != nil {
		return nil, err
	}
	if err = stream.close(); err != nil {
		return nil, err
	}
	info, err := stream.inspect(ctx, p.limits)
	if err != nil {
		return nil, fmt.Errorf("%w: inspect %s stream: %w", ErrSnapshotIntegrity, label, err)
	}
	if info.Bytes != stream.size {
		return nil, fmt.Errorf("%w: %s stream wrote %d bytes, inspected %d", ErrSnapshotIntegrity, label, stream.size, info.Bytes)
	}
	if info.StorageIdentity != p.identity {
		return nil, fmt.Errorf("%w: %s stream identity %q expected %q", ErrSnapshotIdentity, label, info.StorageIdentity, p.identity)
	}
	stream.info = info
	keep = true
	return stream, nil
}

// inspectPayload copies an Authority domain payload into a private temporary
// file under MaxBytes, then validates the exact canonical bbolt image and the
// payload's applied sequence, identity, record count and object sizes.
func (p *SnapshotParticipant) inspectPayload(ctx context.Context, image authority.SnapshotDomain) (_ *participantSnapshotFile, err error) {
	if len(image.Payload) == 0 || int64(len(image.Payload)) > p.limits.MaxBytes {
		return nil, fmt.Errorf("%w: payload size %d", ErrSnapshotIntegrity, len(image.Payload))
	}
	stream, err := newParticipantSnapshotFile("compactfs-placement-restore-*", p.limits.MaxBytes)
	if err != nil {
		return nil, err
	}
	keep := false
	defer func() {
		if !keep {
			stream.discard()
		}
	}()
	if err = stream.writeAll(ctx, image.Payload); err != nil {
		return nil, err
	}
	if err = stream.close(); err != nil {
		return nil, err
	}
	if stream.size != int64(len(image.Payload)) {
		return nil, fmt.Errorf("%w: payload wrote %d bytes, expected %d", ErrSnapshotIntegrity, stream.size, len(image.Payload))
	}
	info, err := stream.inspect(ctx, p.limits)
	if err != nil {
		return nil, fmt.Errorf("%w: inspect payload: %w", ErrSnapshotIntegrity, err)
	}
	if info.Bytes != int64(len(image.Payload)) {
		return nil, fmt.Errorf("%w: payload inspected %d bytes, expected %d", ErrSnapshotIntegrity, info.Bytes, len(image.Payload))
	}
	if info.AppliedSequence != image.Applied {
		return nil, fmt.Errorf("%w: payload applied %d cut applied %d", ErrSnapshotCut, info.AppliedSequence, image.Applied)
	}
	if info.StorageIdentity != p.sourceIdentity {
		return nil, fmt.Errorf("%w: payload identity %q expected source %q", ErrSnapshotIdentity, info.StorageIdentity, p.sourceIdentity)
	}
	stream.info = info
	keep = true
	return stream, nil
}

type participantSnapshotFile struct {
	path               string
	file               *os.File
	limit              int64
	size               int64
	hash               hash.Hash
	info               SnapshotInfo
	logicalFingerprint string
}

func newParticipantSnapshotFile(pattern string, limit int64) (*participantSnapshotFile, error) {
	if limit <= 0 {
		return nil, errors.New("participant snapshot requires a positive byte limit")
	}
	file, err := os.CreateTemp("", pattern)
	if err != nil {
		return nil, err
	}
	path := file.Name()
	if err = file.Chmod(0600); err != nil {
		_ = file.Close()
		_ = os.Remove(path)
		return nil, err
	}
	return &participantSnapshotFile{path: path, file: file, limit: limit, hash: sha256.New()}, nil
}

func (f *participantSnapshotFile) Write(p []byte) (int, error) {
	if f.file == nil {
		return 0, os.ErrClosed
	}
	if int64(len(p)) > f.limit-f.size {
		return 0, errors.New("cluster index snapshot exceeds size limit")
	}
	n, err := f.file.Write(p)
	if n > 0 {
		_, _ = f.hash.Write(p[:n])
		f.size += int64(n)
	}
	return n, err
}

func (f *participantSnapshotFile) writeAll(ctx context.Context, payload []byte) error {
	for len(payload) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		chunk := payload
		if len(chunk) > 64<<10 {
			chunk = chunk[:64<<10]
		}
		n, err := f.Write(chunk)
		if err != nil {
			return err
		}
		if n != len(chunk) {
			return io.ErrShortWrite
		}
		payload = payload[n:]
	}
	return nil
}

func (f *participantSnapshotFile) close() error {
	if f.file == nil {
		return nil
	}
	err := f.file.Close()
	f.file = nil
	return err
}

func (f *participantSnapshotFile) discard() {
	_ = f.close()
	if f.path != "" {
		_ = os.Remove(f.path)
		f.path = ""
	}
}

func (f *participantSnapshotFile) inspect(ctx context.Context, limits SnapshotLimits) (SnapshotInfo, error) {
	info, fingerprint, err := inspectSnapshotWithFingerprint(ctx, f.path, limits, nil, true)
	if err == nil {
		f.logicalFingerprint = fingerprint
	}
	return info, err
}

func (f *participantSnapshotFile) digest() string {
	return hex.EncodeToString(f.hash.Sum(nil))
}
