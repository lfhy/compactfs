package replica

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/meta"
)

// verifyStartupSnapshotReplay runs with snapshotMu held. Its only production
// caller first obtains the image-bound proof from Authority's startup-only
// context capability. A caller-supplied cut or payload is never that capability.
// The active engine is only read: the original snapshot and each independently
// verified committed domain entry are applied to an owned private engine, then
// its complete logical contents are compared to the current native database.
func (e *Engine) verifyStartupSnapshotReplay(ctx context.Context, image clustermeta.SnapshotDomain, applied uint64, proof clustermeta.SnapshotStartupReplayProof) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := e.validateSnapshotDomain(image); err != nil {
		return err
	}
	if proof.Version != 1 || applied <= image.Applied || proof.Applied != applied || len(proof.Entries) == 0 {
		return fmt.Errorf("%w: startup replay cut %d does not cover native %d after snapshot %d", errNamespaceSnapshot, proof.Applied, applied, image.Applied)
	}
	previous := image.Applied
	for _, entry := range proof.Entries {
		if entry.Domain != e.domain || entry.Decision != "commit" || entry.Sequence <= previous || entry.Sequence > applied {
			return fmt.Errorf("%w: invalid startup replay entry at sequence %d", errNamespaceSnapshot, entry.Sequence)
		}
		previous = entry.Sequence
	}
	if previous != applied {
		return fmt.Errorf("%w: startup replay ends at %d, native is %d", errNamespaceSnapshot, previous, applied)
	}
	return e.compareSnapshotReplay(ctx, image, applied, proof.Entries)
}

// compareSnapshotReplay only reads the active engine. The caller holds
// snapshotMu and has validated either Authority's startup proof or its online
// verification range. It does not create or advance a recovery receipt.
func (e *Engine) compareSnapshotReplay(ctx context.Context, image clustermeta.SnapshotDomain, applied uint64, entries []clustermeta.Entry) (err error) {
	before, err := meta.ReadReplicatedSequence(ctx, e.base, e.domain)
	if err != nil {
		return err
	}
	if before != applied {
		return fmt.Errorf("%w: native watermark changed from %d to %d before startup verification", errNamespaceSnapshot, applied, before)
	}
	root, err := os.MkdirTemp("", ".compactfs-namespace-replay-*")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(root)) }()
	options := meta.Options{Path: filepath.Join(root, "database"), Engine: meta.EngineBolt, SyncPolicy: meta.SyncAlways}
	digest := sha256.Sum256(image.Payload)
	if _, err := meta.InstallFreshNamespace(ctx, bytes.NewReader(image.Payload), options, meta.NamespaceExpectation{
		Domain: image.Domain, AppliedSequence: image.Applied,
		Bytes: int64(len(image.Payload)), SHA256: hex.EncodeToString(digest[:]),
	}, meta.NamespaceLimits{MaxBytes: clustermeta.MaxSnapshotBytes}); err != nil {
		return fmt.Errorf("verify namespace startup base: %w", err)
	}
	scratch, err := meta.Open(options)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, scratch.Close()) }()
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Call the original native decoder/Apply/Sync without entering this
		// Engine's snapshotMu again or touching its registered Authority.
		if err := meta.ApplyReplication(ctx, scratch, e.domain, entry.Sequence, entry.Payload); err != nil {
			return fmt.Errorf("verify namespace startup sequence %d: %w", entry.Sequence, err)
		}
	}
	scratchApplied, err := meta.ReadReplicatedSequence(ctx, scratch, e.domain)
	if err != nil {
		return err
	}
	if scratchApplied != applied {
		return fmt.Errorf("%w: reconstructed watermark %d differs from native %d", errNamespaceSnapshot, scratchApplied, applied)
	}
	// The temporary Engine borrows scratch only to use the same bounded full
	// bucket/key/value fingerprint as the ordinary exact-cut Restore path.
	reconstructed, err := (&Engine{base: scratch}).currentSnapshotFingerprint(ctx)
	if err != nil {
		return err
	}
	current, err := e.currentSnapshotFingerprint(ctx)
	if err != nil {
		return err
	}
	if reconstructed != current {
		return fmt.Errorf("%w: startup reconstructed records=%d bytes=%d sha256=%x; current records=%d bytes=%d sha256=%x", errNamespaceSnapshot,
			reconstructed.Records, reconstructed.DataBytes, reconstructed.SHA256, current.Records, current.DataBytes, current.SHA256)
	}
	after, err := meta.ReadReplicatedSequence(ctx, e.base, e.domain)
	if err != nil {
		return err
	}
	if after != applied {
		return fmt.Errorf("%w: native watermark changed from %d to %d during startup verification", errNamespaceSnapshot, applied, after)
	}
	return ctx.Err()
}
