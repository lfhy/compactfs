package auth

import (
	"context"
	"errors"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/authority"
	bolt "go.etcd.io/bbolt"
)

// CheckpointInfo describes secret-bearing offline replica material without
// exposing stored SKs. Digest is only for authenticated replica comparisons.
type CheckpointInfo struct {
	Sequence uint64
	Digest   string
}

// InspectCheckpoint validates a stopped database without creating, seeding or
// changing it. It requires the exact signing generation; ordinary NewServer
// intentionally permits explicit generation advancement and is not an inspector.
func InspectCheckpoint(ctx context.Context, path string, identity cluster.Config) (CheckpointInfo, error) {
	if err := ctx.Err(); err != nil {
		return CheckpointInfo{}, err
	}
	if err := identity.Validate(); err != nil {
		return CheckpointInfo{}, err
	}
	if identity.Role != "auth" || identity.NodeID != NodeID {
		return CheckpointInfo{}, errors.New("Auth identity required for checkpoint inspection")
	}
	if err := rejectSymlinks(path); err != nil {
		return CheckpointInfo{}, err
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true, Timeout: 100 * time.Millisecond})
	if err != nil {
		return CheckpointInfo{}, err
	}
	defer db.Close()
	var snapshot *stateSnapshot
	err = db.View(func(tx *bolt.Tx) error {
		var readErr error
		snapshot, readErr = readSnapshot(tx)
		return readErr
	})
	if err != nil {
		return CheckpointInfo{}, err
	}
	generation := snapshot.header.Generation
	if generation.ClusterID != identity.ClusterID || snapshot.header.MetaNodeID != identity.MetaNodeID || generation.Epoch != identity.AuthEpoch || generation.Incarnation != identity.Incarnation {
		return CheckpointInfo{}, errors.New("Auth checkpoint signing generation differs from identity")
	}
	digest, err := (&Server{db: db}).ReplicationDigest(ctx)
	return CheckpointInfo{Sequence: snapshot.sequence, Digest: digest}, err
}

// ValidateCheckpointAgainstStoppedSource compares a newly materialized
// checkpoint with the exact stopped source database selected by an
// authenticated source capture. Both files are read-only; the caller remains
// responsible for proving the source process was fenced and waited to exit.
// A source database that advanced after capture, a replaced checkpoint, or a
// mismatched signing generation is rejected before any target consumer uses
// the artifact.
func ValidateCheckpointAgainstStoppedSource(ctx context.Context, checkpointPath, sourcePath string, capture authority.MigrationSourceCapture, identity cluster.Config) (CheckpointInfo, error) {
	if ctx == nil {
		return CheckpointInfo{}, errors.New("Auth checkpoint context required")
	}
	if err := ctx.Err(); err != nil {
		return CheckpointInfo{}, err
	}
	if checkpointPath == "" || sourcePath == "" {
		return CheckpointInfo{}, errors.New("Auth source and checkpoint paths required")
	}
	if capture.AuthorityService != "auth" {
		return CheckpointInfo{}, errors.New("Auth source capture required")
	}
	if _, err := authority.MarshalMigrationSourceCapture(capture); err != nil {
		return CheckpointInfo{}, err
	}
	sequence, ok := capture.Live.DomainApplied["auth"]
	if !ok || sequence == 0 || capture.Authority.Source.Applied != sequence || capture.Authority.Source.Committed != sequence || capture.Authority.Source.Last != sequence {
		return CheckpointInfo{}, errors.New("Auth source capture has no stable Auth native cut")
	}
	if capture.Authority.Source.ClusterID != identity.ClusterID || capture.Authority.Source.NodeID != identity.NodeID || capture.Authority.Source.Incarnation != identity.Incarnation || capture.Authority.Source.Epoch != identity.AuthEpoch {
		return CheckpointInfo{}, errors.New("Auth source capture signing generation differs from identity")
	}
	source, err := InspectCheckpoint(ctx, sourcePath, identity)
	if err != nil {
		return CheckpointInfo{}, err
	}
	checkpoint, err := InspectCheckpoint(ctx, checkpointPath, identity)
	if err != nil {
		return CheckpointInfo{}, err
	}
	if source.Sequence != sequence || checkpoint.Sequence != sequence || source != checkpoint {
		return CheckpointInfo{}, errors.New("Auth source and checkpoint differ from the captured native cut")
	}
	return checkpoint, ctx.Err()
}
