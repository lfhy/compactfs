package clusterauth

import (
	"context"
	"errors"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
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
