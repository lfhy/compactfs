package authority

import (
	"context"
	"fmt"
	"time"
)

// CaptureWeightedSourceMembershipEvidence observes the fixed weighted-Raft
// members after the same fresh quorum/read barrier used by ViewBarrier. The
// caller owns the surrounding migration quiesce and must install the matching
// MigrationFence before releasing it; this method does not make the two
// operations one atomic transaction and does not publish a sidecar.
func (a *Authority) CaptureWeightedSourceMembershipEvidence(ctx context.Context, manifest AuthorityMigrationManifest, fenceID string, now time.Time) (WeightedSourceMembershipEvidence, error) {
	var evidence WeightedSourceMembershipEvidence
	if err := manifest.validate(); err != nil {
		return evidence, err
	}
	if manifest.Source.Engine != EngineWeightedRaft {
		return evidence, fmt.Errorf("%w: source membership capture requires weighted Raft", ErrMigrationMismatch)
	}
	if !migrationIDPattern.MatchString(fenceID) {
		return evidence, fmt.Errorf("%w: invalid source fence id", ErrMigrationMismatch)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	err := a.weightedView(ctx, func(status Status) error {
		if status.ClusterID != manifest.Source.ClusterID || status.NodeID != manifest.Source.NodeID ||
			status.Incarnation != manifest.Source.Incarnation || status.Epoch != manifest.Source.Epoch ||
			status.Last != manifest.Source.Last || status.Committed != manifest.Source.Committed ||
			status.Applied != manifest.Source.Applied || status.HeadHash != manifest.Source.HeadHash ||
			status.Pending || status.Last != status.Applied {
			return fmt.Errorf("%w: live weighted cut differs from Authority migration source", ErrMigrationMismatch)
		}
		r, err := a.weightedRuntime()
		if err != nil {
			return err
		}
		runtimeStatus := r.engine.Status()
		if runtimeStatus.ConfigHash == "" {
			return fmt.Errorf("%w: weighted runtime has no durable configuration hash", ErrMigrationMismatch)
		}
		members := r.engine.Members()
		evidence = WeightedSourceMembershipEvidence{
			Format: weightedSourceMembershipEvidenceFormat, FormatVersion: weightedSourceMembershipEvidenceVersion,
			MigrationID: manifest.MigrationID, SourceDigest: manifest.SourceDigest, SourceFenceID: fenceID,
			ClusterID: manifest.Source.ClusterID, NodeID: manifest.Source.NodeID,
			ConfigHash: runtimeStatus.ConfigHash, Members: members, CreatedAt: now.Format(time.RFC3339),
		}
		return ValidateWeightedSourceMembershipEvidence(manifest, evidence)
	})
	if err != nil {
		return WeightedSourceMembershipEvidence{}, err
	}
	return evidence, nil
}
