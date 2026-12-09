package authority

import (
	"context"
	"errors"
	"fmt"

	"github.com/lfhy/compactfs/utils/raft"
)

const relocatableReleaseCapabilityName = "compactfs.writerlease.relocatable-release"
const relocatableReleaseBatchCapabilityName = "compactfs.writerlease.relocatable-release-batch"

// weightedRelocatableReleaseCapability is the journal capability a voter must
// advertise before a weighted leader may emit writerlease journal event v3 in a
// fused publish range. Older binaries reject the event at apply time, so a
// majority is not enough: every voter has to understand it before any proposal.
var weightedRelocatableReleaseCapability = raft.Capability{Name: relocatableReleaseCapabilityName, Version: 1}

// weightedRelocatableReleaseBatchCapability advertises journal event v4, which
// removes a bounded exact lease set in one command. It is separate from v3 so
// a mixed-version cluster can still use per-lease v3 releases, while the batch
// path requires every voter to advertise both versions.
var weightedRelocatableReleaseBatchCapability = raft.Capability{Name: relocatableReleaseBatchCapabilityName, Version: 1}

// RelocatableReleaseReady reports whether the current weighted leader term may
// emit relocatable writerlease releases. The all-voter capability barrier is
// positive-cached per term/activation: capabilities cannot regress inside one
// term, and re-probing every publish would add one authenticated RPC per voter
// to the write path. A failed probe is retried on the next call so a rolling
// upgrade becomes eligible without restarting the leader.
//
// HashiCorp, paired and non-serving states return false. This method grants no
// lease or write authority; it only answers a protocol-version question.
func (a *Authority) RelocatableReleaseReady(ctx context.Context) bool {
	if a == nil || !a.cfg.Weighted {
		return false
	}
	status := a.Status()
	if status.Role != Leader || !status.Ready || !status.Active || status.Pending ||
		status.Last != status.Committed || status.Applied != status.Committed {
		return false
	}
	a.releaseProbeMu.Lock()
	cached := a.releaseProbeOK && a.releaseProbeTerm == status.Term && a.releaseProbeActivation == status.Activation
	a.releaseProbeMu.Unlock()
	if cached {
		return true
	}
	if err := a.relocatableReleaseBarrier(ctx, status); err != nil {
		return false
	}
	a.releaseProbeMu.Lock()
	a.releaseProbeTerm, a.releaseProbeActivation, a.releaseProbeOK = status.Term, status.Activation, true
	a.releaseProbeMu.Unlock()
	return true
}

func (a *Authority) relocatableReleaseBarrier(ctx context.Context, status Status) error {
	return a.relocatableReleaseCapabilityBarrier(ctx, status, []raft.Capability{weightedRelocatableReleaseCapability})
}

// RelocatableReleaseBatchReady reports whether the current weighted leader term
// may emit one writerlease v4 batch release. It requires every voter to
// advertise both v3 and v4 because a v4 payload is one command containing many
// exact leases: an old voter that only understands v3 cannot decode it, and a
// quorum-only decision would leave the command Pending forever.
func (a *Authority) RelocatableReleaseBatchReady(ctx context.Context) bool {
	if a == nil || !a.cfg.Weighted {
		return false
	}
	status := a.Status()
	if status.Role != Leader || !status.Ready || !status.Active || status.Pending ||
		status.Last != status.Committed || status.Applied != status.Committed {
		return false
	}
	a.releaseBatchProbeMu.Lock()
	cached := a.releaseBatchProbeOK && a.releaseBatchProbeTerm == status.Term && a.releaseBatchProbeActivation == status.Activation
	a.releaseBatchProbeMu.Unlock()
	if cached {
		return true
	}
	if err := a.relocatableReleaseCapabilityBarrier(ctx, status, []raft.Capability{weightedRelocatableReleaseCapability, weightedRelocatableReleaseBatchCapability}); err != nil {
		return false
	}
	a.releaseBatchProbeMu.Lock()
	a.releaseBatchProbeTerm, a.releaseBatchProbeActivation, a.releaseBatchProbeOK = status.Term, status.Activation, true
	a.releaseBatchProbeMu.Unlock()
	return true
}

func (a *Authority) relocatableReleaseCapabilityBarrier(ctx context.Context, status Status, capabilities []raft.Capability) error {
	if status.Role != Leader || !status.Ready || !status.Active || status.Pending ||
		status.Last != status.Committed || status.Applied != status.Committed {
		return ErrNotReady
	}
	r, err := a.weightedRuntime()
	if err != nil {
		return err
	}
	call, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
	defer stop()
	if err := r.engine.AllVoterRequiredCapabilitiesBarrier(call, status.Term, capabilities); err != nil {
		return errors.Join(ErrNotReady, fmt.Errorf("weighted relocatable-release capability gate: %w", err))
	}
	return nil
}
