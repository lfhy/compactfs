package authority

import (
	"context"
	"errors"
	"fmt"

	"github.com/lfhy/compactfs/utils/raft"
)

const relocatableReleaseCapabilityName = "compactfs.writerlease.relocatable-release"

// weightedRelocatableReleaseCapability is the journal capability a voter must
// advertise before a weighted leader may emit writerlease journal event v3 in a
// fused publish range. Older binaries reject the event at apply time, so a
// majority is not enough: every voter has to understand it before any proposal.
var weightedRelocatableReleaseCapability = raft.Capability{Name: relocatableReleaseCapabilityName, Version: 1}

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
	if err := r.engine.AllVoterRequiredCapabilitiesBarrier(call, status.Term, []raft.Capability{weightedRelocatableReleaseCapability}); err != nil {
		return errors.Join(ErrNotReady, fmt.Errorf("weighted relocatable-release capability gate: %w", err))
	}
	return nil
}
