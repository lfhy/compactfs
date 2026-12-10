package authority

import (
	"context"
	"errors"
	"fmt"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raft"
)

const servingDrainV2CapabilityName = "compactfs.authority.serving-drain-v2"

// Serving-drain v2 introduced preserving records and the content-digest
// history needed to replay begin/end pairs safely. Older voters can decode the
// old command but cannot consume a v2 drain consistently, so a new begin or a
// clear of an active v2 record requires every voter to advertise the contract.
// This capability is intentionally separate from the migration-fence set: a
// drain can be used without enabling a migration.
var weightedServingDrainV2Capability = raft.Capability{Name: servingDrainV2CapabilityName, Version: 1}

var hashicorpServingDrainV2Capability = hashicorpraft.Capability{Name: servingDrainV2CapabilityName, Version: 1}

// servingDrainV2CapabilityBarrier rejects a mixed-version voter set before any
// v2 control command is proposed. The caller has already verified the exact
// leader/term and applied cut; this method only checks the protocol capability
// and grants no serving or migration authority.
func (a *Authority) servingDrainV2CapabilityBarrier(ctx context.Context, status Status) error {
	call, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
	defer stop()
	if a.cfg.Weighted {
		r, err := a.weightedRuntime()
		if err != nil {
			return err
		}
		if err := r.engine.AllVoterRequiredCapabilitiesBarrier(call, status.Term, []raft.Capability{weightedServingDrainV2Capability}); err != nil {
			return errors.Join(ErrNotReady, fmt.Errorf("weighted serving-drain-v2 capability gate: %w", err))
		}
		return nil
	}
	if a.cfg.Hashicorp != nil {
		r, err := a.hashicorpRuntime()
		if err != nil {
			return err
		}
		if err := r.node.AllVoterRequiredCapabilitiesBarrier(call, status.Term, []hashicorpraft.Capability{hashicorpServingDrainV2Capability}); err != nil {
			return errors.Join(ErrNotReady, fmt.Errorf("HashiCorp serving-drain-v2 capability gate: %w", err))
		}
		return nil
	}
	return ErrNotReady
}
