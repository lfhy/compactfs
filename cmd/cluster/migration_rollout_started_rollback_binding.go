package clusterruntime

import (
	"fmt"
	"strings"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

// startedRollbackTargetBinding is the exact effective target and per-member
// directory set selected for one started-rollback action. A nil plan means the
// original three-member migrated target; a non-nil plan means the operator
// supplied a version-2 derived target which is revalidated against the
// immutable version-1 target and the byte-exact live membership plan on every
// load. The original target, receipt and rollout state are never rewritten.
type startedRollbackTargetBinding struct {
	Target       cm.HashiCorpTargetManifest
	Plan         *HashiCorpStartedRollbackPlan
	Destinations map[string]string
	Quarantines  map[string]string
	States       map[string]string
}

// startedRollbackTarget loads the immutable version-1 target and, when a
// started-rollback plan is configured, re-derives the effective target from
// the exact live membership plan. Any missing, unreadable, non-canonical or
// drifted plan fails closed before a target stop, control copy, quarantine or
// End can run.
func (r *MigrationRollout) startedRollbackTarget() (startedRollbackTargetBinding, error) {
	var binding startedRollbackTargetBinding
	if r == nil {
		return binding, fmt.Errorf("%w: started rollback rollout is nil", ErrMigrationRolloutState)
	}
	source, err := cm.LoadHashiCorpTargetManifest(r.cfg.HashiCorpTargetManifestPath)
	if err != nil {
		return binding, fmt.Errorf("%w: load immutable HashiCorp target for started rollback: %v", ErrMigrationRolloutState, err)
	}
	binding.Target = source
	binding.Destinations = cloneStringMap(r.cfg.HashiCorpAuthorityDestinationDirectories)
	binding.Quarantines = cloneStringMap(r.cfg.HashiCorpAuthorityQuarantineDirectories)
	binding.States = cloneStringMap(r.cfg.HashiCorpTargetStateDirectories)
	planPath := strings.TrimSpace(r.cfg.HashiCorpStartedRollbackPlanPath)
	membershipPath := strings.TrimSpace(r.cfg.HashiCorpMembershipPlanPath)
	if planPath == "" {
		if membershipPath != "" {
			return binding, fmt.Errorf("%w: HashiCorp membership plan is configured without a started rollback plan", ErrMigrationRolloutState)
		}
		return binding, nil
	}
	if membershipPath == "" {
		return binding, fmt.Errorf("%w: started rollback plan requires the live membership plan file", ErrMigrationRolloutState)
	}
	if source.FormatVersion != 1 {
		return binding, fmt.Errorf("%w: started rollback plan requires the immutable version 1 target", ErrMigrationRolloutState)
	}
	plan, err := hashicorpraft.LoadMembershipPlanFile(membershipPath)
	if err != nil {
		return binding, fmt.Errorf("%w: load live HashiCorp membership plan: %v", ErrMigrationRolloutState, err)
	}
	if plan == nil {
		return binding, fmt.Errorf("%w: live HashiCorp membership plan is missing", ErrMigrationRolloutState)
	}
	planFileSHA, err := HashiCorpMembershipPlanFileSHA256(membershipPath)
	if err != nil {
		return binding, err
	}
	value, err := LoadHashiCorpStartedRollbackPlan(planPath, source, *plan)
	if err != nil {
		return binding, err
	}
	if value.MembershipPlanSHA256 != planFileSHA {
		return binding, fmt.Errorf("%w: started rollback plan is bound to different live membership plan bytes", ErrMigrationRolloutState)
	}
	binding.Target = value.Target
	binding.Plan = &value
	binding.Destinations = cloneStringMap(value.DestinationDirectories)
	binding.Quarantines = cloneStringMap(value.QuarantineDirectories)
	binding.States = cloneStringMap(value.StateDirectories)
	return binding, nil
}

// startedRollbackTargetManifest is the convenience form used by evidence
// validators that only need the effective target.
func (r *MigrationRollout) startedRollbackTargetManifest() (cm.HashiCorpTargetManifest, error) {
	binding, err := r.startedRollbackTarget()
	if err != nil {
		return cm.HashiCorpTargetManifest{}, err
	}
	return binding.Target, nil
}
