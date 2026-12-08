package clusterruntime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// HashiCorpStartedRollbackQuarantineSet binds one durable rollback inventory
// and the explicit opened-root destination/quarantine maps to the executor's
// per-member quarantine callback. The Authority helper validates the complete
// member set before each retry and resumes already-renamed roots; a callback
// may therefore move all roots on its first invocation while executor
// checkpoints still record each proof member independently.
type HashiCorpStartedRollbackQuarantineSet struct {
	target                   cm.HashiCorpTargetManifest
	authority                cm.AuthorityMigrationManifest
	authoritySourceDirectory string
	targetManifestPath       string
	inventoryPath            string
	inventorySHA256          string
	destinations             map[string]string
	quarantines              map[string]string
	targetStateDirs          map[string]string
	memberIDs                map[string]struct{}
}

// NewHashiCorpStartedRollbackQuarantineSet loads and binds the immutable
// manifest/inventory identity from a rollout. It requires the opened-runtime
// per-member maps already present in the rollout configuration and does not
// infer a quarantine path from a target state directory.
func NewHashiCorpStartedRollbackQuarantineSet(rollout *MigrationRollout) (*HashiCorpStartedRollbackQuarantineSet, error) {
	if rollout == nil {
		return nil, fmt.Errorf("%w: quarantine rollout is nil", ErrMigrationRolloutState)
	}
	if err := rollout.validateManagedPaths(); err != nil {
		return nil, err
	}
	if rollout.cfg.Destination.Engine != cm.EngineHashiCorpRaft {
		return nil, fmt.Errorf("%w: quarantine requires HashiCorp destination", ErrMigrationRolloutState)
	}
	if strings.TrimSpace(rollout.cfg.HashiCorpTargetRollbackInventoryPath) == "" {
		return nil, fmt.Errorf("%w: durable HashiCorp rollback inventory path is required", ErrMigrationRolloutState)
	}
	target, err := cm.LoadHashiCorpTargetManifest(rollout.cfg.HashiCorpTargetManifestPath)
	if err != nil {
		return nil, fmt.Errorf("%w: load HashiCorp quarantine target: %v", ErrMigrationRolloutProof, err)
	}
	authority, err := cm.ValidateAuthorityMigrationSource(rollout.cfg.AuthoritySourceDirectory, cm.EngineHashiCorpRaft)
	if err != nil {
		return nil, fmt.Errorf("%w: load HashiCorp quarantine authority manifest: %v", ErrMigrationRolloutProof, err)
	}
	// A rollback inventory exists only after an opened-root rollback moved its
	// roots. When a caller supplies the retained target proof's observed
	// post-stop digest through StartedRollbackTargetInventoryContext, the
	// inventory file is not required and must not be fabricated. A present file
	// is still validated eagerly so corruption fails before any move.
	inventorySHA256 := ""
	if _, statErr := os.Lstat(rollout.cfg.HashiCorpTargetRollbackInventoryPath); statErr == nil {
		inventory, loadErr := cm.LoadHashiCorpTargetStateInventory(rollout.cfg.HashiCorpTargetRollbackInventoryPath, target)
		if loadErr != nil {
			return nil, fmt.Errorf("%w: load HashiCorp rollback inventory: %v", ErrMigrationRolloutProof, loadErr)
		}
		inventorySHA256, loadErr = cm.HashiCorpTargetStateInventorySHA256(target, inventory)
		if loadErr != nil {
			return nil, fmt.Errorf("%w: hash HashiCorp rollback inventory: %v", ErrMigrationRolloutProof, loadErr)
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return nil, fmt.Errorf("%w: inspect HashiCorp rollback inventory: %v", ErrMigrationRolloutProof, statErr)
	}
	memberIDs := make(map[string]struct{}, len(target.Members))
	for _, member := range target.Members {
		memberIDs[member.NodeID] = struct{}{}
	}
	for name, paths := range map[string]map[string]string{
		"destination": rollout.cfg.HashiCorpAuthorityDestinationDirectories,
		"quarantine":  rollout.cfg.HashiCorpAuthorityQuarantineDirectories,
		"state":       rollout.cfg.HashiCorpTargetStateDirectories,
	} {
		if err := validateHashiCorpQuarantineMemberMap(name, paths, memberIDs); err != nil {
			return nil, err
		}
	}
	return &HashiCorpStartedRollbackQuarantineSet{
		target: target, authority: authority,
		authoritySourceDirectory: rollout.cfg.AuthoritySourceDirectory,
		targetManifestPath:       rollout.cfg.HashiCorpTargetManifestPath,
		inventoryPath:            rollout.cfg.HashiCorpTargetRollbackInventoryPath,
		inventorySHA256:          inventorySHA256,
		destinations:             cloneStringMap(rollout.cfg.HashiCorpAuthorityDestinationDirectories),
		quarantines:              cloneStringMap(rollout.cfg.HashiCorpAuthorityQuarantineDirectories),
		targetStateDirs:          cloneStringMap(rollout.cfg.HashiCorpTargetStateDirectories), memberIDs: memberIDs,
	}, nil
}

// MemberCallback adapts the set to StartedRollbackExecutor.QuarantineMember.
func (q *HashiCorpStartedRollbackQuarantineSet) MemberCallback() func(context.Context, MigrationStartedRollbackMemberProof) error {
	return q.Member
}

// MembersCallback adapts the complete pending set to the executor's batch
// quarantine boundary. The executor records every member only after this
// callback returns, so a partial rename remains retryable.
func (q *HashiCorpStartedRollbackQuarantineSet) MembersCallback() func(context.Context, []MigrationStartedRollbackMemberProof) error {
	return q.Members
}

// Member validates one exact target proof member, reloads the durable
// inventory, and invokes the existing all-member opened-root quarantine
// helper. The helper's preflight and idempotent partial rename rules are run
// for every retry; End remains owned by StartedRollbackExecutor.
func (q *HashiCorpStartedRollbackQuarantineSet) Member(ctx context.Context, member MigrationStartedRollbackMemberProof) error {
	return q.Members(ctx, []MigrationStartedRollbackMemberProof{member})
}

// Members validates the pending proof set, reloads the durable manifests and
// inventory once, then invokes the all-member quarantine helper once. Each
// executor retry calls this again, so identity and inventory drift are never
// hidden by an attempt-local cache.
func (q *HashiCorpStartedRollbackQuarantineSet) Members(ctx context.Context, members []MigrationStartedRollbackMemberProof) error {
	if ctx == nil {
		return fmt.Errorf("%w: quarantine context is nil", ErrMigrationRolloutState)
	}
	if q == nil {
		return fmt.Errorf("%w: quarantine set is nil", ErrMigrationRolloutState)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(members) == 0 {
		return fmt.Errorf("%w: quarantine member set is empty", ErrMigrationRolloutProof)
	}
	seen := make(map[string]struct{}, len(members))
	for _, member := range members {
		if _, ok := q.memberIDs[member.MemberID]; !ok {
			return fmt.Errorf("%w: quarantine member %q is not in target manifest", ErrMigrationRolloutProof, member.MemberID)
		}
		if _, ok := seen[member.MemberID]; ok {
			return fmt.Errorf("%w: quarantine member %q is duplicated", ErrMigrationRolloutProof, member.MemberID)
		}
		seen[member.MemberID] = struct{}{}
		if !member.Stopped || member.AcceptedWrites != 0 || member.Serving {
			return fmt.Errorf("%w: quarantine member %q lacks stopped zero-write non-serving proof", ErrMigrationRolloutProof, member.MemberID)
		}
	}
	target, err := cm.LoadHashiCorpTargetManifest(q.targetManifestPath)
	if err != nil || target.MigrationID != q.target.MigrationID || target.TargetDigest != q.target.TargetDigest || !reflect.DeepEqual(target.Members, q.target.Members) {
		return fmt.Errorf("%w: HashiCorp quarantine target manifest changed", ErrMigrationRolloutProof)
	}
	authority, err := cm.ValidateAuthorityMigrationSource(q.authoritySourceDirectory, cm.EngineHashiCorpRaft)
	if err != nil || authority.MigrationID != q.authority.MigrationID || authority.Source != q.authority.Source || authority.Destination != q.authority.Destination {
		return fmt.Errorf("%w: HashiCorp quarantine authority manifest changed", ErrMigrationRolloutProof)
	}
	var inventory cm.HashiCorpTargetStateInventory
	if digest, ok := StartedRollbackTargetInventoryDigest(ctx); ok {
		// Proof-bound mode: re-inspect the exact stopped roots and require the
		// aggregate the retained target proof published. A pre-stop checkpoint
		// cannot predict the stopped Raft bytes, so the proof digest is the
		// only valid expectation on this path.
		inventory, err = cm.InspectHashiCorpAuthorityRuntimeRootSetForRollback(q.authoritySourceDirectory, target, authority, q.destinations, q.quarantines, q.targetStateDirs, time.Now().UTC())
		if err != nil {
			return fmt.Errorf("%w: inspect HashiCorp quarantine roots: %v", ErrMigrationRolloutProof, err)
		}
		inventorySHA256, herr := cm.HashiCorpTargetStateInventorySHA256(target, inventory)
		if herr != nil || inventorySHA256 != digest {
			return fmt.Errorf("%w: HashiCorp quarantine roots differ from the proved post-stop inventory", ErrMigrationRolloutProof)
		}
	} else {
		inventory, err = cm.LoadHashiCorpTargetStateInventory(q.inventoryPath, target)
		if err != nil {
			return fmt.Errorf("%w: reload HashiCorp rollback inventory: %v", ErrMigrationRolloutProof, err)
		}
		inventorySHA256, herr := cm.HashiCorpTargetStateInventorySHA256(target, inventory)
		if herr != nil || inventorySHA256 != q.inventorySHA256 {
			return fmt.Errorf("%w: HashiCorp rollback inventory changed", ErrMigrationRolloutProof)
		}
	}
	if err := cm.RollbackHashiCorpAuthorityRuntimeRootSetToQuarantines(q.authoritySourceDirectory, target, authority, inventory, q.destinations, q.quarantines, q.targetStateDirs); err != nil {
		return fmt.Errorf("%w: quarantine HashiCorp runtime roots: %v", ErrMigrationRolloutProof, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return nil
}

func cloneStringMap(source map[string]string) map[string]string {
	copy := make(map[string]string, len(source))
	for key, value := range source {
		copy[key] = value
	}
	return copy
}

func validateHashiCorpQuarantineMemberMap(name string, paths map[string]string, memberIDs map[string]struct{}) error {
	if len(paths) == 0 {
		return fmt.Errorf("%w: explicit HashiCorp %s map is required", ErrMigrationRolloutProof, name)
	}
	if len(paths) != len(memberIDs) {
		return fmt.Errorf("%w: HashiCorp %s map must match target members", ErrMigrationRolloutProof, name)
	}
	for memberID := range memberIDs {
		if _, ok := paths[memberID]; !ok {
			return fmt.Errorf("%w: HashiCorp %s map is missing target member %q", ErrMigrationRolloutProof, name, memberID)
		}
	}
	return nil
}
