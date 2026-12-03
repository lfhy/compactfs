package clusterruntime

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
)

// rollbackOpenedFreshHashiCorpRootsForState owns only the completed, opened
// fresh-root lane. Legacy detached state and unopened initializing seeds keep
// their existing rollback path. A partially opened seed without a completed
// inventory is unsupported and refuses before moving any nested state.
func (r *MigrationRollout) rollbackOpenedFreshHashiCorpRootsForState(state migrationRolloutState, proof MigrationRollbackProof, authorityManifest clusterauthority.AuthorityMigrationManifest) (bool, error) {
	if !r.hashiCorpFreshAuthorityRootSetConfigured() {
		return false, nil
	}
	if _, err := os.Lstat(r.cfg.HashiCorpTargetInventoryPath); errors.Is(err, os.ErrNotExist) {
		for _, directories := range []map[string]string{r.cfg.HashiCorpAuthorityDestinationDirectories, r.cfg.HashiCorpAuthorityQuarantineDirectories} {
			for _, root := range directories {
				for _, name := range []string{"authority.db", "authority-engine.json"} {
					if _, err := os.Lstat(filepath.Join(root, name)); err == nil {
						return true, fmt.Errorf("%w: opened first-start rollback requires a completed target inventory; initializing opened roots remain unsupported", ErrMigrationRolloutState)
					} else if !errors.Is(err, os.ErrNotExist) {
						return true, err
					}
				}
			}
		}
		return false, nil
	} else if err != nil {
		return true, err
	}
	if !state.StartAttempted || (state.RollbackOriginPhase != migrationRolloutPhaseStart && state.RollbackOriginPhase != migrationRolloutPhaseTarget) {
		return true, fmt.Errorf("%w: completed fresh-root rollback requires a recorded target start attempt", ErrMigrationRolloutState)
	}
	target, err := r.loadHashiCorpTargetManifest(authorityManifest)
	if err != nil {
		return true, err
	}
	destinations, err := r.hashiCorpAuthorityDestinationDirectories(target)
	if err != nil {
		return true, err
	}
	quarantines, err := r.hashiCorpAuthorityQuarantineDirectories(target, destinations)
	if err != nil {
		return true, err
	}
	original, err := clusterauthority.LoadHashiCorpTargetStateInventory(r.cfg.HashiCorpTargetInventoryPath, target)
	if err != nil {
		return true, err
	}
	created, err := time.Parse(time.RFC3339, original.CreatedAt)
	if err != nil {
		return true, err
	}
	current, err := clusterauthority.InspectHashiCorpAuthorityRuntimeRootSetForRollback(r.cfg.AuthoritySourceDirectory,
		target, authorityManifest, destinations, quarantines, r.cfg.HashiCorpTargetStateDirectories, created)
	if err != nil {
		return true, fmt.Errorf("%w: inspect completed opened Authority roots for rollback: %v", ErrMigrationRolloutProof, err)
	}
	currentDigest, err := clusterauthority.HashiCorpTargetStateInventorySHA256(target, current)
	if err != nil {
		return true, err
	}
	originalMembers, _ := json.Marshal(original.Members)
	currentMembers, _ := json.Marshal(current.Members)
	switch proof.FormatVersion {
	case migrationRollbackProofVersionV2:
		if !bytes.Equal(originalMembers, currentMembers) {
			return true, fmt.Errorf("%w: rollback proof v2 cannot bind changed HashiCorp target inventory", ErrMigrationRolloutProof)
		}
	case migrationRollbackProofVersion, migrationScopedProofVersion:
		if proof.TargetStateInventorySHA256 != currentDigest {
			return true, fmt.Errorf("%w: post-run HashiCorp target inventory digest does not match rollback proof", ErrMigrationRolloutProof)
		}
	default:
		return true, fmt.Errorf("%w: unsupported rollback proof version %d", ErrMigrationRolloutProof, proof.FormatVersion)
	}
	rollbackInventory := current
	if _, err := os.Lstat(r.cfg.HashiCorpTargetRollbackInventoryPath); err == nil {
		rollbackInventory, err = clusterauthority.LoadHashiCorpTargetStateInventory(r.cfg.HashiCorpTargetRollbackInventoryPath, target)
		if err != nil {
			return true, err
		}
		persistedMembers, _ := json.Marshal(rollbackInventory.Members)
		if !bytes.Equal(persistedMembers, currentMembers) {
			return true, fmt.Errorf("%w: persisted opened Authority rollback inventory differs from current member state", ErrMigrationRolloutProof)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return true, err
	} else if err := clusterauthority.PublishHashiCorpTargetStateInventory(r.cfg.HashiCorpTargetRollbackInventoryPath, target, current); err != nil {
		return true, err
	}
	if err := clusterauthority.RollbackHashiCorpAuthorityRuntimeRootSetToQuarantines(r.cfg.AuthoritySourceDirectory,
		target, authorityManifest, rollbackInventory, destinations, quarantines, r.cfg.HashiCorpTargetStateDirectories); err != nil {
		return true, fmt.Errorf("%w: quarantine completed opened Authority roots: %v", ErrMigrationRollout, err)
	}
	return true, nil
}
