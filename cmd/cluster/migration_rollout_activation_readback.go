package clusterruntime

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func migrationActivationReadbackPath(proofPath string) string {
	return filepath.Join(filepath.Dir(proofPath), "activation-readback.json")
}

func (r *MigrationRollout) readInitializationTransitionStatusSet(ctx context.Context, target cm.HashiCorpTargetManifest) (map[string]cm.Status, error) {
	c := r.cfg.HashiCorpInitializationTransition
	hintCtx, cancel := context.WithTimeout(ctx, r.cfg.OperationTimeout)
	defer cancel()
	type result struct {
		member cm.HashiCorpTargetMember
		status cm.Status
		err    error
	}
	results := make(chan result, len(target.Members))
	for _, member := range target.Members {
		var endpoint string
		var err error
		if r.cfg.AuthorityService == "auth" {
			endpoint, err = AuthControlEndpoint(c.Endpoints[member.NodeID])
		} else {
			endpoint, err = ControlEndpoint(c.Endpoints[member.NodeID])
		}
		if err != nil {
			return nil, err
		}
		go func(member cm.HashiCorpTargetMember, endpoint string) {
			status, err := initializationTransitionStatusRPC(hintCtx, endpoint, c.RPC)
			results <- result{member: member, status: status, err: err}
		}(member, endpoint)
	}
	statuses := make(map[string]cm.Status, len(target.Members))
	var failures []error
	for range target.Members {
		result := <-results
		if result.err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", result.member.NodeID, result.err))
			continue
		}
		if err := validateInitializationTransitionLeaderStatus(result.status, target, result.member); err != nil {
			return nil, err
		}
		statuses[result.member.NodeID] = result.status
	}
	if len(statuses) != len(target.Members) {
		return nil, errors.Join(append([]error{fmt.Errorf("%w: incomplete initialization status readback", ErrMigrationRolloutProof)}, failures...)...)
	}
	return statuses, nil
}

func (r *MigrationRollout) buildActivationReadbackEvidence(ctx context.Context, state migrationRolloutState, chain migrationInitializationTransitionChain) (cm.HashiCorpActivationReadbackEvidence, error) {
	var zero cm.HashiCorpActivationReadbackEvidence
	if len(chain.ProofRaw) == 0 || len(chain.Intent.Artifacts.CompletedInventory) == 0 {
		return zero, ErrMigrationRolloutState
	}
	proofSHA := migrationTransitionSHA(chain.ProofRaw)
	if state.HashiCorpInitializationTransition == nil || state.HashiCorpInitializationTransition.ProofSHA256 != proofSHA {
		return zero, ErrMigrationRolloutState
	}
	var completed cm.HashiCorpTargetStateInventory
	if err := migrationTransitionCanonical(chain.Intent.Artifacts.CompletedInventory, &completed); err != nil {
		return zero, err
	}
	current, _, err := r.inspectHashiCorpTargetReadback(state)
	if err != nil {
		return zero, err
	}
	statuses, err := r.readInitializationTransitionStatusSet(ctx, chain.Target)
	if err != nil {
		return zero, err
	}
	evidence, err := cm.BuildHashiCorpActivationReadbackEvidence(chain.Proof, proofSHA, chain.Target, completed, current, statuses)
	if err != nil {
		return zero, fmt.Errorf("build HashiCorp activation readback: %w", err)
	}
	return evidence, nil
}

func (r *MigrationRollout) loadActivationReadbackEvidence(state migrationRolloutState, chain migrationInitializationTransitionChain) (cm.HashiCorpActivationReadbackEvidence, []byte, error) {
	var zero cm.HashiCorpActivationReadbackEvidence
	path := migrationActivationReadbackPath(r.cfg.HashiCorpInitializationTransition.ProofPath)
	raw, err := readMigrationBoundedFile(path, 1<<20)
	if err != nil {
		return zero, nil, err
	}
	evidence, err := cm.DecodeHashiCorpActivationReadbackEvidence(raw)
	if err != nil {
		return zero, nil, err
	}
	var completed cm.HashiCorpTargetStateInventory
	if err := migrationTransitionCanonical(chain.Intent.Artifacts.CompletedInventory, &completed); err != nil {
		return zero, nil, err
	}
	if err := cm.ValidateHashiCorpActivationReadbackEvidence(evidence, chain.Proof, chain.Target, completed); err != nil {
		return zero, nil, err
	}
	if evidence.ProofFileSHA256 != migrationTransitionSHA(chain.ProofRaw) {
		return zero, nil, ErrMigrationRolloutState
	}
	return evidence, raw, nil
}

func (r *MigrationRollout) ensureActivationReadbackEvidence(ctx context.Context, state migrationRolloutState, chain migrationInitializationTransitionChain, create bool, ops migrationInitializationTransitionIO) error {
	path := migrationActivationReadbackPath(r.cfg.HashiCorpInitializationTransition.ProofPath)
	exists, err := migrationTransitionFileExists(path)
	if err != nil {
		return err
	}
	if exists {
		stored, _, err := r.loadActivationReadbackEvidence(state, chain)
		if err != nil {
			return err
		}
		// Once an exact planned serving authorization exists, admitted business
		// writes may legitimately advance the application/Raft cut. The stored
		// activation readback remains the historical proof; only a coherent
		// monotonic continuation is accepted. Before any grant, the cut must be
		// exactly unchanged.
		if r.activationReadbackGrantPublished(chain) {
			current, _, err := r.inspectHashiCorpTargetReadback(state)
			if err != nil {
				return err
			}
			statuses, err := r.readInitializationTransitionStatusSet(ctx, chain.Target)
			if err != nil {
				return err
			}
			var completed cm.HashiCorpTargetStateInventory
			if err := migrationTransitionCanonical(chain.Intent.Artifacts.CompletedInventory, &completed); err != nil {
				return err
			}
			if err := cm.ValidateHashiCorpActivationReadbackContinuation(stored, chain.Proof, chain.Target, completed, current, statuses); err != nil {
				return fmt.Errorf("validate HashiCorp activation continuation: %w", err)
			}
			return nil
		}
		current, err := r.buildActivationReadbackEvidence(ctx, state, chain)
		if err != nil {
			return err
		}
		if stored.SHA256 != current.SHA256 {
			return fmt.Errorf("%w: HashiCorp activation readback changed after proof", ErrMigrationRolloutProof)
		}
		return nil
	}
	if !create {
		return fmt.Errorf("%w: HashiCorp activation readback evidence is missing", ErrMigrationRolloutProof)
	}
	built, err := r.buildActivationReadbackEvidence(ctx, state, chain)
	if err != nil {
		return err
	}
	raw, err := cm.MarshalHashiCorpActivationReadbackEvidence(built)
	if err != nil {
		return err
	}
	if err := ops.PublishFile(ctx, path, raw, 1<<20); err != nil {
		return err
	}
	stored, storedRaw, err := r.loadActivationReadbackEvidence(state, chain)
	if err != nil {
		return err
	}
	if !bytes.Equal(storedRaw, raw) || stored.SHA256 != built.SHA256 {
		return fmt.Errorf("%w: published activation readback is not canonical", ErrMigrationRolloutProof)
	}
	return nil
}

func (r *MigrationRollout) validateActivationReadbackEvidence(ctx context.Context, state migrationRolloutState, chain migrationInitializationTransitionChain) error {
	return r.ensureActivationReadbackEvidence(ctx, state, chain, false, defaultMigrationInitializationTransitionIO())
}

// activationReadbackGrantPublished reports whether at least one exact planned
// serving authorization is already durable. The caller has validated every
// existing grant against the immutable plan, so this is an authorized point
// after which application progress is expected rather than drift.
func (r *MigrationRollout) activationReadbackGrantPublished(chain migrationInitializationTransitionChain) bool {
	for _, member := range chain.Plan.Members {
		raw, err := readMigrationBoundedFile(cm.HashiCorpFirstStartServingAuthorizationPath(member.Directory), 1<<20)
		if err == nil && bytes.Equal(raw, member.AuthorizationBytes) {
			return true
		}
	}
	return false
}
