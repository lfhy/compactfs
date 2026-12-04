package authority

import (
	"context"
	"errors"
	"fmt"
)

const (
	migrationFenceFormat  = "compactfs-authority-migration-fence"
	migrationFenceVersion = uint32(1)
)

var (
	migrationFenceKey = []byte("active")
	// ErrMigrationFenced is returned after an operator has durably stopped this
	// Authority for a migration cut. It remains effective across process
	// restart until ClearMigrationFence is called with the same migration ID.
	ErrMigrationFenced = errors.New("authority migration fence is active")
)

// MigrationFence is a durable, operator-owned write/readiness fence. Source
// identifies the stable cut being handed to the target; Destination identifies
// the engine that owns the target after the cut. The IDs are bound into the
// record so a stale proof cannot be reused for another rollout.
type MigrationFence struct {
	Format               string          `json:"format"`
	FormatVersion        uint32          `json:"format_version"`
	MigrationID          string          `json:"migration_id"`
	AuthorityMigrationID string          `json:"authority_migration_id"`
	NativeMigrationID    string          `json:"native_migration_id"`
	Destination          MigrationEngine `json:"destination"`
	Source               MigrationCut    `json:"source"`
}

func (f MigrationFence) validate() error {
	if f.Format != migrationFenceFormat || f.FormatVersion != migrationFenceVersion {
		return fmt.Errorf("%w: unsupported migration fence format", ErrMigrationMismatch)
	}
	if !migrationIDPattern.MatchString(f.MigrationID) || !migrationIDPattern.MatchString(f.AuthorityMigrationID) || !migrationIDPattern.MatchString(f.NativeMigrationID) {
		return fmt.Errorf("%w: invalid migration fence identity", ErrMigrationMismatch)
	}
	if err := validatePlayableEngine(consensusEngine{ID: f.Destination.Engine, Version: f.Destination.Version}); err != nil {
		return err
	}
	if err := validateMigrationCut(f.Source); err != nil {
		return err
	}
	return nil
}

func validateMigrationCut(cut MigrationCut) error {
	if err := validatePlayableEngine(consensusEngine{ID: cut.Engine, Version: cut.EngineVersion}); err != nil {
		return err
	}
	if cut.ClusterID == "" || cut.NodeID == "" || cut.Incarnation == "" || cut.Epoch == 0 {
		return fmt.Errorf("%w: incomplete migration fence source identity", ErrMigrationMismatch)
	}
	if cut.Applied > cut.Committed || cut.Committed > cut.Last || cut.Applied != cut.Committed || cut.Committed != cut.Last {
		return fmt.Errorf("%w: migration fence source cut is not stable", ErrMigrationMismatch)
	}
	if cut.Last == 0 {
		if cut.HeadHash != "" {
			return fmt.Errorf("%w: empty migration fence source cut has a head hash", ErrMigrationMismatch)
		}
	} else if !isMigrationHeadHash(cut.HeadHash) {
		return fmt.Errorf("%w: migration fence source cut has an invalid head hash", ErrMigrationMismatch)
	}
	return nil
}

func migrationFenceForCut(f MigrationFence, status Status) bool {
	return f.Source.ClusterID == status.ClusterID && f.Source.NodeID == status.NodeID &&
		f.Source.Incarnation == status.Incarnation && f.Source.Epoch == status.Epoch &&
		f.Source.Last == status.Last && f.Source.Committed == status.Committed &&
		f.Source.Applied == status.Applied && f.Source.HeadHash == status.HeadHash
}

func migrationFenceForClearCut(f MigrationFence, status Status) bool {
	// A replicated fence may be cleared by a replacement leader. The source
	// NodeID is provenance for the original cut, while the current leader's
	// identity is allowed to differ after a committed failover.
	return f.Source.ClusterID == status.ClusterID && f.Source.Incarnation == status.Incarnation &&
		f.Source.Epoch == status.Epoch && f.Source.Last == status.Last &&
		f.Source.Committed == status.Committed && f.Source.Applied == status.Applied &&
		f.Source.HeadHash == status.HeadHash
}

func (a *Authority) migrationFenceSnapshot() (MigrationFence, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.migrationFence == nil {
		return MigrationFence{}, false
	}
	return *a.migrationFence, true
}

// MigrationFence returns the durable fence currently loaded by this process.
// It does not perform a consensus read barrier; callers that need a linearized
// cut must use InstallMigrationFence or ViewBarrier first.
func (a *Authority) MigrationFence() (MigrationFence, bool) {
	return a.migrationFenceSnapshot()
}

func (a *Authority) migrationFenced() bool {
	a.mu.RLock()
	fenced := a.migrationFence != nil
	a.mu.RUnlock()
	return fenced
}

// InstallMigrationFence drains the Authority gate, verifies the exact stable
// source cut, durably records the fence and disables the current runtime. It
// is idempotent for the same canonical fence and rejects a different one.
// Authority gate/Apply contention returns ErrNotReady without waiting, because
// a caller may already own native quiesce barriers. Retry explicitly with the
// original fence; this refusal installs nothing and does not retire the term.
func (a *Authority) InstallMigrationFence(ctx context.Context, fence MigrationFence) error {
	if err := fence.validate(); err != nil {
		return err
	}
	if err := a.acquireMigrationQuiesce(ctx); err != nil {
		return err
	}
	defer a.release()
	_, alreadyFenced := a.migrationFenceSnapshot()
	wasPending := a.migrationFencePending.Load()
	pendingSet := !alreadyFenced
	proposalStarted := false
	keepPending := false
	if pendingSet {
		a.migrationFencePending.Store(true)
		defer func() {
			if keepPending || a.migrationFenced() {
				return
			}
			a.migrationFencePending.Store(false)
			if !proposalStarted {
				// Capability, cut and watermark admission failures happen before
				// any consensus proposal. Keep the current leader runtime usable
				// so an operator can upgrade/reconnect a voter and retry without
				// silently retiring a still-valid source term.
				return
			}
			a.mu.RLock()
			weighted, hashicorp := a.raft, a.hashicorp
			a.mu.RUnlock()
			if weighted != nil {
				weighted.activeTerm.Store(0)
			}
			if hashicorp != nil {
				hashicorp.activeTerm.Store(0)
				hashicorp.suspended.Store(false)
			}
		}()
	}
	if current, ok := a.migrationFenceSnapshot(); ok {
		if current != fence {
			return fmt.Errorf("%w: a different migration fence is already active", ErrMigrationFenced)
		}
	}
	status := a.Status()
	if status.Role != Leader {
		return ErrNotLeader
	}
	if _, ok := a.migrationFenceSnapshot(); !ok {
		if (!wasPending && !status.Active) || status.Pending || status.Last != status.Committed || status.Committed != status.Applied {
			return fmt.Errorf("%w: migration fence requires an active stable Authority cut", ErrNotReady)
		}
		engine, err := consensusEngineFromStatus(status)
		if err != nil {
			return err
		}
		if fence.Source.Engine != engine.ID || fence.Source.EngineVersion != engine.Version {
			return fmt.Errorf("%w: fence source %s/v%d does not match current %s/v%d", ErrMigrationMismatch,
				fence.Source.Engine, fence.Source.EngineVersion, engine.ID, engine.Version)
		}
		if !migrationFenceForCut(fence, status) {
			return fmt.Errorf("%w: fence source cut differs from current Authority status", ErrMigrationMismatch)
		}
	} else if !migrationFenceForCut(fence, status) {
		return fmt.Errorf("%w: existing fence source cut differs from current Authority status", ErrMigrationMismatch)
	}
	if err := a.migrationFenceQuorumBarrier(ctx); err != nil {
		return err
	}
	status = a.Status()
	if status.Role != Leader || status.Pending || status.Last != status.Committed || status.Committed != status.Applied {
		return fmt.Errorf("%w: migration fence source changed during quorum barrier", ErrNotReady)
	}
	if !migrationFenceForCut(fence, status) {
		return fmt.Errorf("%w: fence source cut changed during quorum barrier", ErrMigrationMismatch)
	}
	if err := a.validateMigrationWatermarksWithQuiesce(ctx, true); err != nil {
		return err
	}
	status = a.Status()
	if !migrationFenceForCut(fence, status) {
		return fmt.Errorf("%w: fence source cut changed during native watermark validation", ErrMigrationMismatch)
	}
	if a.cfg.Weighted {
		r, err := a.weightedRuntime()
		if err != nil {
			return err
		}
		call, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
		defer stop()
		required := weightedAuthorityCapabilities
		if fence.Destination != (MigrationEngine{Engine: EngineWeightedRaft, Version: EngineVersionV1}) {
			required = weightedCrossEngineFenceCapabilities
		}
		if err := r.engine.AllVoterRequiredCapabilitiesBarrier(call, status.Term, required); err != nil {
			return errors.Join(ErrNotReady, fmt.Errorf("weighted voter capability gate: %w", err))
		}
	} else if a.cfg.Hashicorp != nil {
		r, err := a.hashicorpRuntime()
		if err != nil {
			return err
		}
		call, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
		defer stop()
		required := hashicorpAuthorityCapabilities
		if fence.Destination != (MigrationEngine{Engine: EngineHashiCorpRaft, Version: EngineVersionV1}) {
			required = hashicorpCrossEngineFenceCapabilities
		}
		if err := r.node.AllVoterRequiredCapabilitiesBarrier(call, status.Term, required); err != nil {
			return errors.Join(ErrNotReady, fmt.Errorf("HashiCorp voter capability gate: %w", err))
		}
	}
	engine, err := consensusEngineFromStatus(status)
	if err != nil {
		return err
	}
	// The activation loops do not take Authority.gate. Retire this local term
	// before enqueueing the consensus control command so a callback cannot
	// advance native state in the final proposal window. A failed/indeterminate
	// proposal stays retired and must be retried explicitly; restoring service
	// without a committed fence would reopen the source cut unsafely.
	a.mu.RLock()
	weighted := a.raft
	hashicorp := a.hashicorp
	a.mu.RUnlock()
	if weighted != nil {
		weighted.activeTerm.Store(0)
	}
	if hashicorp != nil {
		hashicorp.activeTerm.Store(0)
		hashicorp.suspended.Store(true)
	}
	command := migrationFenceCommand{Format: migrationFenceCommandFormat, Version: migrationFenceCommandVersion,
		Operation: migrationFenceCommandInstall, Fence: &fence}
	if current, ok := a.migrationFenceSnapshot(); ok && current == fence {
		matched, err := a.migrationFenceControlMatches(command, engine)
		if err != nil {
			return fmt.Errorf("%w: invalid migration control marker: %v", ErrMigrationMismatch, err)
		}
		if matched {
			return nil
		}
	}
	proposalStarted = true
	if err := a.proposeMigrationFenceCommand(ctx, command, status.Applied, status.HeadHash); err != nil {
		keepPending = proposalStarted
		return err
	}
	if current, ok := a.migrationFenceSnapshot(); !ok || current != fence {
		keepPending = true
		return fmt.Errorf("%w: consensus fence apply did not publish the requested fence", ErrIndeterminate)
	}
	return nil
}

// ClearMigrationFence removes a fence only with its exact migration ID. It is
// an explicit operator action; no timer, lease expiry or process restart clears
// it. The runtime remains inactive until its normal term activation succeeds.
func (a *Authority) ClearMigrationFence(ctx context.Context, migrationID string) error {
	if !migrationIDPattern.MatchString(migrationID) {
		return fmt.Errorf("%w: invalid migration id", ErrMigrationMismatch)
	}
	if err := a.acquire(ctx); err != nil {
		return err
	}
	defer a.release()
	fence, ok := a.migrationFenceSnapshot()
	if ok && fence.MigrationID != migrationID {
		return fmt.Errorf("%w: migration id differs", ErrMigrationFenced)
	}
	status, err := a.migrationFenceClearBarrier(ctx)
	if err != nil {
		return err
	}
	if ok && !migrationFenceForClearCut(fence, status) {
		return fmt.Errorf("%w: Authority cut changed while fenced", ErrMigrationMismatch)
	}
	engine, err := consensusEngineFromStatus(status)
	if err != nil {
		return err
	}
	command := migrationFenceCommand{Format: migrationFenceCommandFormat, Version: migrationFenceCommandVersion,
		Operation: migrationFenceCommandClear, MigrationID: migrationID}
	if !ok {
		matched, err := a.migrationFenceControlMatches(command, engine)
		if err != nil {
			return fmt.Errorf("%w: invalid migration control marker: %v", ErrMigrationMismatch, err)
		}
		if matched {
			return nil
		}
	}
	if err := a.proposeMigrationFenceCommand(ctx, command, status.Applied, status.HeadHash); err != nil {
		return err
	}
	if _, stillFenced := a.migrationFenceSnapshot(); stillFenced {
		return fmt.Errorf("%w: consensus fence clear did not publish", ErrIndeterminate)
	}
	return nil
}

func (a *Authority) migrationFenceClearBarrier(ctx context.Context) (Status, error) {
	if err := a.migrationFenceQuorumBarrier(ctx); err != nil {
		return Status{}, err
	}
	if err := a.validateMigrationWatermarks(ctx); err != nil {
		return Status{}, err
	}
	status := a.Status()
	if status.Role != Leader {
		return Status{}, ErrNotLeader
	}
	if status.Pending || status.Last != status.Committed || status.Committed != status.Applied {
		return Status{}, ErrNotReady
	}
	return status, nil
}

func (a *Authority) validateMigrationWatermarks(ctx context.Context) error {
	return a.validateMigrationWatermarksWithQuiesce(ctx, false)
}

func (a *Authority) validateMigrationWatermarksWithQuiesce(ctx context.Context, nativeQuiesced bool) error {
	check, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
	defer stop()
	if err := a.lockMigrationApply(check, nativeQuiesced); err != nil {
		return err
	}
	err := a.validateWatermarks(check)
	a.raftApplyMu.Unlock()
	if err != nil {
		return errors.Join(ErrDiverged, fmt.Errorf("validate migration native watermarks: %w", err))
	}
	return nil
}

func (a *Authority) migrationFenceQuorumBarrier(ctx context.Context) error {
	if a.cfg.Weighted {
		r, err := a.weightedRuntime()
		if err != nil {
			return err
		}
		call, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
		defer stop()
		if err := r.engine.ReadBarrier(call); err != nil {
			return errors.Join(ErrNotLeader, authorityRaftError(err))
		}
	} else if a.cfg.Hashicorp != nil {
		r, err := a.hashicorpRuntime()
		if err != nil {
			return err
		}
		call, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
		defer stop()
		// Keep the node-level barrier: clearing a durable fence must work while
		// Authority views are fenced, and the new log entry still needs quorum.
		if err := r.node.ReadBarrier(call); err != nil {
			return mapHashicorpLeadershipError(err)
		}
	} else {
		return ErrNotReady
	}
	return nil
}
