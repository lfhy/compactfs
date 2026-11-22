package authority

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/lfhy/compactfs/utils/raft"
)

// RaftWALCompaction describes the verified snapshot prefix offered to the Raft
// WAL compactor. A successful call has deleted (or was already idempotently
// missing) index <= CompactedThrough. RetainedFirst is normally the next
// snapshot base index, but it is informational: Raft may already have retained
// additional tail entries above it.
//
// The result is not a read barrier or admission token. Callers must still use
// Check/ReadBarrier for linearizable work after compaction.
type RaftWALCompaction struct {
	LeaderTerm         uint64 `json:"leader_term"`
	SnapshotGeneration uint64 `json:"snapshot_generation"`
	CompactedThrough   uint64 `json:"compacted_through"`
	CompactedTerm      uint64 `json:"compacted_term"`
	DurableCommit      uint64 `json:"durable_commit"`
	RaftApplied        uint64 `json:"raft_applied"`
	RaftLast           uint64 `json:"raft_last"`
	RetainedFirst      uint64 `json:"retained_first"`
}

type authorityCompactionCut struct {
	status     Status
	raftStatus raft.Status
	domains    []string
	watermarks map[string]func(context.Context) (uint64, error)
}

// CompactRaftWAL removes only the Raft WAL prefix covered by the active,
// process-local verified snapshot. It is manual-only: the default runtime and
// every automatic recovery path leave it untouched. The explicit admin RPC and
// CLI added by cmd/server are gated by allow-raft-wal-compaction, which is
// disabled by default. Snapshot creation does not call this method.
//
// The gate fails closed unless this process has a weighted, started Authority,
// currently active as leader, with a successful fresh ReadBarrier. It then
// checks every registered domain's native applied watermark against the
// Authority-applied state. The callbacks run outside raftApplyMu; the cut is
// captured again and must remain unchanged before the native checkpoints are
// trusted with a compaction. The shared Authority gate and writer-domain locks
// are not held across the read barrier, watermark callbacks or WAL I/O.
//
// The underlying raft.Node.CompactWAL independently requires its process-local
// verified snapshot proof and validates the snapshot file, anchor, WAL and
// retained tail before mutation. A snapshot created in this process does not
// grant that proof, and a new snapshot or InstallSnapshot resets it. Runtime
// install/restore and its S+1 tail replay must finish before a later compaction;
// this method must not be used to bypass that startup order. Cancellation is
// passed through to the Raft primitive. If leadership or term changes after the
// prefix is removed, the returned descriptor is accompanied by an error and is
// never evidence that the new term is readable.
func (a *Authority) CompactRaftWAL(ctx context.Context) (RaftWALCompaction, error) {
	var result RaftWALCompaction
	if !a.cfg.Weighted {
		return result, errors.New("Raft WAL compaction requires weighted authority")
	}
	r, err := a.weightedRuntime()
	if err != nil {
		return result, err
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if err := a.compactionActiveLeader(r, 0); err != nil {
		return result, err
	}

	barrier, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
	err = r.engine.ReadBarrier(barrier)
	stop()
	if err != nil {
		mapped := authorityRaftError(err)
		if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return result, mapped
		}
		return result, errors.Join(ErrNotLeader, mapped)
	}
	term := r.engine.Status().Term
	if term == 0 {
		return result, errors.Join(ErrNotLeader, errors.New("Raft WAL compaction observed an empty leader term"))
	}
	if err := a.compactionActiveLeader(r, term); err != nil {
		return result, err
	}

	cut, err := a.compactionStableCut(ctx, r, term)
	if err != nil {
		return result, err
	}
	result = RaftWALCompaction{
		LeaderTerm:         term,
		SnapshotGeneration: cut.raftStatus.SnapshotGeneration,
		CompactedThrough:   cut.raftStatus.SnapshotIndex,
		CompactedTerm:      cut.raftStatus.SnapshotTerm,
		DurableCommit:      cut.raftStatus.Commit,
		RaftApplied:        cut.raftStatus.Applied,
		RaftLast:           cut.raftStatus.Last,
		RetainedFirst:      cut.raftStatus.SnapshotIndex + 1,
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if err := r.engine.CompactWAL(ctx); err != nil {
		return result, authorityRaftError(err)
	}

	// Compaction itself does not grant a new read right. A term or leader change
	// during the long section makes this invocation indeterminate at the
	// Authority boundary even when the already-verified local prefix was
	// removed safely.
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if err := a.compactionActiveLeader(r, term); err != nil {
		return result, errors.Join(err, errors.New("Raft WAL compaction completed before the leader/term recheck failed"))
	}
	return result, nil
}

func (a *Authority) compactionActiveLeader(r *authorityRaft, term uint64) error {
	status := a.Status()
	raftStatus := r.engine.Status()
	if status.Role != Leader || !status.Active || !status.Ready || status.Pending ||
		raftStatus.Role != "leader" || !raftStatus.Ready || raftStatus.Error != "" ||
		term != 0 && (status.Term != term || raftStatus.Term != term) {
		return ErrNotLeader
	}
	return nil
}

func (a *Authority) captureCompactionCut(r *authorityRaft, term uint64) (authorityCompactionCut, error) {
	var cut authorityCompactionCut
	a.raftApplyMu.Lock()
	defer a.raftApplyMu.Unlock()
	if err := a.compactionActiveLeader(r, term); err != nil {
		return cut, err
	}
	status := a.Status()
	raftStatus := r.engine.Status()
	if status.Last != status.Committed || status.Applied != status.Committed {
		return cut, fmt.Errorf("%w: Raft WAL compaction requires a fully decided and applied Authority journal", ErrNotReady)
	}
	if raftStatus.SnapshotGeneration == 0 || raftStatus.SnapshotIndex == 0 {
		return cut, fmt.Errorf("%w: Raft WAL compaction requires an active applied snapshot", raft.ErrSnapshotUnverified)
	}
	if raftStatus.SnapshotIndex > raftStatus.Commit || raftStatus.SnapshotIndex > raftStatus.Applied {
		return cut, fmt.Errorf("%w: active Raft snapshot exceeds durable commit or applied", ErrDiverged)
	}
	a.mu.RLock()
	cut.domains = make([]string, 0, len(a.domains))
	registered := make(map[string]struct{}, len(a.domains))
	for domain := range a.domains {
		cut.domains = append(cut.domains, domain)
		registered[domain] = struct{}{}
	}
	cut.watermarks = make(map[string]func(context.Context) (uint64, error), len(a.watermarks))
	for domain, read := range a.watermarks {
		cut.watermarks[domain] = read
	}
	a.mu.RUnlock()
	sort.Strings(cut.domains)
	if len(cut.domains) == 0 {
		return cut, fmt.Errorf("%w: Raft WAL compaction requires registered Authority domains", ErrNotReady)
	}
	if len(cut.watermarks) != len(cut.domains) {
		return cut, fmt.Errorf("%w: every Authority domain requires a native applied watermark", ErrDiverged)
	}
	for domain := range cut.watermarks {
		if _, ok := registered[domain]; !ok {
			return cut, fmt.Errorf("%w: Authority watermark %q has no registered domain", ErrDiverged, domain)
		}
	}
	for domain := range status.DomainApplied {
		if _, ok := registered[domain]; !ok {
			return cut, fmt.Errorf("%w: Authority applied domain %q is no longer registered", ErrDiverged, domain)
		}
	}
	cut.status, cut.raftStatus = status, raftStatus
	return cut, nil
}

// compactionStableCut takes no Authority gate or writer-domain lock while it
// invokes native watermark readers. The inner recheck under raftApplyMu proves
// no Authority Apply changed the captured cut between those checks. Under
// sustained writes the caller gets a retryable ErrNotReady instead of trusting
// a torn observation.
func (a *Authority) compactionStableCut(ctx context.Context, r *authorityRaft, term uint64) (authorityCompactionCut, error) {
	for attempt := 0; attempt < 8; attempt++ {
		before, err := a.captureCompactionCut(r, term)
		if err != nil {
			return authorityCompactionCut{}, err
		}
		applied := make(map[string]uint64, len(before.domains))
		for _, domain := range before.domains {
			if err := ctx.Err(); err != nil {
				return authorityCompactionCut{}, err
			}
			read := before.watermarks[domain]
			if read == nil {
				return authorityCompactionCut{}, fmt.Errorf("%w: Authority domain %q has no native applied watermark", ErrDiverged, domain)
			}
			seq, err := read(ctx)
			if err != nil {
				return authorityCompactionCut{}, fmt.Errorf("read Authority domain %q applied watermark: %w", domain, err)
			}
			applied[domain] = seq
		}

		a.raftApplyMu.Lock()
		now := a.Status()
		raftNow := r.engine.Status()
		stable := sameCompactionCut(before, now, raftNow, term)
		if stable {
			for _, domain := range before.domains {
				if applied[domain] != before.status.DomainApplied[domain] {
					a.raftApplyMu.Unlock()
					return authorityCompactionCut{}, fmt.Errorf(
						"%w: domain %q native applied %d differs from Authority applied %d",
						ErrDiverged, domain, applied[domain], before.status.DomainApplied[domain],
					)
				}
			}
		}
		a.raftApplyMu.Unlock()
		if stable {
			return before, nil
		}
		if err := ctx.Err(); err != nil {
			return authorityCompactionCut{}, err
		}
		if raftNow.Role != "leader" || raftNow.Term != term ||
			now.Role != Leader || !now.Active || now.Term != term {
			return authorityCompactionCut{}, ErrNotLeader
		}
	}
	return authorityCompactionCut{}, fmt.Errorf("%w: Authority watermarks kept changing during Raft WAL compaction", ErrNotReady)
}

func sameCompactionCut(before authorityCompactionCut, status Status, raftStatus raft.Status, term uint64) bool {
	if before.status.Role != status.Role || before.status.Active != status.Active ||
		before.status.Ready != status.Ready || before.status.Pending != status.Pending ||
		before.status.Term != status.Term || before.status.Last != status.Last ||
		before.status.Committed != status.Committed || before.status.Applied != status.Applied ||
		before.status.HeadHash != status.HeadHash || status.Term != term ||
		raftStatus.Role != "leader" || raftStatus.Term != term ||
		raftStatus.Commit != before.raftStatus.Commit || raftStatus.Applied != before.raftStatus.Applied ||
		raftStatus.Last != before.raftStatus.Last ||
		raftStatus.SnapshotGeneration != before.raftStatus.SnapshotGeneration ||
		raftStatus.SnapshotIndex != before.raftStatus.SnapshotIndex ||
		raftStatus.SnapshotTerm != before.raftStatus.SnapshotTerm {
		return false
	}
	if len(before.status.DomainApplied) != len(status.DomainApplied) {
		return false
	}
	for domain, seq := range before.status.DomainApplied {
		if status.DomainApplied[domain] != seq {
			return false
		}
	}
	return true
}
