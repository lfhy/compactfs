package raft

import (
	"context"
	"errors"
)

// ProposeBatchInTerm commits a caller-supplied group of independent opaque
// commands, then waits for every command's ordered local Apply. When the local
// leader has its own quorum or every positive-weight voter may campaign, the
// entries and hard commit share one local synchronous WAL transaction. Otherwise
// the complete group is synchronously appended before fanout, and its hard
// commit is persisted in a second synchronous transaction. The group must fit MaxBatchEntries and
// MaxBatchBytes, and each command must fit MaxEntryBytes. Input bytes are copied;
// callers must not mutate them concurrently with this call's initial copy.
//
// This explicit primitive neither collects callers nor prepares speculative
// business state. It requires a VotingReady leader with a fully committed and
// applied tail; otherwise it returns ErrNotReady without allocating indices.
// Local Apply is an ordered prefix, not an atomic business transaction. On an
// error after admission, all allocated indices are returned with
// ErrIndeterminate. Cancellation never rolls back possibly replicated commands.
func (r *Node) ProposeBatchInTerm(ctx context.Context, expectedTerm uint64, commands [][]byte) ([]uint64, error) {
	if expectedTerm == 0 {
		return nil, ErrNotLeader
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.ctx.Done():
		return nil, ErrClosed
	case <-r.proposal:
	}
	defer func() { r.proposal <- struct{}{} }()
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.availableLocked(); err != nil {
		return nil, err
	}
	if r.role != "leader" || r.state.Term != expectedTerm {
		return nil, ErrNotLeader
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(commands) == 0 || len(commands) > r.cfg.MaxBatchEntries {
		return nil, errors.New("weighted raft proposal batch exceeds count limit or is empty")
	}
	bytes := 0
	for _, command := range commands {
		if len(command) > r.cfg.MaxEntryBytes || len(command) > r.cfg.MaxBatchBytes-bytes {
			return nil, errors.New("weighted raft proposal batch exceeds byte limit")
		}
		bytes += len(command)
	}
	if !r.state.VotingReady || r.pending != nil || r.last != r.state.Commit || r.applied != r.state.Commit {
		return nil, ErrNotReady
	}
	if uint64(len(commands)) > ^uint64(0)-r.last {
		r.failLocked(errors.New("weighted raft log index exhausted"))
		return nil, r.fatal
	}
	entries := make([]Entry, len(commands))
	indices := make([]uint64, len(commands))
	for i, command := range commands {
		entry := Entry{Index: r.last + uint64(i) + 1, Term: expectedTerm, Kind: "command", Data: append([]byte(nil), command...)}
		entry.Checksum = weightedEntryChecksum(entry)
		entries[i], indices[i] = entry, entry.Index
	}
	// Cancellation while copying has not exposed any index or pending owner.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p := &pendingProposal{entry: entries[0], batch: entries, acks: make(map[string]bool)}
	if r.canDeferLocalAppendLocked() {
		r.pending = p
		if err := r.tryCommitPendingLocked(); err != nil {
			return indices, errors.Join(ErrIndeterminate, err)
		}
	} else {
		// Keep the complete original group durable on an eligible candidate
		// before any follower can hold a newer tail than that candidate.
		if err := r.persistLocked(entries, 0); err != nil {
			return indices, errors.Join(ErrIndeterminate, err)
		}
		r.match[r.cfg.NodeID] = r.last
		r.peerVoting[r.cfg.NodeID] = r.state.VotingReady
	}
	r.signalLocked()
	r.advanceCommitLocked()
	r.broadcastLocked()
	tail := p.tail().Index
	for {
		if err := r.availableLocked(); err != nil {
			return indices, errors.Join(ErrIndeterminate, err)
		}
		if r.role != "leader" || r.state.Term != expectedTerm {
			return indices, errors.Join(ErrIndeterminate, ErrNotLeader)
		}
		if r.applied >= tail {
			matched, err := r.verifyEntriesRangeLocked(entries)
			if err != nil {
				r.failLocked(err)
				return indices, errors.Join(ErrIndeterminate, err)
			}
			if !matched {
				return indices, errors.Join(ErrIndeterminate, ErrNotLeader)
			}
			return indices, nil
		}
		changed := r.changed
		r.mu.Unlock()
		select {
		case <-ctx.Done():
			r.mu.Lock()
			err := r.preservePendingLocked(p.entry)
			return indices, errors.Join(ErrIndeterminate, ctx.Err(), err)
		case <-r.ctx.Done():
			r.mu.Lock()
			return indices, errors.Join(ErrIndeterminate, ErrClosed)
		case <-changed:
			r.mu.Lock()
		}
	}
}
