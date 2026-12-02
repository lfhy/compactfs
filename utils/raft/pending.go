package raft

import "errors"

// pendingProposal is one bounded proposal owned by the proposal gate and Node.mu. It
// is not part of the durable WAL, last, match, or entry decode cache. Each Call
// receives its own copy of entry.Data; acks refer only to requests which sent
// this exact object in its original term.
type pendingProposal struct {
	entry Entry
	// batch, when nonempty, owns the complete explicit group; entry remains
	// its first entry so the existing single-command owner is unchanged.
	batch []Entry
	acks  map[string]bool
}

func (p *pendingProposal) entries() []Entry {
	if len(p.batch) > 0 {
		return p.batch
	}
	return []Entry{p.entry}
}

func (p *pendingProposal) tail() Entry {
	if len(p.batch) > 0 {
		return p.batch[len(p.batch)-1]
	}
	return p.entry
}

func (r *Node) replicationLastLocked() uint64 {
	if p := r.pending; p != nil && r.role == "leader" && p.entry.Term == r.state.Term && p.entry.Index == r.last+1 {
		return p.tail().Index
	}
	return r.last
}

// canDeferLocalAppendLocked permits remote-first replication only when every
// positive-weight voter can campaign. Otherwise a crash could leave the newest
// tail only on non-campaigning voters, which would then reject every eligible
// candidate as stale. A leader with its own quorum persists locally before any
// broadcast, so it has no remote-only window and retains the combined write.
func (r *Node) canDeferLocalAppendLocked() bool {
	if r.members[r.cfg.NodeID].Weight > r.total/2 {
		return true
	}
	for _, member := range r.members {
		if member.Weight > 0 && member.Priority == 0 {
			return false
		}
	}
	return true
}

// tryCommitPendingLocked counts self only as a potential durable voter. The
// entry and hard commit become durable together before any self ACK, public
// watermark, or Apply notification is published.
func (r *Node) tryCommitPendingLocked() error {
	p := r.pending
	if p == nil {
		return nil
	}
	if r.role != "leader" || r.state.Term != p.entry.Term || !r.state.VotingReady ||
		p.entry.Index != r.last+1 || r.last != r.state.Commit || r.applied != r.state.Commit {
		return ErrNotLeader
	}
	weight := r.members[r.cfg.NodeID].Weight
	for id, voting := range p.acks {
		if voting {
			weight += r.members[id].Weight
		}
	}
	if weight <= r.total/2 {
		return nil
	}
	hard := r.state
	hard.Commit = p.tail().Index
	if err := r.persistStateLocked(p.entries(), 0, hard, r.pendingCommitBefore, r.pendingCommitAfter); err != nil {
		return err
	}
	r.publishPendingLocked(p)
	r.signalLocked()
	r.notifyApply()
	r.notifyReplication()
	return nil
}

// publishPendingLocked runs only after the entry has reached the local WAL.
// Remote ACKs remain useful when cancellation falls back to the ordinary
// uncommitted-tail path, and may then commit through advanceCommitLocked.
func (r *Node) publishPendingLocked(p *pendingProposal) {
	r.pending = nil
	r.match[r.cfg.NodeID] = r.last
	r.peerVoting[r.cfg.NodeID] = r.state.VotingReady
	for id, voting := range p.acks {
		r.peerVoting[id] = voting
		if r.match[id] < p.tail().Index {
			r.match[id] = p.tail().Index
		}
		if r.next[id] < p.tail().Index+1 {
			r.next[id] = p.tail().Index + 1
		}
	}
}

// preservePendingLocked resolves the index before a cancelled caller releases
// the proposal gate. In the original term, append the ordinary uncommitted
// tail; subsequent barriers/proposals must cover it just as before. A changed
// term or closed/failed node cannot reuse this proposal and must not overwrite
// a replacement leader's history.
func (r *Node) preservePendingLocked(entry Entry) error {
	p := r.pending
	if p == nil || p.entry.Index != entry.Index || p.entry.Checksum != entry.Checksum {
		return nil
	}
	if r.closed || r.fatal != nil || r.role != "leader" || r.state.Term != entry.Term {
		r.pending = nil
		return nil
	}
	if r.last+1 != entry.Index || r.state.Commit != r.last {
		err := errors.New("weighted raft pending proposal lost its durable prefix")
		r.failLocked(err)
		return err
	}
	if err := r.persistLocked(p.entries(), 0); err != nil {
		return err
	}
	r.publishPendingLocked(p)
	r.signalLocked()
	r.advanceCommitLocked()
	r.broadcastLocked()
	return nil
}
