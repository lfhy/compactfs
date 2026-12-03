package raft

import (
	"context"
	"errors"
	"fmt"
	"time"

	bolt "go.etcd.io/bbolt"
)

func (r *Node) requestLocked(op string) Request {
	return Request{Operation: op, ClusterID: r.cfg.ClusterID, ConfigHash: r.state.ConfigHash, NodeID: r.cfg.NodeID, Term: r.state.Term}
}
func (r *Node) responseLocked() Response {
	resp, _ := r.responseWithCommitTermLocked()
	return resp
}
func (r *Node) capabilityResponseLocked() Response {
	resp := r.responseLocked()
	if r.cfg.Capabilities != nil {
		resp.CapabilityVersion = CapabilityVersion
		resp.Capabilities = cloneCapabilities(r.cfg.Capabilities)
	}
	return resp
}
func (r *Node) responseWithCommitTermLocked() (Response, bool) {
	resp := Response{NodeID: r.cfg.NodeID, ConfigHash: r.state.ConfigHash, Term: r.state.Term, Role: r.role, LeaderID: r.leader, Commit: r.state.Commit, VotingReady: r.state.VotingReady}
	commitTermOK := true
	if r.state.Commit > 0 {
		if term, err := r.termAtLocked(r.state.Commit); err == nil {
			resp.CommitTerm = term
		} else {
			commitTermOK = false
		}
	}
	return resp, commitTermOK
}
func (r *Node) stepDownLocked(term uint64) error {
	r.pending = nil
	if term > r.state.Term {
		r.state.Term = term
		r.state.VotedFor = ""
		if err := r.persistLocked(nil, 0); err != nil {
			return err
		}
	}
	r.role = "follower"
	r.leader = ""
	r.signalLocked()
	return nil
}
func (r *Node) notifyApply() {
	select {
	case r.wakeApply <- struct{}{}:
	default:
	}
}
func (r *Node) notifyReplication() {
	select {
	case r.wakeReplication <- struct{}{}:
	default:
	}
}
func (r *Node) launchLocked(fn func()) bool {
	if r.closed || r.ctx.Err() != nil {
		return false
	}
	r.wg.Add(1)
	go func() { defer r.wg.Done(); fn() }()
	return true
}

// Handle must only receive an authenticated physical member ID in from. A
// configuration hash mismatch is rejected before it can change term or disk.
func (r *Node) Handle(ctx context.Context, from string, q Request) (Response, error) {
	if err := ctx.Err(); err != nil {
		return Response{}, err
	}
	if q.Operation == "install_snapshot" {
		return r.handleInstallSnapshot(ctx, from, q)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.availableLocked(); err != nil {
		return r.responseLocked(), err
	}
	member, ok := r.members[from]
	if !ok || from == r.cfg.NodeID || q.NodeID != from || q.ClusterID != r.cfg.ClusterID || q.ConfigHash != r.state.ConfigHash {
		return r.responseLocked(), ErrDiverged
	}
	if q.Operation == "probe" {
		return r.responseLocked(), nil
	}
	if q.Operation == CapabilityProbeOperation {
		return r.capabilityResponseLocked(), nil
	}
	if q.Operation != "pre_vote" && q.Operation != "vote" && q.Operation != "append" {
		return r.responseLocked(), errors.New("unknown weighted raft operation")
	}
	if q.Term == 0 {
		return r.responseLocked(), ErrSequence
	}
	if q.Operation == "pre_vote" {
		resp := r.responseLocked()
		local := r.members[r.cfg.NodeID]
		resp.VoteGranted = r.state.VotingReady && local.Weight > 0 && member.Weight > 0 && member.Priority > 0 && q.Term > r.state.Term && r.role != "leader" && (r.heardLeader.IsZero() || time.Since(r.heardLeader) >= r.cfg.ElectionTimeout) && r.upToDateLocked(q.LastLogIndex, q.LastLogTerm)
		return resp, nil
	}
	if q.Term < r.state.Term {
		return r.responseLocked(), nil
	}
	if q.Term > r.state.Term {
		if err := r.stepDownLocked(q.Term); err != nil {
			return r.responseLocked(), err
		}
	}
	if q.Operation == "vote" {
		resp := r.responseLocked()
		local := r.members[r.cfg.NodeID]
		if r.state.VotingReady && local.Weight > 0 && member.Weight > 0 && member.Priority > 0 && (r.state.VotedFor == "" || r.state.VotedFor == from) && r.upToDateLocked(q.LastLogIndex, q.LastLogTerm) {
			r.state.VotedFor = from
			if err := r.persistLocked(nil, 0); err != nil {
				return r.responseLocked(), err
			}
			r.resetElectionLocked()
			r.activity++
			resp = r.responseLocked()
			resp.VoteGranted = true
		}
		return resp, nil
	}
	if member.Weight == 0 || member.Priority == 0 {
		return r.responseLocked(), errors.New("ineligible weighted raft leader")
	}
	if len(q.Entries) > r.cfg.MaxBatchEntries {
		return r.responseLocked(), errors.New("weighted raft append batch exceeds limit")
	}
	limit := r.cfg.MaxBatchBytes
	totalBytes := 0
	previousTerm := q.PrevLogTerm
	for i, e := range q.Entries {
		totalBytes += len(e.Data)
		if e.Index != q.PrevLogIndex+uint64(i)+1 || e.Term < previousTerm || e.Term > q.Term || (totalBytes > limit && len(q.Entries) > 1) {
			return r.responseLocked(), ErrSequence
		}
		if err := r.validateEntry(e); err != nil {
			return r.responseLocked(), err
		}
		previousTerm = e.Term
	}
	if q.PrevLogIndex == 0 && q.PrevLogTerm != 0 {
		return r.responseLocked(), ErrSequence
	}
	r.role = "follower"
	r.leader = from
	r.pending = nil
	r.heardLeader = time.Now()
	r.activity++
	r.resetElectionLocked()
	r.signalLocked()
	resp, commitTermOK := r.responseWithCommitTermLocked()
	resp.ReadID = q.ReadID
	if r.snapshot.LastIncludedIndex > 0 && q.PrevLogIndex < r.snapshot.LastIncludedIndex {
		resp.ConflictIndex = r.snapshot.LastIncludedIndex + 1
		return resp, nil
	}
	if q.PrevLogIndex > r.last {
		resp.ConflictIndex = r.last + 1
		return resp, nil
	}
	if q.PrevLogIndex > 0 {
		term := resp.CommitTerm
		if q.PrevLogIndex != r.state.Commit || !commitTermOK {
			var err error
			term, err = r.termAtLocked(q.PrevLogIndex)
			if err != nil {
				r.failLocked(err)
				return resp, err
			}
		}
		if term != q.PrevLogTerm {
			resp.ConflictIndex = q.PrevLogIndex
			// The snapshot boundary is already committed and cannot be replaced.
			// Returning it as the next index would probe below that boundary.
			for resp.ConflictIndex > 1 && resp.ConflictIndex-1 > r.snapshot.LastIncludedIndex {
				priorTerm, err := r.termAtLocked(resp.ConflictIndex - 1)
				if err != nil {
					r.failLocked(err)
					return resp, err
				}
				if priorTerm != term {
					break
				}
				resp.ConflictIndex--
			}
			return resp, nil
		}
	}
	var additions []Entry
	var truncate uint64
	for i, e := range q.Entries {
		if e.Index > r.last {
			additions = q.Entries[i:]
			break
		}
		existing, err := r.entryLocked(e.Index)
		if err != nil {
			r.failLocked(err)
			return resp, err
		}
		if existing.Term != e.Term || existing.Checksum != e.Checksum {
			if e.Index <= r.state.Commit {
				return resp, fmt.Errorf("%w: committed weighted raft prefix conflict", ErrDiverged)
			}
			truncate = e.Index
			additions = q.Entries[i:]
			break
		}
	}
	oldCommit := r.state.Commit
	matched := q.PrevLogIndex + uint64(len(q.Entries))
	if q.LeaderCommit > r.state.Commit {
		commit := q.LeaderCommit
		if commit > matched {
			commit = matched
		}
		if commit > r.state.Commit {
			r.state.Commit = commit
		}
	}
	if len(additions) > 0 || truncate > 0 || r.state.Commit != oldCommit {
		if err := r.persistLocked(additions, truncate); err != nil {
			return r.responseLocked(), err
		}
		r.signalLocked()
	}
	if r.state.Commit != oldCommit {
		// A new commit cut needs a fresh termAtLocked integrity check.
		resp = r.responseLocked()
	} else {
		// responseLocked above already performed the existing CommitTerm lookup
		// for the unchanged committed tail. Refresh only fields changed while
		// handling this append; CommitTerm needs no second WAL read.
		resp.Role = r.role
		resp.LeaderID = r.leader
		resp.Commit = r.state.Commit
		resp.VotingReady = r.state.VotingReady
		resp.Term = r.state.Term
	}
	resp.ReadID = q.ReadID
	resp.Success = true
	resp.MatchIndex = matched
	if r.state.Commit > r.applied {
		r.notifyApply()
	}
	return resp, nil
}
func (r *Node) upToDateLocked(index, term uint64) bool {
	return term > r.lastTerm || (term == r.lastTerm && index >= r.last)
}

func (r *Node) run(parent context.Context) {
	defer r.wg.Done()
	ticker := time.NewTicker(r.cfg.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-parent.Done():
			r.mu.Lock()
			if !r.closed {
				r.failLocked(parent.Err())
			}
			r.mu.Unlock()
			return
		case <-ticker.C:
		case <-r.wakeReplication:
		}
		var afterBroadcast func()
		r.mu.Lock()
		if r.availableLocked() != nil {
			r.mu.Unlock()
			continue
		}
		if !r.state.VotingReady {
			if !r.recovering {
				r.recovering = true
				r.launchLocked(r.recoverVoting)
			}
		} else if r.role == "leader" {
			r.broadcastLocked()
			afterBroadcast = r.afterReplicationBroadcast
		} else if !r.campaigning && time.Now().After(r.deadline) {
			m := r.members[r.cfg.NodeID]
			if m.Weight > 0 && m.Priority > 0 {
				r.campaigning = true
				r.resetElectionLocked()
				r.launchLocked(r.campaign)
			}
		}
		r.mu.Unlock()
		if afterBroadcast != nil {
			afterBroadcast()
		}
	}
}
func (r *Node) runApply() {
	defer r.wg.Done()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-r.wakeApply:
			if r.applyCommitted(r.ctx) != nil {
				return
			}
		}
	}
}

func (r *Node) campaign() {
	defer func() { r.mu.Lock(); r.campaigning = false; r.mu.Unlock() }()
	r.mu.Lock()
	if r.availableLocked() != nil || r.role == "leader" {
		r.mu.Unlock()
		return
	}
	base := r.state.Term
	if base == ^uint64(0) {
		r.failLocked(errors.New("weighted raft term exhausted"))
		r.mu.Unlock()
		return
	}
	activity := r.activity
	q := r.requestLocked("pre_vote")
	q.Term = base + 1
	q.LastLogIndex = r.last
	q.LastLogTerm = r.lastTerm
	r.mu.Unlock()
	if !r.collectVotes(q, base) {
		return
	}
	r.mu.Lock()
	if r.availableLocked() != nil || r.role == "leader" || r.state.Term != base || r.activity != activity {
		r.mu.Unlock()
		return
	}
	r.state.Term++
	r.pending = nil
	r.state.VotedFor = r.cfg.NodeID
	r.role = "candidate"
	r.leader = ""
	r.resetElectionLocked()
	if err := r.persistLocked(nil, 0); err != nil {
		r.mu.Unlock()
		return
	}
	q = r.requestLocked("vote")
	q.LastLogIndex = r.last
	q.LastLogTerm = r.lastTerm
	r.signalLocked()
	r.mu.Unlock()
	if !r.collectVotes(q, q.Term) {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.availableLocked() != nil || r.role != "candidate" || r.state.Term != q.Term {
		return
	}
	r.role = "leader"
	r.leader = r.cfg.NodeID
	if r.last == ^uint64(0) {
		r.failLocked(errors.New("weighted raft log index exhausted"))
		return
	}
	e := Entry{Index: r.last + 1, Term: r.state.Term, Kind: "noop"}
	e.Checksum = weightedEntryChecksum(e)
	if r.persistLocked([]Entry{e}, 0) != nil {
		return
	}
	for id := range r.members {
		r.next[id] = r.last + 1
		r.match[id] = 0
		r.peerVoting[id] = false
	}
	r.match[r.cfg.NodeID] = r.last
	r.peerVoting[r.cfg.NodeID] = r.state.VotingReady
	r.signalLocked()
	r.advanceCommitLocked()
	r.broadcastLocked()
}

type weightedVoteResult struct {
	id       string
	response Response
	err      error
}

func (r *Node) collectVotes(q Request, expected uint64) bool {
	r.mu.Lock()
	weight := r.members[r.cfg.NodeID].Weight
	if weight > r.total/2 {
		r.mu.Unlock()
		return true
	}
	results := make(chan weightedVoteResult, len(r.members))
	pending := 0
	for id, m := range r.members {
		if id == r.cfg.NodeID || m.Weight == 0 {
			continue
		}
		target := id
		pending++
		r.launchLocked(func() {
			ctx, cancel := context.WithTimeout(r.ctx, r.cfg.RPCTimeout)
			defer cancel()
			resp, err := r.cfg.Call(ctx, target, q)
			results <- weightedVoteResult{target, resp, err}
		})
	}
	r.mu.Unlock()
	timer := time.NewTimer(r.cfg.RPCTimeout)
	defer timer.Stop()
	for pending > 0 {
		select {
		case <-r.ctx.Done():
			return false
		case <-timer.C:
			return false
		case result := <-results:
			pending--
			r.mu.Lock()
			if result.err == nil && result.response.NodeID == result.id && result.response.ConfigHash == r.state.ConfigHash {
				if result.response.Term > r.state.Term {
					_ = r.stepDownLocked(result.response.Term)
				}
				if r.state.Term == expected && result.response.VoteGranted && ((q.Operation == "vote" && result.response.Term == q.Term) || (q.Operation == "pre_vote" && result.response.Term < q.Term)) {
					weight += r.members[result.id].Weight
				}
			}
			valid := r.availableLocked() == nil && r.state.Term == expected && r.role != "leader"
			quorum := weight > r.total/2
			r.mu.Unlock()
			if !valid {
				return false
			}
			if quorum {
				return true
			}
		}
	}
	return false
}

func (r *Node) broadcastLocked() {
	if r.role != "leader" || r.availableLocked() != nil {
		return
	}
	for id := range r.members {
		if id == r.cfg.NodeID {
			continue
		}
		if r.inflight[id] {
			if r.replicationWanted == nil {
				r.replicationWanted = make(map[string]bool, len(r.members)-1)
			}
			r.replicationWanted[id] = true
			continue
		}
		r.startPeerReplicationLocked(id)
	}
}

func (r *Node) startPeerReplicationLocked(target string) {
	term := r.state.Term
	r.inflight[target] = true
	delete(r.replicationWanted, target)
	if !r.launchLocked(func() { r.replicatePeer(target, term) }) {
		r.inflight[target] = false
	}
}

func (r *Node) replicatePeer(target string, term uint64) {
	defer func() {
		r.mu.Lock()
		if beforeRelease := r.beforeReplicationRelease; beforeRelease != nil {
			r.mu.Unlock()
			beforeRelease(target)
			r.mu.Lock()
		}
		r.inflight[target] = false
		wanted := r.replicationWanted[target]
		delete(r.replicationWanted, target)
		if wanted && r.role == "leader" && r.availableLocked() == nil {
			// Transfer only this peer. A global wake here would mark other busy
			// peers wanted and could keep idle workers waking one another.
			r.startPeerReplicationLocked(target)
		}
		r.mu.Unlock()
	}()
	// A higher snapshot floor is only a search bound for this worker, never
	// evidence for match, voting readiness, commit, or a future owner.
	var forwardFloor uint64
	for {
		r.mu.Lock()
		if r.availableLocked() != nil || r.role != "leader" || r.state.Term != term {
			r.mu.Unlock()
			return
		}
		// This request captures the latest tail/pending/commit cut under mu.
		// A later broadcast must remain queued until that work is captured.
		delete(r.replicationWanted, target)
		next := r.next[target]
		if next < 1 {
			next = 1
		}
		if next > r.last+1 {
			next = r.last + 1
		}
		if r.snapshot.Generation > 0 && next <= r.snapshot.LastIncludedIndex {
			r.mu.Unlock()
			header, file, err := r.persistedSnapshotForInstall(term)
			if err != nil {
				return
			}
			if err = r.sendSnapshotToPeer(target, term, header, file); err != nil {
				return
			}
			r.mu.Lock()
			if r.role != "leader" || r.state.Term != term {
				r.mu.Unlock()
				return
			}
			if r.next[target] <= header.LastIncludedIndex {
				r.next[target] = header.LastIncludedIndex + 1
			}
			// InstallSnapshot proves only that the follower durably restored a
			// snapshot prefix. It intentionally updates neither match nor
			// peerVoting and never calls advanceCommitLocked.
			r.mu.Unlock()
			continue
		}
		q := r.requestLocked("append")
		q.PrevLogIndex = next - 1
		if q.PrevLogIndex > 0 {
			prevTerm, err := r.termAtLocked(q.PrevLogIndex)
			if err != nil {
				r.failLocked(err)
				r.mu.Unlock()
				return
			}
			q.PrevLogTerm = prevTerm
		}
		q.LeaderCommit = r.state.Commit
		limit := r.cfg.MaxBatchBytes
		bytes := 0
		var sentPending *pendingProposal
		replicationLast := r.replicationLastLocked()
		durableLast := replicationLast
		if durableLast > r.last {
			durableLast = r.last
		}
		if next <= durableLast {
			entries, err := r.entriesRangeLocked(next, durableLast, r.cfg.MaxBatchEntries, limit-bytes)
			if err != nil {
				r.failLocked(err)
				r.mu.Unlock()
				return
			}
			for _, entry := range entries {
				q.Entries = append(q.Entries, entry)
				bytes += len(entry.Data)
			}
			next += uint64(len(entries))
		}
		if next > r.last && next <= replicationLast && len(q.Entries) < r.cfg.MaxBatchEntries {
			p := r.pending
			if len(p.batch) == 0 {
				e := p.entry
				if len(q.Entries) == 0 || len(e.Data) <= limit-bytes {
					e.Data = append([]byte(nil), e.Data...)
					q.Entries = append(q.Entries, e)
					sentPending = p
				}
			} else {
				entries := p.entries()
				pendingBytes := 0
				for _, item := range entries {
					pendingBytes += len(item.Data)
				}
				// A pending group is sent only as a complete range. Catch up
				// the durable prefix first if this request cannot fit it all.
				// A single oversized entry retains its existing exception.
				if len(q.Entries) == 0 || (len(q.Entries)+len(entries) <= r.cfg.MaxBatchEntries && pendingBytes <= limit-bytes) {
					for _, item := range entries {
						item.Data = append([]byte(nil), item.Data...)
						q.Entries = append(q.Entries, item)
					}
					sentPending = p
				}
			}
		}
		// Call borrows its request and may retain or modify its buffers. Keep
		// the exact sent range independent of that borrowed request.
		matched := q.PrevLogIndex + uint64(len(q.Entries))
		requestNext := q.PrevLogIndex + 1
		r.mu.Unlock()
		ctx, cancel := context.WithTimeout(r.ctx, r.cfg.RPCTimeout)
		resp, err := r.cfg.Call(ctx, target, q)
		cancel()
		r.mu.Lock()
		if err != nil || resp.NodeID != target || resp.ConfigHash != r.state.ConfigHash {
			r.mu.Unlock()
			return
		}
		if resp.Term > r.state.Term {
			_ = r.stepDownLocked(resp.Term)
			r.mu.Unlock()
			return
		}
		if r.role != "leader" || r.state.Term != term || resp.Term != term {
			r.mu.Unlock()
			return
		}
		if resp.Success {
			if resp.MatchIndex != matched {
				r.mu.Unlock()
				return
			}
			if matched > r.last {
				if sentPending == nil || r.pending != sentPending || matched != sentPending.tail().Index {
					r.mu.Unlock()
					return
				}
				sentPending.acks[target] = resp.VotingReady
				if err := r.tryCommitPendingLocked(); err != nil {
					r.mu.Unlock()
					return
				}
				// Without a quorum the ACK belongs only to pending. It must
				// not raise the durable match/next indexes above last.
				if r.pending != nil {
					r.mu.Unlock()
					return
				}
			} else if sentPending != nil {
				// Cancellation may have appended the entry, or another ACK
				// may have committed it, while this Call was in flight.
				// A later applied snapshot may already have reclaimed it;
				// an obsolete ACK then adds no information to that prefix.
				if matched <= r.snapshot.LastIncludedIndex {
					r.mu.Unlock()
					return
				}
				e, err := r.entryLocked(matched)
				if err != nil {
					r.failLocked(err)
					r.mu.Unlock()
					return
				}
				if e.Checksum != sentPending.tail().Checksum {
					r.mu.Unlock()
					return
				}
			}
			previousVoting := r.peerVoting[target]
			previousMatch := r.match[target]
			r.peerVoting[target] = resp.VotingReady
			if matched > r.match[target] {
				r.match[target] = matched
			}
			if r.next[target] < matched+1 {
				r.next[target] = matched + 1
			}
			if previousVoting != resp.VotingReady || previousMatch < matched {
				r.advanceCommitLocked()
			}
			more := matched < r.replicationLastLocked()
			r.mu.Unlock()
			if !more {
				return
			}
		} else {
			// Pending publication can advance next during this Call. A stale
			// rejection must not replace that newer progress.
			if r.next[target] > requestNext {
				r.mu.Unlock()
				return
			}
			hint := resp.ConflictIndex
			if hint > requestNext {
				// A follower may have compacted an already committed prefix
				// whose successful ACK we lost. Probe its floor, but do not trust
				// it as an ACK or extend the search into an uncommitted/pending
				// index. Subtraction avoids overflowing a last+1 upper bound.
				if hint-1 > r.state.Commit || hint-1 > r.last || resp.Commit < hint-1 || hint <= forwardFloor {
					r.mu.Unlock()
					return
				}
				forwardFloor = hint
				r.next[target] = hint
				r.mu.Unlock()
				continue
			}
			// Build the ordinary backtrack from the request start, not next
			// after collecting entries. Each retry must make search progress.
			candidate := requestNext - 1
			if hint > 0 && hint < candidate {
				candidate = hint
			}
			if candidate < 1 {
				candidate = 1
			}
			if candidate >= requestNext || candidate < forwardFloor {
				r.mu.Unlock()
				return
			}
			r.next[target] = candidate
			r.mu.Unlock()
		}
		if r.ctx.Err() != nil {
			return
		}
	}
}
func (r *Node) advanceCommitLocked() {
	// Keep the entire descending probe in one read transaction. Every raw
	// value is still decoded and validated through decodeEntryLocked, so this
	// only removes repeated bbolt View setup from the commit hot path; it does
	// not trust cached terms or weaken the corruption fail-closed rule.
	candidate := r.state.Commit
	err := r.db.View(func(tx *bolt.Tx) error {
		logs := tx.Bucket(weightedLogBucket)
		if logs == nil {
			return errors.New("weighted raft log bucket is missing")
		}
		for index := r.last; index > r.state.Commit; index-- {
			raw := logs.Get(weightedKey(index))
			if raw == nil {
				return fmt.Errorf("missing weighted raft index %d", index)
			}
			entry, err := r.decodeEntryLocked(index, raw)
			if err != nil {
				return err
			}
			if entry.Term != r.state.Term {
				continue
			}
			weight := uint64(0)
			for id, m := range r.members {
				if r.peerVoting[id] && r.match[id] >= index {
					weight += m.Weight
				}
			}
			if weight > r.total/2 {
				candidate = index
				break
			}
		}
		return nil
	})
	if err != nil {
		r.failLocked(err)
		return
	}
	if candidate <= r.state.Commit {
		return
	}
	r.state.Commit = candidate
	if r.persistLocked(nil, 0) != nil {
		return
	}
	r.signalLocked()
	r.notifyApply()
	r.notifyReplication()
}

// Propose serializes one command until its durable weighted-quorum commit and
// local native Apply. A timeout never rolls back a possibly committed command;
// the returned nonzero index identifies the indeterminate proposal.
func (r *Node) Propose(ctx context.Context, data []byte) (uint64, error) {
	proof, err := r.propose(ctx, 0, data, false, false)
	return proof.Index, err
}

// ProposeInTerm rejects a payload prepared under a different leadership term.
// The expected term is checked after acquiring the proposal gate and under the
// state mutex immediately before append; a stale payload never enters the WAL.
func (r *Node) ProposeInTerm(ctx context.Context, expectedTerm uint64, data []byte) (uint64, error) {
	if expectedTerm == 0 {
		return 0, ErrNotLeader
	}
	proof, err := r.propose(ctx, expectedTerm, data, false, false)
	return proof.Index, err
}

// ProposeInTermProof is ProposeInTerm with the completion state captured while
// the proposal gate and state mutex are still held. Adapters can use this proof
// instead of taking a second Status snapshot after the proposal returns.
func (r *Node) ProposeInTermProof(ctx context.Context, expectedTerm uint64, data []byte) (ProposalProof, error) {
	if expectedTerm == 0 {
		return ProposalProof{}, ErrNotLeader
	}
	return r.propose(ctx, expectedTerm, data, false, true)
}

func (r *Node) propose(ctx context.Context, expectedTerm uint64, data []byte, barrier, requireLeaderCompletion bool) (ProposalProof, error) {
	select {
	case <-ctx.Done():
		return ProposalProof{}, ctx.Err()
	case <-r.ctx.Done():
		return ProposalProof{}, ErrClosed
	case <-r.proposal:
	}
	defer func() { r.proposal <- struct{}{} }()
	return r.proposeGateHeld(ctx, expectedTerm, data, barrier, requireLeaderCompletion)
}
func (r *Node) proposeGateHeld(ctx context.Context, expectedTerm uint64, data []byte, barrier, requireLeaderCompletion bool) (ProposalProof, error) {
	r.mu.Lock()
	if err := r.availableLocked(); err != nil {
		r.mu.Unlock()
		return ProposalProof{}, err
	}
	if r.role != "leader" || expectedTerm != 0 && r.state.Term != expectedTerm {
		r.mu.Unlock()
		return ProposalProof{}, ErrNotLeader
	}
	if err := ctx.Err(); err != nil {
		r.mu.Unlock()
		return ProposalProof{}, err
	}
	if len(data) > r.cfg.MaxEntryBytes {
		r.mu.Unlock()
		return ProposalProof{}, errors.New("weighted raft proposal exceeds entry limit")
	}
	term := r.state.Term
	index := r.last + 1
	if index == 0 {
		r.failLocked(errors.New("weighted raft log index exhausted"))
		r.mu.Unlock()
		return ProposalProof{}, r.fatal
	}
	kind := "command"
	if barrier {
		kind = "noop"
	}
	entry := Entry{Index: index, Term: term, Kind: kind, Data: append([]byte(nil), data...)}
	entry.Checksum = weightedEntryChecksum(entry)
	if requireLeaderCompletion && !barrier && expectedTerm != 0 && r.state.VotingReady && r.canDeferLocalAppendLocked() &&
		r.pending == nil && r.last == r.state.Commit && r.applied == r.state.Commit {
		r.pending = &pendingProposal{entry: entry, acks: make(map[string]bool)}
		if err := r.tryCommitPendingLocked(); err != nil {
			r.mu.Unlock()
			return ProposalProof{Index: index, Term: term}, errors.Join(ErrIndeterminate, err)
		}
	} else {
		if err := r.persistLocked([]Entry{entry}, 0); err != nil {
			r.mu.Unlock()
			return ProposalProof{Index: index, Term: term}, errors.Join(ErrIndeterminate, err)
		}
		r.match[r.cfg.NodeID] = r.last
		r.peerVoting[r.cfg.NodeID] = r.state.VotingReady
	}
	r.signalLocked()
	r.advanceCommitLocked()
	r.broadcastLocked()
	for {
		if err := r.availableLocked(); err != nil {
			r.mu.Unlock()
			return ProposalProof{Index: index, Term: term}, errors.Join(ErrIndeterminate, err)
		}
		if r.applied >= index {
			e, err := r.entryLocked(index)
			if err != nil {
				r.failLocked(err)
				r.mu.Unlock()
				return ProposalProof{Index: index, Term: term}, errors.Join(ErrIndeterminate, err)
			}
			completionLeader := r.role == "leader" && r.state.Term == term
			if e.Checksum == entry.Checksum && (!barrier && !requireLeaderCompletion || completionLeader) {
				proof := ProposalProof{Index: index, Term: term, Applied: r.applied, Role: r.role, Ready: r.ready && !r.closed && r.fatal == nil}
				r.mu.Unlock()
				return proof, nil
			}
		}
		if r.role != "leader" || r.state.Term != term {
			r.mu.Unlock()
			return ProposalProof{Index: index, Term: term}, errors.Join(ErrIndeterminate, ErrNotLeader)
		}
		changed := r.changed
		r.mu.Unlock()
		select {
		case <-ctx.Done():
			r.mu.Lock()
			err := r.preservePendingLocked(entry)
			r.mu.Unlock()
			return ProposalProof{Index: index, Term: term}, errors.Join(ErrIndeterminate, ctx.Err(), err)
		case <-r.ctx.Done():
			return ProposalProof{Index: index, Term: term}, errors.Join(ErrIndeterminate, ErrClosed)
		case <-changed:
		}
		r.mu.Lock()
	}
}
