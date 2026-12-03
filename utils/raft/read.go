package raft

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"
)

// ReadBarrier proves leadership using a new, nonce-bound weighted quorum round.
// It serializes with proposals and covers the complete captured local log tail,
// including earlier indeterminate commands. It never reuses a heartbeat ACK.
// The first barrier of a term may append a noop if no current-term entry is yet
// committed; steady-state reads add no log entries or native transactions.
func (r *Node) ReadBarrier(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-r.ctx.Done():
		return ErrClosed
	case <-r.proposal:
	}
	defer func() { r.proposal <- struct{}{} }()
	r.mu.Lock()
	if err := r.availableLocked(); err != nil {
		r.mu.Unlock()
		return err
	}
	if r.role != "leader" {
		r.mu.Unlock()
		return ErrNotLeader
	}
	if err := ctx.Err(); err != nil {
		r.mu.Unlock()
		return err
	}
	term, target := r.state.Term, r.last
	var targetTerm uint64
	targetTermKnown := false
	currentTermCommitted := false
	if r.state.Commit > 0 {
		commitTerm, err := r.termAtLocked(r.state.Commit)
		if err != nil {
			r.failLocked(err)
			r.mu.Unlock()
			return err
		}
		currentTermCommitted = commitTerm == term
		// When the captured tail is exactly the committed prefix, this lookup
		// already validated the term needed by the read round. Keep the value
		// only for this barrier; a later round still rechecks role and term.
		if currentTermCommitted && target == r.state.Commit {
			targetTerm = commitTerm
			targetTermKnown = true
		}
	}
	r.mu.Unlock()
	if !currentTermCommitted {
		_, err := r.proposeGateHeld(ctx, 0, nil, true, false)
		return err
	}
	for {
		ok, skipped, err := r.readQuorumRound(ctx, term, target, targetTerm, targetTermKnown)
		if err != nil {
			return err
		}
		if ok {
			return r.waitReadApplied(ctx, term, target)
		}
		r.mu.Lock()
		if err := r.availableLocked(); err != nil {
			r.mu.Unlock()
			return err
		}
		if r.role != "leader" || r.state.Term != term {
			r.mu.Unlock()
			return ErrNotLeader
		}
		// A cancelled owner from an earlier read may have retired while this
		// round was collecting its other replies. Its signal precedes this
		// lock, so checking availability and capturing changed must be one
		// operation. Only peers actually skipped by this round can trigger
		// an immediate retry; ordinary failed replies retain the backoff.
		retry := false
		for _, id := range skipped {
			if !r.readInflight[id] {
				retry = true
				break
			}
		}
		if retry {
			r.mu.Unlock()
			if err := ctx.Err(); err != nil {
				return err
			}
			continue
		}
		changed := r.changed
		r.mu.Unlock()
		timer := time.NewTimer(r.cfg.HeartbeatInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-r.ctx.Done():
			timer.Stop()
			return ErrClosed
		case <-changed:
			timer.Stop()
		case <-timer.C:
		}
	}
}
func (r *Node) readQuorumRound(parent context.Context, term, target, targetTerm uint64, targetTermKnown bool) (bool, []string, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return false, nil, err
	}
	readID := hex.EncodeToString(nonce[:])
	ctx, cancel := context.WithTimeout(parent, r.cfg.RPCTimeout)
	stopClose := context.AfterFunc(r.ctx, cancel)
	defer cancel()
	defer stopClose()
	r.mu.Lock()
	if err := r.availableLocked(); err != nil {
		r.mu.Unlock()
		return false, nil, err
	}
	if r.role != "leader" || r.state.Term != term {
		r.mu.Unlock()
		return false, nil, ErrNotLeader
	}
	weight := r.members[r.cfg.NodeID].Weight
	if weight > r.total/2 {
		r.mu.Unlock()
		return true, nil, nil
	}
	q := r.requestLocked("append")
	q.ReadID = readID
	q.PrevLogIndex = target
	q.LeaderCommit = r.state.Commit
	if target > 0 {
		if !targetTermKnown {
			var err error
			targetTerm, err = r.termAtLocked(target)
			if err != nil {
				r.failLocked(err)
				r.mu.Unlock()
				return false, nil, err
			}
		}
		q.PrevLogTerm = targetTerm
	}
	results := make(chan weightedVoteResult, len(r.members))
	pending := 0
	var skipped []string
	for id, m := range r.members {
		if id == r.cfg.NodeID || m.Weight == 0 {
			continue
		}
		if r.readInflight[id] {
			skipped = append(skipped, id)
			continue
		}
		peer := id
		r.readInflight[peer] = true
		if r.launchLocked(func() {
			response, err := r.cfg.Call(ctx, peer, q)
			r.mu.Lock()
			r.readInflight[peer] = false
			r.signalLocked()
			r.mu.Unlock()
			results <- weightedVoteResult{peer, response, err}
		}) {
			pending++
		} else {
			r.readInflight[peer] = false
		}
	}
	r.mu.Unlock()
	for pending > 0 {
		select {
		case <-ctx.Done():
			if err := parent.Err(); err != nil {
				return false, nil, err
			}
			if r.ctx.Err() != nil {
				return false, nil, ErrClosed
			}
			return false, skipped, nil
		case result := <-results:
			pending--
			r.mu.Lock()
			if err := r.availableLocked(); err != nil {
				r.mu.Unlock()
				return false, nil, err
			}
			response := result.response
			valid := result.err == nil && response.NodeID == result.id && response.ConfigHash == r.state.ConfigHash
			if valid && response.Term > r.state.Term {
				if err := r.stepDownLocked(response.Term); err != nil {
					r.mu.Unlock()
					return false, nil, err
				}
			}
			if r.role != "leader" || r.state.Term != term {
				r.mu.Unlock()
				return false, nil, ErrNotLeader
			}
			if valid && response.Term == term && response.ReadID == readID && response.Success && response.MatchIndex == target {
				previousVoting := r.peerVoting[result.id]
				previousMatch := r.match[result.id]
				r.peerVoting[result.id] = response.VotingReady
				if target > r.match[result.id] {
					r.match[result.id] = target
				}
				if response.VotingReady {
					weight += r.members[result.id].Weight
				}
				if previousVoting != response.VotingReady || previousMatch < target {
					r.advanceCommitLocked()
				}
			}
			quorum := weight > r.total/2
			r.mu.Unlock()
			if quorum {
				return true, nil, nil
			}
		}
	}
	return false, skipped, nil
}
func (r *Node) waitReadApplied(ctx context.Context, term, target uint64) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		r.mu.Lock()
		if err := r.availableLocked(); err != nil {
			r.mu.Unlock()
			return err
		}
		if r.role != "leader" || r.state.Term != term {
			r.mu.Unlock()
			return ErrNotLeader
		}
		if r.state.Commit >= target && r.applied >= target {
			r.mu.Unlock()
			return nil
		}
		changed := r.changed
		r.broadcastLocked()
		r.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-r.ctx.Done():
			return errors.Join(ErrNotReady, ErrClosed)
		case <-changed:
		}
	}
}
