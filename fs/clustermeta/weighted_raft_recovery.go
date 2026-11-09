package clustermeta

import (
	"context"
	"errors"
	"os"
	"path/filepath"
)

// InitializeWeightedRaft provisions the initial durable voting identity without
// starting a process. Provision every initial member once, before first start.
// It refuses an existing WAL. Runtime Open should leave Bootstrap false, so loss
// of the WAL never silently recreates a voting identity from an empty disk.
func InitializeWeightedRaft(cfg WeightedRaftConfig) error {
	if cfg.Directory == "" {
		return errors.New("weighted raft directory required")
	}
	if err := os.MkdirAll(cfg.Directory, 0700); err != nil {
		return err
	}
	path := filepath.Join(cfg.Directory, "weighted-raft.db")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	cfg.Bootstrap = true
	if cfg.Apply == nil {
		cfg.Apply = func(context.Context, uint64, uint64, []byte) error { return nil }
	}
	if cfg.Call == nil {
		cfg.Call = func(context.Context, string, WeightedRaftRequest) (WeightedRaftResponse, error) {
			return WeightedRaftResponse{}, ErrNotReady
		}
	}
	node, err := OpenWeightedRaft(cfg)
	if err != nil {
		_ = os.Remove(path)
		return err
	}
	return node.Close()
}

// recoverVoting never counts this erased identity's own weight. A majority of
// intact voters must agree on a leader/term; that leader must have committed a
// current-term entry. Only after this node has replayed that committed prefix
// can its durable voting identity be re-enabled. Losing enough voter disks to
// remove the intact weighted majority requires an explicit disaster restore.
func (r *WeightedRaft) recoverVoting() {
	defer func() { r.mu.Lock(); r.recovering = false; r.mu.Unlock() }()
	r.mu.Lock()
	if r.availableLocked() != nil || r.state.VotingReady {
		r.mu.Unlock()
		return
	}
	q := r.requestLocked("probe")
	results := make(chan weightedVoteResult, len(r.members))
	pending := 0
	for id := range r.members {
		if id == r.cfg.NodeID {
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
	ctx, cancel := context.WithTimeout(r.ctx, r.cfg.RPCTimeout)
	defer cancel()
	type groupKey struct {
		term   uint64
		leader string
	}
	groups := map[groupKey]uint64{}
	leaders := map[groupKey]WeightedRaftResponse{}
	for pending > 0 {
		select {
		case <-ctx.Done():
			return
		case result := <-results:
			pending--
			resp := result.response
			r.mu.Lock()
			valid := result.err == nil && resp.NodeID == result.id && resp.ConfigHash == r.state.ConfigHash && resp.VotingReady && resp.Term > 0
			member := r.members[result.id]
			r.mu.Unlock()
			if !valid {
				continue
			}
			key := groupKey{resp.Term, resp.LeaderID}
			if key.leader == "" || key.leader == r.cfg.NodeID {
				continue
			}
			groups[key] += member.Weight
			if resp.NodeID == resp.LeaderID && resp.Role == "leader" && resp.Commit > 0 && resp.CommitTerm == resp.Term {
				leaders[key] = resp
			}
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.availableLocked() != nil || r.state.VotingReady {
		return
	}
	for key, weight := range groups {
		leader, ok := leaders[key]
		if !ok || weight <= r.total/2 || r.state.Term != key.term || r.leader != key.leader || r.state.Commit < leader.Commit || r.applied < leader.Commit {
			continue
		}
		// An erased disk also forgot its vote. Pin the certified leader in
		// this term before restoring voting weight, so a delayed same-term
		// RequestVote cannot obtain a second vote from this physical member.
		r.state.VotedFor = key.leader
		r.state.VotingReady = true
		if r.persistLocked(nil, 0) != nil {
			return
		}
		r.resetElectionLocked()
		r.signalLocked()
		return
	}
}
