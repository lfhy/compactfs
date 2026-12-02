package raft

import (
	"context"
	"errors"
	"sort"
)

type capabilityProbeResult struct {
	id       string
	response Response
	err      error
}

// AllVoterCapabilityBarrier obtains a fresh capability response from every
// configured positive-weight voter, including the local voter. It never uses
// weighted quorum arithmetic: every voter must answer with the exact requested
// capability set in the expected term. A missing capability field, an older
// peer that rejects the operation, a timeout, or any identity/term mismatch
// fails closed after all launched calls have returned.
//
// expectedTerm must be a non-zero term captured by the caller's fresh
// leadership barrier. The method does not cache responses or retain a
// capability result after it returns.
func (r *Node) AllVoterCapabilityBarrier(ctx context.Context, expectedTerm uint64, wanted []Capability) error {
	return r.allVoterCapabilityBarrier(ctx, expectedTerm, wanted, false)
}

// AllVoterRequiredCapabilitiesBarrier has the same fresh all-voter identity,
// term and lifecycle checks as AllVoterCapabilityBarrier, but permits additional
// advertised capabilities. Every required name must have the exact version;
// old or malformed advertisements still fail closed.
func (r *Node) AllVoterRequiredCapabilitiesBarrier(ctx context.Context, expectedTerm uint64, required []Capability) error {
	return r.allVoterCapabilityBarrier(ctx, expectedTerm, required, true)
}

func (r *Node) allVoterCapabilityBarrier(ctx context.Context, expectedTerm uint64, wanted []Capability, requiredSubset bool) error {
	if expectedTerm == 0 {
		return ErrNotLeader
	}
	wanted, err := normalizeCapabilities(wanted)
	if err != nil || wanted == nil {
		if err != nil {
			return err
		}
		return ErrCapabilityMismatch
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	r.mu.Lock()
	if err := r.availableLocked(); err != nil {
		r.mu.Unlock()
		return err
	}
	if r.role != "leader" || r.state.Term != expectedTerm {
		r.mu.Unlock()
		return ErrNotLeader
	}
	localID := r.cfg.NodeID
	request := r.requestLocked(CapabilityProbeOperation)
	request.Term = expectedTerm
	voters := make([]string, 0, len(r.members))
	for id, member := range r.members {
		if member.Weight > 0 {
			voters = append(voters, id)
		}
	}
	sort.Strings(voters)
	results := make(chan capabilityProbeResult, len(voters))
	responses := make(map[string]capabilityProbeResult, len(voters))
	responses[localID] = capabilityProbeResult{id: localID, response: r.capabilityResponseLocked()}
	probeCtx, cancel := context.WithTimeout(ctx, r.cfg.RPCTimeout)
	stopClose := context.AfterFunc(r.ctx, cancel)
	pending := 0
	for _, id := range voters {
		if id == localID {
			continue
		}
		target := id
		pending++
		if !r.launchLocked(func() {
			response, callErr := r.cfg.Call(probeCtx, target, request)
			results <- capabilityProbeResult{id: target, response: response, err: callErr}
		}) {
			results <- capabilityProbeResult{id: target, err: ErrClosed}
		}
	}
	r.mu.Unlock()

	// Always consume every launched result. In particular, one unsupported
	// voter must not let a healthy majority return before the remaining voter
	// has been checked.
	for pending > 0 {
		result := <-results
		pending--
		responses[result.id] = result
	}
	cancel()
	stopClose()

	var highestTerm uint64
	for _, result := range responses {
		if result.response.Term > highestTerm {
			highestTerm = result.response.Term
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if highestTerm > r.state.Term {
		if err := r.stepDownLocked(highestTerm); err != nil {
			return err
		}
		return ErrNotLeader
	}
	if err := r.availableLocked(); err != nil {
		return err
	}
	if r.role != "leader" || r.state.Term != expectedTerm {
		return ErrNotLeader
	}
	for _, id := range voters {
		result, ok := responses[id]
		if !ok || result.err != nil {
			if result.err != nil && errors.Is(result.err, context.Canceled) && ctx.Err() != nil {
				return errors.Join(ErrCapabilityMismatch, ctx.Err())
			}
			return ErrCapabilityMismatch
		}
		response := result.response
		if response.NodeID != id || response.ConfigHash != r.state.ConfigHash ||
			response.Term != expectedTerm || !response.VotingReady ||
			response.CapabilityVersion != CapabilityVersion {
			return ErrCapabilityMismatch
		}
		advertised, normalizeErr := normalizeCapabilities(response.Capabilities)
		if normalizeErr != nil || (!requiredSubset && !capabilitiesEqual(advertised, wanted)) ||
			(requiredSubset && !capabilitiesInclude(advertised, wanted)) {
			return ErrCapabilityMismatch
		}
	}
	return nil
}
