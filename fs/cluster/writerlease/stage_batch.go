package writerlease

import (
	"context"
	"fmt"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

// stageBatchApply borrows mu once for a fresh, same-domain committed range.
// Validation changes only the bounded private map. Publish swaps that complete
// state after the journal transaction; Discard releases the original state.
// Committed Apply deliberately ignores the proposal caller's cancellation.
func (m *Manager) stageBatchApply(_ context.Context, commands []authority.BatchCommand) (authority.StagedApply, error) {
	if len(commands) == 0 || len(commands) > MaxAcquireBatch {
		return authority.StagedApply{}, fmt.Errorf("%w: invalid lease apply batch length", ErrInvalid)
	}
	events := make([]event, len(commands))
	for i, command := range commands {
		if command.Sequence == 0 || i > 0 && (commands[i-1].Sequence == ^uint64(0) || command.Sequence != commands[i-1].Sequence+1) {
			return authority.StagedApply{}, fmt.Errorf("%w: noncontiguous lease apply batch", ErrInvalid)
		}
		var err error
		events[i], err = decodeLeaseEvent(command.Payload)
		if err != nil {
			return authority.StagedApply{}, err
		}
	}
	m.mu.Lock()
	if commands[0].Sequence <= m.state.applied {
		m.mu.Unlock()
		return authority.StagedApply{}, fmt.Errorf("%w: lease apply batch is not fresh", ErrInvalid)
	}
	leases, fence, epoch := cloneState(m.state)
	virtual := state{leases: leases, fence: fence, epoch: epoch, applied: m.state.applied}
	for i, e := range events {
		delta, err := m.stageLeaseDelta(virtual, e)
		if err != nil {
			m.mu.Unlock()
			return authority.StagedApply{}, err
		}
		publishLeaseDelta(&virtual, delta, e, commands[i].Sequence)
	}
	return authority.StagedApply{
		Publish: func() {
			m.state = virtual
			m.mu.Unlock()
		},
		Discard: m.mu.Unlock,
	}, nil
}
