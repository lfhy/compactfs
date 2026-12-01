package writerlease

import (
	"context"
	"encoding/json"
	"errors"
	"sync"

	"github.com/lfhy/compactfs/fs/cluster"
)

// PreparedAcquire is one writer-lease acquisition planned for an ordered
// Authority range. The caller must hold the shared Authority gate while calling
// PrepareAcquire and submit Payload immediately after any dependent command.
// The lease becomes visible only when the registered WAL-only FSM applies that
// exact command; there is no separate RAM publish.
type PreparedAcquire struct {
	record   Record
	payload  []byte
	sequence uint64

	mu sync.Mutex
}

func (p *PreparedAcquire) Record() Record {
	if p == nil {
		return Record{}
	}
	return p.record
}

// Payload returns an owned copy only after Bind fixed its exact sequence. An
// unbound plan cannot accidentally enter an unordered scalar proposal.
func (p *PreparedAcquire) Payload() []byte {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sequence == 0 {
		return nil
	}
	return append([]byte(nil), p.payload...)
}

// Bind fixes the exact Authority sequence of this acquisition command. The
// coordinator calls it inside the shared TransactBatch prepare callback, after
// binding the preceding create command. Payload cannot be submitted unbound.
func (p *PreparedAcquire) Bind(sequence uint64) error {
	if p == nil || sequence == 0 {
		return errors.New("invalid prepared writerlease sequence")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sequence != 0 {
		if p.sequence == sequence {
			return nil
		}
		return errors.New("prepared writerlease sequence mismatch")
	}
	p.sequence = sequence
	return nil
}

// PrepareAcquire plans against the current applied lease state without proposing
// anything. It exists for ordered range callers that must also create the file
// referenced by this lease. It never calls Authority recursively and never
// installs RAM before the command is applied.
func (m *Manager) PrepareAcquire(ctx context.Context, req Request) (*PreparedAcquire, error) {
	if m == nil || m.authority == nil {
		return nil, errors.New("writerlease manager is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	req, err := normalize(req)
	if err != nil {
		return nil, err
	}
	if req.ID == "" {
		req.ID, err = cluster.NewSecret()
		if err != nil {
			return nil, err
		}
	}
	now := m.now()
	m.mu.RLock()
	leases, fence, epoch := cloneState(m.state)
	m.mu.RUnlock()
	e, err := planAcquisition(state{leases: leases, fence: fence, epoch: epoch}, req, now, m.max)
	if err != nil {
		return nil, err
	}
	payload, err := json.Marshal(e)
	if err != nil {
		return nil, err
	}
	if len(payload) == 0 {
		return nil, errors.New("prepared writerlease acquisition has an empty payload")
	}
	return &PreparedAcquire{record: e.Record, payload: append([]byte(nil), payload...)}, nil
}
