package authority

import (
	"context"
	"errors"
)

const (
	MaxTransactBatchEntries = MaxWALOnlyBatchEntries
	MaxTransactBatchBytes   = MaxWALOnlyBatchBytes
)

// TransactBatch submits one caller-planned ordered group of original commands
// through weighted Raft's explicit durable batch. It neither collects callers
// nor repeats prepare. HashiCorp and paired engines reject before prepare;
// they never emulate a batch with scalar transactions.
//
// Native domains retain their ordinary per-command Apply, Sync and Authority
// applied-watermark transactions. Only explicitly registered WAL-only ranges
// may use their existing staged path. Success waits for the whole local range;
// this is an ordered prefix, not an atomic cross-domain business transaction.
//
// A failure before Raft allocates indices returns no results and is definite
// for this group. After allocation, any error returns the planned application
// results together with ErrIndeterminate: some or all commands can still apply
// after return, so neither the whole group nor individual commands may be
// retried implicitly. Returned results are identities, not commit receipts.
func (a *Authority) TransactBatch(ctx context.Context, prepare PrepareDomainBatchFunc) ([]Result, error) {
	if err := a.acquire(ctx); err != nil {
		return nil, err
	}
	defer a.release()
	if a.migrationFenced() {
		return nil, ErrMigrationFenced
	}
	if !a.cfg.Weighted {
		return nil, ErrNotReady
	}
	r, err := a.weightedRuntime()
	if err != nil {
		return nil, err
	}
	call, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
	defer stop()
	s := a.transactStatus()
	if a.afterTransactStatus != nil {
		a.afterTransactStatus(s)
	}
	r.decorate(&s)
	if s.Role != Leader || !s.Ready || !s.Active {
		return nil, ErrNotLeader
	}
	// Activation can advance while a cancelled caller's committed FSM still
	// finishes. Never lend caller resources to prepare against a stitched cut.
	current := a.transactStatus()
	if current.Last != s.Last || current.Committed != s.Committed || current.Applied != s.Applied ||
		current.HeadHash != s.HeadHash || current.Pending != s.Pending || current.Epoch != s.Epoch ||
		current.Incarnation != s.Incarnation || r.activation.Load() != s.Activation || r.activeTerm.Load() != s.Term ||
		s.Pending || s.Last != s.Committed || s.Applied != s.Committed {
		return nil, ErrNotReady
	}
	if prepare == nil {
		return nil, errors.New("batch prepare function required")
	}
	if s.Last == ^uint64(0) {
		return nil, ErrSequence
	}
	planned, err := prepare(call, s.Last+1)
	if err != nil {
		return nil, err
	}
	if len(planned) == 0 || len(planned) > MaxTransactBatchEntries || uint64(len(planned)) > ^uint64(0)-s.Last {
		return nil, errors.New("authority proposal batch exceeds count limit or is empty")
	}
	commands := make([][]byte, len(planned))
	results := make([]Result, len(planned))
	// Registration is immutable after consensus/activation. Validate the
	// complete caller-owned plan under one read lock, then keep the encoder
	// lock-free; this removes one RWMutex pair per command without weakening
	// admission, term, quorum, Sync or RF3 boundaries.
	a.mu.RLock()
	for _, command := range planned {
		registered := command.Domain != "" && len(command.Domain) <= 128 && a.domains[command.Domain] != nil
		if !registered {
			a.mu.RUnlock()
			return nil, errors.New("batch command requires a registered authority domain")
		}
		if len(command.Payload) > a.cfg.MaxEntryBytes {
			a.mu.RUnlock()
			return nil, errors.New("authority proposal batch exceeds byte limit")
		}
	}
	a.mu.RUnlock()
	previous, total := s.HeadHash, 0
	for i, command := range planned {
		if len(command.Payload) > a.cfg.MaxEntryBytes || len(command.Payload) > MaxTransactBatchBytes-total {
			return nil, errors.New("authority proposal batch exceeds byte limit")
		}
		e := Entry{Sequence: s.Last + uint64(i) + 1, Epoch: s.Epoch, Incarnation: s.Incarnation,
			Domain: command.Domain, Payload: append([]byte(nil), command.Payload...), Previous: previous}
		e.Hash = entryHash(e)
		commands[i], err = encodeLegacyCommand(e)
		if err != nil {
			return nil, err
		}
		if len(commands[i]) > MaxTransactBatchBytes-total {
			return nil, errors.New("authority encoded proposal batch exceeds byte limit")
		}
		total += len(commands[i])
		previous = e.Hash
		results[i] = Result{e.Sequence, s.Epoch, s.Incarnation}
	}
	if err := call.Err(); err != nil {
		return nil, err
	}
	indices, err := r.engine.ProposeBatchInTerm(call, s.Term, commands)
	if err != nil {
		if len(indices) == 0 {
			return nil, authorityRaftError(err)
		}
		r.activeTerm.Store(0)
		return results, errors.Join(ErrIndeterminate, authorityRaftError(err))
	}
	v := r.engine.Status()
	if v.Role != "leader" || !v.Ready || v.Error != "" || v.Term != s.Term || r.activeTerm.Load() != s.Term || r.activation.Load() != s.Activation {
		return results, ErrIndeterminate
	}
	return results, nil
}
