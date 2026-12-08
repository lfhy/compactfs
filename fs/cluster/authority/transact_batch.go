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
	results, _, err := a.transactBatch(ctx, prepare, false)
	return results, err
}

// TransactBatchWithPostCommitProof has TransactBatch's exact commit/error
// contract and may additionally return one proof of the successful weighted
// range's applied cut. A nil proof leaves the transaction successful but means
// callers must retain their normal fresh-read and native-durability path.
func (a *Authority) TransactBatchWithPostCommitProof(ctx context.Context, prepare PrepareDomainBatchFunc) ([]Result, *PostCommitProof, error) {
	return a.transactBatch(ctx, prepare, true)
}

func (a *Authority) transactBatch(ctx context.Context, prepare PrepareDomainBatchFunc, mint bool) ([]Result, *PostCommitProof, error) {
	if err := a.acquire(ctx); err != nil {
		return nil, nil, err
	}
	defer a.release()
	if a.migrationFenced() {
		return nil, nil, ErrMigrationFenced
	}
	if !a.cfg.Weighted {
		return nil, nil, ErrNotReady
	}
	r, err := a.weightedRuntime()
	if err != nil {
		return nil, nil, err
	}
	call, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
	defer stop()
	s := a.transactStatus()
	if a.afterTransactStatus != nil {
		a.afterTransactStatus(s)
	}
	r.decorate(&s)
	if s.Role != Leader || !s.Ready || !s.Active {
		return nil, nil, ErrNotLeader
	}
	// Activation can advance while a cancelled caller's committed FSM still
	// finishes. Never lend caller resources to prepare against a stitched cut.
	current := a.transactStatus()
	if current.Last != s.Last || current.Committed != s.Committed || current.Applied != s.Applied ||
		current.HeadHash != s.HeadHash || current.Pending != s.Pending || current.Epoch != s.Epoch ||
		current.Incarnation != s.Incarnation || r.activation.Load() != s.Activation || r.activeTerm.Load() != s.Term ||
		s.Pending || s.Last != s.Committed || s.Applied != s.Committed {
		return nil, nil, ErrNotReady
	}
	if prepare == nil {
		return nil, nil, errors.New("batch prepare function required")
	}
	if s.Last == ^uint64(0) {
		return nil, nil, ErrSequence
	}
	planned, err := prepare(call, s.Last+1)
	if err != nil {
		return nil, nil, err
	}
	if len(planned) == 0 || len(planned) > MaxTransactBatchEntries || uint64(len(planned)) > ^uint64(0)-s.Last {
		return nil, nil, errors.New("authority proposal batch exceeds count limit or is empty")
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
			return nil, nil, errors.New("batch command requires a registered authority domain")
		}
		if len(command.Payload) > a.cfg.MaxEntryBytes {
			a.mu.RUnlock()
			return nil, nil, errors.New("authority proposal batch exceeds byte limit")
		}
	}
	a.mu.RUnlock()
	previous, total := s.HeadHash, 0
	var tail Entry
	for i, command := range planned {
		if len(command.Payload) > a.cfg.MaxEntryBytes || len(command.Payload) > MaxTransactBatchBytes-total {
			return nil, nil, errors.New("authority proposal batch exceeds byte limit")
		}
		e := Entry{Sequence: s.Last + uint64(i) + 1, Epoch: s.Epoch, Incarnation: s.Incarnation,
			Domain: command.Domain, Payload: append([]byte(nil), command.Payload...), Previous: previous}
		e.Hash = entryHash(e)
		commands[i], err = encodeLegacyCommand(e)
		if err != nil {
			return nil, nil, err
		}
		if len(commands[i]) > MaxTransactBatchBytes-total {
			return nil, nil, errors.New("authority encoded proposal batch exceeds byte limit")
		}
		total += len(commands[i])
		previous = e.Hash
		tail = e
		results[i] = Result{e.Sequence, s.Epoch, s.Incarnation}
	}
	if err := call.Err(); err != nil {
		return nil, nil, err
	}
	a.proposalCalls.Add(1)
	a.proposalEntries.Add(uint64(len(commands)))
	indices, err := r.engine.ProposeBatchInTerm(call, s.Term, commands)
	if err != nil {
		if len(indices) == 0 {
			return nil, nil, authorityRaftError(err)
		}
		r.activeTerm.Store(0)
		return results, nil, errors.Join(ErrIndeterminate, authorityRaftError(err))
	}
	v := r.engine.Status()
	if v.Role != "leader" || !v.Ready || v.Error != "" || v.Term != s.Term || r.activeTerm.Load() != s.Term || r.activation.Load() != s.Activation {
		return results, nil, ErrIndeterminate
	}
	var proof *PostCommitProof
	if mint && validPostCommitBatchRange(results, indices) {
		proof = a.newBatchPostCommitProof(ctx, r, results[0].Sequence, results[len(results)-1].Sequence,
			indices[0], indices[len(indices)-1], tail)
	}
	return results, proof, nil
}

func validPostCommitBatchRange(results []Result, indices []uint64) bool {
	if len(results) == 0 || len(results) != len(indices) {
		return false
	}
	for i := range results {
		if results[i].Sequence == 0 || indices[i] == 0 {
			return false
		}
		if i != 0 && (results[i].Sequence != results[i-1].Sequence+1 || indices[i] != indices[i-1]+1) {
			return false
		}
	}
	return true
}
