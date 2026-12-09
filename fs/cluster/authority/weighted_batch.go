package authority

import (
	"context"
	"errors"

	"github.com/lfhy/compactfs/utils/raft"
)

const (
	// MaxWALOnlyBatchEntries and MaxWALOnlyBatchBytes bound explicit planning
	// and FSM staging. A smaller Raft configuration can reject the proposal.
	MaxWALOnlyBatchEntries = 64
	MaxWALOnlyBatchBytes   = 8 << 20
)

// TransactWALOnlyBatch submits independently encoded commands for one domain.
// It is deliberately restricted to explicitly registered WAL-only domains and
// weighted Raft; it does not speculate native database transactions or collect
// callers. Success waits for quorum durability and complete local publication.
// An indeterminate result must never be retried as a scalar transaction.
func (a *Authority) TransactWALOnlyBatch(ctx context.Context, domain string, prepare PrepareBatchFunc) ([]Result, error) {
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
	// Match ordinary Transact's admission-cut guard before resource-owning
	// preparation. Activation can change independently of the proposal gate.
	current := a.transactStatus()
	if current.Last != s.Last || current.Committed != s.Committed || current.Applied != s.Applied ||
		current.HeadHash != s.HeadHash || current.Pending != s.Pending || current.Epoch != s.Epoch ||
		current.Incarnation != s.Incarnation || r.activation.Load() != s.Activation || r.activeTerm.Load() != s.Term {
		return nil, ErrNotReady
	}
	if s.Pending || s.Last != s.Committed || s.Applied != s.Committed {
		return nil, ErrNotReady
	}
	a.mu.RLock()
	stage := a.walOnlyBatch[domain]
	a.mu.RUnlock()
	if stage == nil || prepare == nil {
		return nil, errors.New("registered WAL-only batch domain and prepare function required")
	}
	if s.Last == ^uint64(0) {
		return nil, ErrSequence
	}
	payloads, err := prepare(call, s.Last+1)
	if err != nil {
		return nil, err
	}
	if len(payloads) == 0 || len(payloads) > MaxWALOnlyBatchEntries || uint64(len(payloads)) > ^uint64(0)-s.Last {
		return nil, errors.New("WAL-only proposal batch exceeds count limit or is empty")
	}
	commands := make([][]byte, len(payloads))
	results := make([]Result, len(payloads))
	previous, total := s.HeadHash, 0
	for i, payload := range payloads {
		if len(payload) > a.cfg.MaxEntryBytes || len(payload) > MaxWALOnlyBatchBytes-total {
			return nil, errors.New("WAL-only proposal batch exceeds byte limit")
		}
		e := Entry{Sequence: s.Last + uint64(i) + 1, Epoch: s.Epoch, Incarnation: s.Incarnation, Domain: domain, Payload: append([]byte(nil), payload...), Previous: previous}
		e.Hash = entryHash(e)
		commands[i], err = encodeLegacyCommand(e)
		if err != nil {
			return nil, err
		}
		if len(commands[i]) > MaxWALOnlyBatchBytes-total {
			return nil, errors.New("WAL-only encoded proposal batch exceeds byte limit")
		}
		total += len(commands[i])
		previous = e.Hash
		results[i] = Result{e.Sequence, s.Epoch, s.Incarnation}
	}
	if err := call.Err(); err != nil {
		return nil, err
	}
	a.proposalCalls.Add(1)
	a.proposalEntries.Add(uint64(len(commands)))
	indices, err := r.engine.ProposeBatchInTerm(call, s.Term, commands)
	if err != nil {
		proposalErr := authorityRaftError(err)
		// No allocated indices means this range was refused before append.
		// An existing fatal indeterminate cause must still retire admission.
		if len(indices) == 0 && !errors.Is(proposalErr, ErrIndeterminate) {
			return nil, proposalErr
		}
		r.activeTerm.Store(0)
		return nil, errors.Join(ErrIndeterminate, proposalErr)
	}
	// The explicit primitive already waited for every local Apply and checked
	// the original durable range. As in ordinary Transact, success also belongs
	// to the original activated leader term.
	v := r.engine.Status()
	if v.Role != "leader" || !v.Ready || v.Error != "" || v.Term != s.Term || r.activeTerm.Load() != s.Term || r.activation.Load() != s.Activation {
		return nil, ErrIndeterminate
	}
	return results, nil
}

// applyNativeBatch coalesces a fresh contiguous native-domain range after the
// original commands were individually committed by Raft. The Authority journal
// records the committed cut once, the native callback persists and syncs the
// complete range once, and only then is Applied advanced. This changes neither
// command bytes nor the acknowledgement edge: a caller still observes success
// only after quorum commit, complete native durability and the applied marker.
func (a *Authority) applyNativeBatch(ctx context.Context, entries []Entry, batch NativeBatchApplyFunc, s Status) error {
	if batch == nil || len(entries) < 2 {
		return errors.New("native apply batch requires a batch function and at least two commands")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	committed, err := a.storeCommittedRangeWithStatus(entries, s)
	if err != nil {
		return err
	}
	commands := make([]BatchCommand, len(entries))
	previous := uint64(0)
	if s.DomainApplied != nil {
		previous = s.DomainApplied[entries[0].Domain]
	}
	for i, entry := range entries {
		commands[i] = BatchCommand{Sequence: entry.Sequence, Previous: previous, Payload: entry.Payload}
		previous = entry.Sequence
	}
	if err := batch(ctx, commands); err != nil {
		// The entire range is already durably committed and remains Pending.
		// Raft fails closed and replay retries the idempotent native range.
		return err
	}
	return a.markAppliedRange(entries, committed)
}

// applyWeightedBatch consumes only the bounded, checksum-verified committed
// commands supplied by Raft. Native domains, aborts and already applied ranges
// retain ordered scalar semantics. A malformed later command cannot suppress
// the valid earlier prefix; the returned count is exactly the published prefix.
func (a *Authority) applyWeightedBatch(ctx context.Context, commands []raft.Entry) (int, error) {
	a.raftApplyMu.Lock()
	defer a.raftApplyMu.Unlock()
	if entries, status, ok := a.nativeRangeWALSuffixEntries(commands); ok {
		n, err := a.applyNativeRangeWALSuffix(ctx, entries, status)
		if err != nil {
			return n, err
		}
		return n, nil
	}
	if entries, status, ok := a.nativeWALSuffixEntries(commands); ok {
		return a.applyNativeWALSuffix(ctx, entries, status)
	}
	if entries, status, ok := a.nativeRangeEntries(commands); ok {
		if err := a.applyNativeRange(ctx, entries, status); err != nil {
			// No Authority Applied prefix is published until the entire opted-in
			// range finishes. Native callbacks may be ahead and replay is scalar.
			return 0, err
		}
		return len(entries), nil
	}
	for done := 0; done < len(commands); {
		if command, recognized, err := decodeMigrationFenceCommand(commands[done].Data); recognized {
			if err != nil {
				return done, err
			}
			entry := commands[done]
			if err := a.applyMigrationFenceCommand(ctx, command, migrationFenceControlMetadata{Index: entry.Index, Term: entry.Term, PayloadSHA256: migrationFencePayloadDigest(entry.Data)}, nil); err != nil {
				return done, err
			}
			done++
			if done == len(commands) {
				return done, nil
			}
			continue
		}
		if command, recognized, err := decodeDeletionFenceCommand(commands[done].Data); recognized {
			if err != nil {
				return done, err
			}
			entry := commands[done]
			if err := a.applyDeletionFenceCommand(ctx, command, deletionFenceControlMetadata{Index: entry.Index, Term: entry.Term, PayloadSHA256: migrationFencePayloadDigest(entry.Data)}, nil); err != nil {
				return done, err
			}
			done++
			if done == len(commands) {
				return done, nil
			}
			continue
		}
		if command, recognized, err := decodeServingDrainCommand(commands[done].Data); recognized {
			if err != nil {
				return done, err
			}
			entry := commands[done]
			if err := a.applyServingDrainCommand(ctx, command, servingDrainControlMetadata{Index: entry.Index, Term: entry.Term, PayloadSHA256: migrationFencePayloadDigest(entry.Data)}, nil); err != nil {
				return done, err
			}
			done++
			if done == len(commands) {
				return done, nil
			}
			continue
		}
		first, err := a.decodeWeightedEntry(commands[done].Data)
		if err != nil {
			return done, err
		}
		if done+1 == len(commands) {
			if err := a.applyWeightedEntryLocked(ctx, first); err != nil {
				return done, err
			}
			return done + 1, nil
		}
		s := a.journalStatusApply()
		a.mu.RLock()
		stage := a.walOnlyBatch[first.Domain]
		nativeBatch := a.nativeBatch[first.Domain]
		a.mu.RUnlock()
		fresh := (stage != nil || nativeBatch != nil) && first.Decision == "" && !s.Pending && s.Last == s.Committed && s.Applied == s.Committed &&
			first.Sequence == s.Last+1 && first.Previous == s.HeadHash
		group := []Entry{first}
		total := len(commands[done].Data)
		if fresh && total <= MaxWALOnlyBatchBytes {
			previous := first
			for next := done + 1; next < len(commands) && len(group) < MaxWALOnlyBatchEntries; next++ {
				if len(commands[next].Data) > MaxWALOnlyBatchBytes-total {
					break
				}
				e, err := a.decodeWeightedEntry(commands[next].Data)
				if err != nil || e.Decision != "" || e.Domain != first.Domain || e.Sequence != previous.Sequence+1 || e.Previous != previous.Hash {
					break
				}
				group = append(group, e)
				total += len(commands[next].Data)
				previous = e
			}
		}
		if len(group) == 1 {
			if err := a.applyWeightedEntryLocked(ctx, first); err != nil {
				return done, err
			}
		} else if stage != nil {
			if err := a.applyWALOnlyBatch(ctx, group, stage, s); err != nil {
				return done, err
			}
		} else {
			if err := a.applyNativeBatch(ctx, group, nativeBatch, s); err != nil {
				return done, err
			}
		}
		done += len(group)
		if done == len(commands) {
			return done, nil
		}
	}
	return 0, nil
}
