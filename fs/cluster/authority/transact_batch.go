package authority

import (
	"context"
	"errors"
	"fmt"
	"time"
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

// TransactBatchHinted is TransactBatch for a prepare callback that must be
// invoked at most once. domains is a conservative superset of every Authority
// domain the callback can return. The collector checks those hints under its
// gate before calling prepare, so a caller that shares a domain with an earlier
// caller in the same collection is refused without invoking prepare and can be
// retried alone. A planned command outside the declared hints is a definite
// planning error and is never proposed.
func (a *Authority) TransactBatchHinted(ctx context.Context, domains []string, prepare PrepareDomainBatchFunc) ([]Result, error) {
	results, _, err := a.transactBatchHinted(ctx, domains, prepare, false)
	return results, err
}

// TransactBatchWithPostCommitProofHinted is the exact-proof form of
// TransactBatchHinted. The proof and error contract is unchanged.
func (a *Authority) TransactBatchWithPostCommitProofHinted(ctx context.Context, domains []string, prepare PrepareDomainBatchFunc) ([]Result, *PostCommitProof, error) {
	return a.transactBatchHinted(ctx, domains, prepare, true)
}

// batchCaller is one caller-owned ordered command plan. Grouping another
// caller's plan into the same proposal never merges their identities: each
// plan keeps its own contiguous sequences, entries, results and error outcome.
// ctx is the caller's own request context; nil means the coalescer's group
// context owns the deadline alone.
type batchCaller struct {
	ctx     context.Context
	prepare PrepareDomainBatchFunc
	mint    bool
	// domains is the caller-declared conservative domain superset. When it is
	// non-empty, the collector can refuse a shared-domain caller before calling
	// prepare; an empty hint keeps the legacy prepare-first path.
	domains []string
}

// batchCallerOutcome is returned per caller, in submission order. results and
// proof are identities/diagnostics, never a durable confirmation by themselves.
type batchCallerOutcome struct {
	results []Result
	proof   *PostCommitProof
	err     error
}

func (a *Authority) transactBatch(ctx context.Context, prepare PrepareDomainBatchFunc, mint bool) ([]Result, *PostCommitProof, error) {
	if group := a.groupCommit(); group != nil {
		return group.submit(ctx, prepare, mint)
	}
	out := a.transactBatchMany(ctx, []batchCaller{{ctx: ctx, prepare: prepare, mint: mint}})
	return out[0].results, out[0].proof, out[0].err
}

func (a *Authority) transactBatchHinted(ctx context.Context, domains []string, prepare PrepareDomainBatchFunc, mint bool) ([]Result, *PostCommitProof, error) {
	if group := a.groupCommit(); group != nil {
		return group.submitHinted(ctx, domains, prepare, mint)
	}
	out := a.transactBatchMany(ctx, []batchCaller{{ctx: ctx, prepare: prepare, mint: mint, domains: domains}})
	return out[0].results, out[0].proof, out[0].err
}

// transactBatchMany proposes one weighted Raft range carrying every command of
// every caller whose plan was accepted. Each caller's commands stay contiguous
// and in its own order, and every caller receives only after the whole range
// applied locally. A caller whose prepare fails or whose ctx expired before the
// proposal is dropped alone with its definite error; it never takes the other
// callers' proposal down. Once the range is proposed every included caller is
// covered by the ordinary indeterminate contract.
func (a *Authority) transactBatchMany(ctx context.Context, callers []batchCaller) []batchCallerOutcome {
	out := make([]batchCallerOutcome, len(callers))
	if len(callers) == 0 {
		return out
	}
	failAll := func(err error) []batchCallerOutcome {
		for i := range out {
			out[i].err = err
		}
		return out
	}
	if err := a.acquire(ctx); err != nil {
		return failAll(err)
	}
	defer a.release()
	if a.migrationFenced() {
		return failAll(ErrMigrationFenced)
	}
	if !a.cfg.Weighted {
		return failAll(ErrNotReady)
	}
	r, err := a.weightedRuntime()
	if err != nil {
		return failAll(err)
	}
	deadline := time.Now().Add(a.cfg.ReplicationTimeout)
	s := a.transactStatus()
	if a.afterTransactStatus != nil {
		a.afterTransactStatus(s)
	}
	r.decorate(&s)
	if s.Role != Leader || !s.Ready || !s.Active {
		return failAll(ErrNotLeader)
	}
	// Activation can advance while a cancelled caller's committed FSM still
	// finishes. Never lend caller resources to prepare against a stitched cut.
	current := a.transactStatus()
	if current.Last != s.Last || current.Committed != s.Committed || current.Applied != s.Applied ||
		current.HeadHash != s.HeadHash || current.Pending != s.Pending || current.Epoch != s.Epoch ||
		current.Incarnation != s.Incarnation || r.activation.Load() != s.Activation || r.activeTerm.Load() != s.Term ||
		s.Pending || s.Last != s.Committed || s.Applied != s.Committed {
		return failAll(ErrNotReady)
	}
	if s.Last == ^uint64(0) {
		return failAll(ErrSequence)
	}

	type placement struct {
		caller int
		first  int
		count  int
	}
	base := s.Last + 1
	previous, total := s.HeadHash, 0
	commands := make([][]byte, 0, MaxTransactBatchEntries)
	entries := make([]Entry, 0, MaxTransactBatchEntries)
	placements := make([]placement, 0, len(callers))
	usedDomains := make(map[string]struct{}, MaxTransactBatchEntries)
	for i := range callers {
		c := &callers[i]
		if c.prepare == nil {
			out[i].err = errors.New("batch prepare function required")
			continue
		}
		if c.ctx != nil {
			if err := c.ctx.Err(); err != nil {
				out[i].err = err
				continue
			}
		}
		hinted := make(map[string]struct{}, len(c.domains))
		if len(c.domains) > 0 {
			conflict := false
			for _, domain := range c.domains {
				if domain == "" {
					out[i].err = errors.New("authority domain hint is empty")
					conflict = true
					break
				}
				if _, duplicate := hinted[domain]; duplicate {
					out[i].err = errors.New("authority domain hint is duplicated")
					conflict = true
					break
				}
				if _, used := usedDomains[domain]; used {
					out[i].err = ErrGroupCommitDomainConflict
					conflict = true
					break
				}
				hinted[domain] = struct{}{}
			}
			if conflict {
				continue
			}
		}
		call, cancel := prepareContext(c.ctx, deadline)
		planned, err := c.prepare(call, base)
		cancel()
		if err != nil {
			out[i].err = err
			continue
		}
		if c.ctx != nil {
			if err := c.ctx.Err(); err != nil {
				out[i].err = err
				continue
			}
		}
		if len(planned) == 0 || len(planned) > MaxTransactBatchEntries || uint64(len(planned)) > ^uint64(0)-base ||
			len(commands)+len(planned) > MaxTransactBatchEntries {
			out[i].err = errors.New("authority proposal batch exceeds count limit or is empty")
			continue
		}
		// Registration is immutable after consensus/activation. Validate the
		// caller's complete plan under one read lock, then keep the encoder
		// lock-free; this removes one RWMutex pair per command without weakening
		// admission, term, quorum, Sync or RF3 boundaries.
		var invalid error
		a.mu.RLock()
		for _, command := range planned {
			registered := command.Domain != "" && len(command.Domain) <= 128 && a.domains[command.Domain] != nil
			if !registered {
				invalid = errors.New("batch command requires a registered authority domain")
				break
			}
			if len(hinted) > 0 {
				if _, declared := hinted[command.Domain]; !declared {
					invalid = fmt.Errorf("batch command domain %q was not declared before prepare", command.Domain)
					break
				}
			}
			if len(command.Payload) > a.cfg.MaxEntryBytes {
				invalid = errors.New("authority proposal batch exceeds byte limit")
				break
			}
		}
		a.mu.RUnlock()
		if invalid != nil {
			out[i].err = invalid
			continue
		}
		// Domain prepare reads the applied state. Two callers sharing a domain
		// in one range would both plan from the same pre-range state, so the
		// first application invalidates the second plan. Refuse the later caller
		// before any of its commands is encoded; it is a definite pre-proposal
		// error and can retry in its own range. Disjoint-domain callers still
		// merge. Threading planned domain state between prepares is the open
		// follow-up that would lift this restriction.
		//
		// The reservation is only taken after this caller's commands all
		// encoded, so a caller refused later in this loop (byte limit, hash
		// failure) cannot squat on domains it never contributes to the range.
		conflict := false
		callerDomains := make(map[string]struct{}, len(planned))
		for _, command := range planned {
			if _, seen := usedDomains[command.Domain]; seen {
				conflict = true
				break
			}
			callerDomains[command.Domain] = struct{}{}
		}
		if conflict {
			out[i].err = ErrGroupCommitDomainConflict
			continue
		}
		start, savedTotal, savedPrevious := len(commands), total, previous
		results := make([]Result, 0, len(planned))
		for j, command := range planned {
			if len(command.Payload) > a.cfg.MaxEntryBytes || len(command.Payload) > MaxTransactBatchBytes-total {
				invalid = errors.New("authority proposal batch exceeds byte limit")
				break
			}
			e := Entry{Sequence: base + uint64(j), Epoch: s.Epoch, Incarnation: s.Incarnation,
				Domain: command.Domain, Payload: append([]byte(nil), command.Payload...), Previous: previous}
			e.Hash = entryHash(e)
			encoded, err := encodeLegacyCommand(e)
			if err != nil {
				invalid = err
				break
			}
			if len(encoded) > MaxTransactBatchBytes-total {
				invalid = errors.New("authority encoded proposal batch exceeds byte limit")
				break
			}
			total += len(encoded)
			previous = e.Hash
			commands = append(commands, encoded)
			entries = append(entries, e)
			results = append(results, Result{e.Sequence, s.Epoch, s.Incarnation})
		}
		if invalid != nil {
			commands, entries, total, previous = commands[:start], entries[:start], savedTotal, savedPrevious
			out[i].err = invalid
			continue
		}
		for domain := range callerDomains {
			usedDomains[domain] = struct{}{}
		}
		placements = append(placements, placement{caller: i, first: start, count: len(planned)})
		base += uint64(len(planned))
	}
	if len(placements) == 0 {
		return out
	}

	call, cancel := prepareContext(ctx, deadline)
	defer cancel()
	if err := call.Err(); err != nil {
		for _, p := range placements {
			out[p.caller].err = err
		}
		return out
	}
	a.proposalCalls.Add(1)
	a.proposalEntries.Add(uint64(len(commands)))
	indices, err := r.engine.ProposeBatchInTerm(call, s.Term, commands)
	if err != nil {
		if len(indices) == 0 {
			failure := authorityRaftError(err)
			for _, p := range placements {
				out[p.caller].err = failure
			}
			return out
		}
		r.activeTerm.Store(0)
		failure := errors.Join(ErrIndeterminate, authorityRaftError(err))
		for _, p := range placements {
			out[p.caller].results = resultsRange(entries, p.first, p.count)
			out[p.caller].err = failure
		}
		return out
	}
	v := r.engine.Status()
	if v.Role != "leader" || !v.Ready || v.Error != "" || v.Term != s.Term || r.activeTerm.Load() != s.Term || r.activation.Load() != s.Activation {
		for _, p := range placements {
			out[p.caller].results = resultsRange(entries, p.first, p.count)
			out[p.caller].err = ErrIndeterminate
		}
		return out
	}
	for _, p := range placements {
		out[p.caller].results = resultsRange(entries, p.first, p.count)
	}
	// Only the caller that owns the range tail can carry an exact applied-range
	// proof; an earlier caller's sub-range cut cannot satisfy the strict tail
	// equality check, so it keeps a nil proof and its normal sync fallback.
	tail := placements[len(placements)-1]
	if callers[tail.caller].mint && validPostCommitBatchRange(out[tail.caller].results, indices) {
		results := out[tail.caller].results
		out[tail.caller].proof = a.newBatchPostCommitProof(ctx, r, results[0].Sequence, results[len(results)-1].Sequence,
			indices[len(indices)-len(results)], indices[len(indices)-1], entries[len(entries)-len(results):])
	}
	return out
}

func resultsRange(entries []Entry, first, count int) []Result {
	results := make([]Result, count)
	for i := 0; i < count; i++ {
		e := entries[first+i]
		results[i] = Result{Sequence: e.Sequence, Epoch: e.Epoch, Incarnation: e.Incarnation}
	}
	return results
}

// prepareContext bounds one caller's prepare to the group deadline without
// letting any sibling's cancellation abort the shared proposal.
func prepareContext(ctx context.Context, deadline time.Time) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithDeadline(ctx, deadline)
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
