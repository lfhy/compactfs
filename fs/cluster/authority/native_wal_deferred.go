package authority

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	bolt "go.etcd.io/bbolt"
)

// EnableDeferredNativeWALJournal opts the explicitly registered native/WAL
// suffix paths into one Authority durability transaction per fresh range. The
// native domain still applies and Syncs in its original order, and the WAL-only
// suffix is still staged before publication. Only the local journal entry write
// is deferred until the final applied-state transaction.
//
// Raft has already durably committed every command on a quorum. A crash before
// the final transaction leaves the previous applied cut persisted; restart
// replays the original committed commands and every domain Apply is already
// required to be idempotent. A failed native/Stage path still journals the
// committed range (and any durable native prefix) before returning, so a live
// process retains the existing Pending shape. This mode never disables a native
// Sync, Authority state Sync, Raft fsync, RF3, lease/fencing/CAS or the
// acknowledgement edge.
func (a *Authority) EnableDeferredNativeWALJournal() error {
	if a == nil {
		return errors.New("deferred native/WAL journal requires an open authority")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return ErrClosed
	}
	if !a.cfg.Weighted || a.state.Active || a.raft != nil || a.hashicorp != nil {
		return errors.New("deferred native/WAL journal requires weighted pre-consensus registration")
	}
	a.deferNativeWALJournal = true
	return nil
}

func (a *Authority) deferredNativeWALJournalEnabled() bool {
	if a == nil {
		return false
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.deferNativeWALJournal
}

// deferredCommittedRange validates the exact fresh command chain and returns
// the journal bytes plus the committed/Pending status without writing either
// one. Marking Pending in memory before native Apply blocks a concurrent
// proposal from planning against a cut whose native state is still moving.
func (a *Authority) deferredCommittedRange(entries []Entry, s Status) ([][]byte, Status, error) {
	if len(entries) < 2 || len(entries) > MaxWALOnlyBatchEntries {
		return nil, Status{}, ErrSequence
	}
	if s.Pending || s.Last != s.Committed || s.Applied != s.Committed || s.Last == ^uint64(0) {
		return nil, Status{}, ErrSequence
	}
	data := make([][]byte, len(entries))
	baseLast := s.Last
	for i := range entries {
		e := entries[i]
		if e.Decision != "" || e.Sequence != baseLast+uint64(i)+1 || e.Previous != s.HeadHash ||
			e.Hash != entryHash(e) || len(e.Payload) > a.cfg.MaxEntryBytes {
			return nil, Status{}, fmt.Errorf("%w: deferred range entry %d is not a fresh contiguous command (decision=%q seq=%d previous=%q hashOK=%t payload=%d)", ErrSequence, e.Sequence, e.Decision, e.Sequence, e.Previous, e.Hash == entryHash(e), len(e.Payload))
		}
		e.Decision = "commit"
		encoded, err := json.Marshal(e)
		if err != nil {
			return nil, Status{}, err
		}
		data[i] = encoded
		s.Last, s.Committed, s.HeadHash = e.Sequence, e.Sequence, e.Hash
	}
	s.Pending = true
	return data, s, nil
}

func (a *Authority) markDeferredApplyPending() {
	a.mu.Lock()
	s := a.state
	s.Pending = true
	a.state = s
	a.mu.Unlock()
}

// persistDeferredRange writes the original decided journal entries and one
// Authority status in a single transaction, then publishes that status to RAM.
// The optional hook remains inside the transaction so a test can prove the
// rollback boundary. A hook or commit failure publishes nothing.
func (a *Authority) persistDeferredRange(entries []Entry, data [][]byte, state Status, hook func(*bolt.Tx) error) error {
	if len(entries) != len(data) || len(entries) == 0 {
		return ErrSequence
	}
	state = a.persistentState(state)
	if err := a.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(entriesBucket)
		for i := range entries {
			if err := bucket.Put(seqKey(entries[i].Sequence), data[i]); err != nil {
				return err
			}
		}
		if err := putState(tx, state); err != nil {
			return err
		}
		if hook != nil {
			return hook(tx)
		}
		return nil
	}); err != nil {
		return err
	}
	if a.afterJournalTxBeforeRAM != nil {
		a.afterJournalTxBeforeRAM()
	}
	a.mu.Lock()
	a.state = state
	a.mu.Unlock()
	return nil
}

func deferredAppliedStatus(committed Status, applied uint64, frontiers map[string]uint64) Status {
	state := committed
	state.Applied = applied
	state.Pending = state.Last != applied
	state.DomainApplied = cloneDomainApplied(frontiers)
	return state
}

func deferredFrontiers(base Status) map[string]uint64 {
	frontiers := cloneDomainApplied(base.DomainApplied)
	if frontiers == nil {
		frontiers = make(map[string]uint64)
	}
	return frontiers
}

func (a *Authority) deferredCommitHook() func(*bolt.Tx) error {
	if a.walOnlyCommitBefore == nil {
		return nil
	}
	return func(*bolt.Tx) error { return a.walOnlyCommitBefore() }
}

func (a *Authority) applyNativeWALSuffixDeferred(ctx context.Context, entries []Entry, s Status) (int, error) {
	data, committed, err := a.deferredCommittedRange(entries, s)
	if err != nil {
		return 0, err
	}
	a.markDeferredApplyPending()
	first := entries[0]
	a.mu.RLock()
	apply := a.domains[first.Domain]
	stage, stageBatch := a.walOnly[entries[1].Domain], a.walOnlyBatch[entries[1].Domain]
	a.mu.RUnlock()
	if apply == nil || stage == nil {
		persistErr := a.persistDeferredRange(entries, data, committed, nil)
		return 0, errors.Join(errors.New("native/WAL suffix domain is not registered"), persistErr)
	}
	if err := apply(ctx, first.Sequence, first.Payload); err != nil {
		persistErr := a.persistDeferredRange(entries, data, committed, nil)
		return 0, errors.Join(err, persistErr)
	}
	frontiers := deferredFrontiers(s)
	frontiers[first.Domain] = first.Sequence
	applied := deferredAppliedStatus(committed, first.Sequence, frontiers)
	finishPrefix := func(cause error) (int, error) {
		if persistErr := a.persistDeferredRange(entries, data, applied, nil); persistErr != nil {
			return 0, errors.Join(cause, persistErr)
		}
		return 1, cause
	}
	commands := make([]BatchCommand, len(entries)-1)
	for i, entry := range entries[1:] {
		commands[i] = BatchCommand{Sequence: entry.Sequence, Payload: entry.Payload}
	}
	var staged StagedApply
	if len(commands) == 1 {
		staged, err = stage(ctx, commands[0].Sequence, commands[0].Payload)
	} else {
		staged, err = stageBatch(ctx, commands)
	}
	if err == nil && (staged.Publish == nil || staged.Discard == nil) {
		err = fmt.Errorf("WAL-only domain %q returned incomplete staged ownership", entries[1].Domain)
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		if staged.Discard != nil {
			staged.Discard()
		}
		return finishPrefix(err)
	}
	published := false
	defer func() {
		if !published {
			staged.Discard()
		}
	}()
	last := entries[len(entries)-1]
	frontiers[last.Domain] = last.Sequence
	complete := deferredAppliedStatus(committed, last.Sequence, frontiers)
	err = a.persistDeferredRange(entries, data, complete, a.deferredCommitHook())
	if err != nil {
		published = true // the owner is finished by Discard, not Publish
		staged.Discard()
		return finishPrefix(err)
	}
	if a.walOnlyCommitAfter != nil {
		a.walOnlyCommitAfter()
	}
	published = true
	staged.Publish()
	return len(entries), nil
}

func (a *Authority) applyNativeRangeWALSuffixDeferred(ctx context.Context, entries []Entry, status Status) (int, error) {
	if len(entries) == 0 {
		return 0, ErrSequence
	}
	a.mu.RLock()
	registered := a.nativeRangeWALSuffixes[entries[0].Domain]
	a.mu.RUnlock()
	if len(registered.native) == 0 || len(entries) == 0 {
		return 0, ErrSequence
	}
	split := len(entries)
	for split > 0 && entries[split-1].Domain == registered.wal {
		split--
	}
	if split == 0 || split >= len(entries) {
		return 0, ErrSequence
	}
	data, committed, err := a.deferredCommittedRange(entries, status)
	if err != nil {
		return 0, err
	}
	a.markDeferredApplyPending()
	frontiers, err := a.applyNativeGroups(ctx, entries[:split], status)
	if err != nil {
		persistErr := a.persistDeferredRange(entries, data, committed, nil)
		return 0, errors.Join(err, persistErr)
	}
	applied := deferredAppliedStatus(committed, entries[split-1].Sequence, frontiers)
	finishPrefix := func(cause error) (int, error) {
		if persistErr := a.persistDeferredRange(entries, data, applied, nil); persistErr != nil {
			return 0, errors.Join(cause, persistErr)
		}
		return split, cause
	}
	if err := ctx.Err(); err != nil {
		return finishPrefix(err)
	}
	suffix := entries[split:]
	commands := make([]BatchCommand, len(suffix))
	for i, entry := range suffix {
		commands[i] = BatchCommand{Sequence: entry.Sequence, Payload: entry.Payload}
	}
	a.mu.RLock()
	stage, stageBatch := a.walOnly[registered.wal], a.walOnlyBatch[registered.wal]
	a.mu.RUnlock()
	var staged StagedApply
	if len(commands) == 1 {
		staged, err = stage(ctx, commands[0].Sequence, commands[0].Payload)
	} else {
		staged, err = stageBatch(ctx, commands)
	}
	if err == nil && (staged.Publish == nil || staged.Discard == nil) {
		err = fmt.Errorf("WAL-only suffix domain %q returned incomplete staged ownership", registered.wal)
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		if staged.Discard != nil {
			staged.Discard()
		}
		return finishPrefix(err)
	}
	published := false
	defer func() {
		if !published {
			staged.Discard()
		}
	}()
	last := entries[len(entries)-1]
	frontiers[last.Domain] = last.Sequence
	complete := deferredAppliedStatus(committed, last.Sequence, frontiers)
	err = a.persistDeferredRange(entries, data, complete, a.deferredCommitHook())
	if err != nil {
		published = true
		staged.Discard()
		return finishPrefix(err)
	}
	if a.walOnlyCommitAfter != nil {
		a.walOnlyCommitAfter()
	}
	published = true
	staged.Publish()
	return len(entries), nil
}
