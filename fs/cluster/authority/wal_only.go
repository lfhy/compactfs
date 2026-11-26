package authority

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	bolt "go.etcd.io/bbolt"
)

// tryApplyWALOnly runs only beneath the serialized Raft apply lock. Fresh,
// stable WAL-only commands need no independent native durability edge: their
// journal entry and applied watermarks can share one synchronous transaction.
// Every other domain/prefix/decision remains on the ordinary apply path.
func (a *Authority) tryApplyWALOnly(ctx context.Context, e Entry, hook func(*bolt.Tx) error, s Status, hashValidated bool) (bool, error) {
	if e.Decision != "commit" || s.Pending || s.Last != s.Committed || s.Applied != s.Committed || e.Sequence != s.Last+1 {
		return false, nil
	}
	a.mu.RLock()
	stage := a.walOnly[e.Domain]
	a.mu.RUnlock()
	if stage == nil {
		return false, nil
	}
	if e.Previous != s.HeadHash || (!hashValidated && e.Hash != entryHash(e)) || len(e.Payload) > a.cfg.MaxEntryBytes {
		return true, ErrSequence
	}
	// Marshal the checked journal bytes before lending the read-only payload
	// to Stage. No callback can alter which command this transaction records.
	data, err := json.Marshal(e)
	if err != nil {
		return true, err
	}
	staged, stageErr := stage(ctx, e.Sequence, e.Payload)
	if stageErr == nil && (staged.Publish == nil || staged.Discard == nil) {
		stageErr = fmt.Errorf("WAL-only domain %q returned incomplete staged ownership", e.Domain)
	}
	if stageErr == nil {
		stageErr = ctx.Err()
	}
	if stageErr != nil {
		if staged.Discard != nil {
			staged.Discard()
		}
		// Raft has already decided this command. Preserve the original durable
		// committed/pending shape even when staging or cancellation prevents
		// native RAM publication; replay must still have the exact decision.
		var storeErr error
		if hashValidated {
			_, storeErr = a.storeCommittedEntryWithStatusValidated(e, s)
		} else {
			_, storeErr = a.storeCommittedEntryWithStatus(e, s)
		}
		return true, errors.Join(stageErr, storeErr)
	}
	published := false
	defer func() {
		if !published {
			staged.Discard()
		}
	}()
	s.Last, s.Committed, s.Applied = e.Sequence, e.Sequence, e.Sequence
	s.HeadHash, s.Pending = e.Hash, false
	s.DomainApplied = cloneDomainApplied(s.DomainApplied)
	if s.DomainApplied == nil {
		s.DomainApplied = make(map[string]uint64)
	}
	s.DomainApplied[e.Domain] = e.Sequence
	s = a.persistentState(s)
	if err := a.db.Update(func(tx *bolt.Tx) error {
		if err := tx.Bucket(entriesBucket).Put(seqKey(e.Sequence), data); err != nil {
			return err
		}
		if err := putState(tx, s); err != nil {
			return err
		}
		if hook != nil {
			if err := hook(tx); err != nil {
				return err
			}
		}
		if a.walOnlyCommitBefore != nil {
			return a.walOnlyCommitBefore()
		}
		return nil
	}); err != nil {
		return true, err
	}
	if a.walOnlyCommitAfter != nil {
		a.walOnlyCommitAfter()
	}
	// The durable decision must be published even if ctx was cancelled during
	// the transaction. Publish is an infallible RAM finish and releases the
	// staged lock before Authority exposes the new applied status.
	published = true
	staged.Publish()
	a.mu.Lock()
	a.state = s
	a.mu.Unlock()
	return true, nil
}
