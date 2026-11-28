package authority

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	bolt "go.etcd.io/bbolt"
)

// applyWALOnlyBatch runs under raftApplyMu after every original command's
// identity and contiguous chain have been validated. It is not a new journal
// record: the transaction writes each canonical, independently replayable Entry.
func (a *Authority) applyWALOnlyBatch(ctx context.Context, entries []Entry, stage StageBatchApplyFunc, s Status) error {
	data := make([][]byte, len(entries))
	commands := make([]BatchCommand, len(entries))
	for i := range entries {
		entries[i].Decision = "commit"
		var err error
		data[i], err = json.Marshal(entries[i])
		if err != nil {
			return err
		}
		commands[i] = BatchCommand{Sequence: entries[i].Sequence, Payload: entries[i].Payload}
	}
	staged, err := stage(ctx, commands)
	if err == nil && (staged.Publish == nil || staged.Discard == nil) {
		err = fmt.Errorf("WAL-only batch domain %q returned incomplete staged ownership", entries[0].Domain)
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		if staged.Discard != nil {
			staged.Discard()
		}
		// The whole original range is already Raft-decided. Retain the exact
		// committed/pending journal shape; no domain mutation is published. The
		// ordinary replay path can then rebuild each independent original entry.
		var storeErr error
		for _, e := range entries {
			s, storeErr = a.storeCommittedEntryWithStatusValidated(e, s)
			if storeErr != nil {
				break
			}
		}
		return errors.Join(err, storeErr)
	}
	published := false
	defer func() {
		if !published {
			staged.Discard()
		}
	}()
	last := entries[len(entries)-1]
	s.Last, s.Committed, s.Applied = last.Sequence, last.Sequence, last.Sequence
	s.HeadHash, s.Pending = last.Hash, false
	s.DomainApplied = cloneDomainApplied(s.DomainApplied)
	if s.DomainApplied == nil {
		s.DomainApplied = make(map[string]uint64)
	}
	s.DomainApplied[last.Domain] = last.Sequence
	s = a.persistentState(s)
	if err := a.db.Update(func(tx *bolt.Tx) error {
		for i, e := range entries {
			if err := tx.Bucket(entriesBucket).Put(seqKey(e.Sequence), data[i]); err != nil {
				return err
			}
		}
		if err := putState(tx, s); err != nil {
			return err
		}
		if a.walOnlyCommitBefore != nil {
			return a.walOnlyCommitBefore()
		}
		return nil
	}); err != nil {
		return err
	}
	if a.walOnlyCommitAfter != nil {
		a.walOnlyCommitAfter()
	}
	// Once durable, cancellation cannot prevent this infallible ownership
	// transfer. Readers see either the old domain or the fully published range.
	published = true
	staged.Publish()
	a.mu.Lock()
	a.state = s
	a.mu.Unlock()
	return nil
}
