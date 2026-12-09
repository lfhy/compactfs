package authority

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

// RegisterNativeWALSuffix opts one native command followed by a contiguous
// WAL-only domain run into a shared completion transaction. Registration is
// explicit, weighted-only and immutable before consensus starts. It does not
// extend RegisterNativeRange or permit native domains to become WAL-only.
//
// The native command is first journaled as committed/Pending and its original
// Apply must finish native Sync. Only afterward is the WAL suffix staged. One
// synchronous Authority transaction then marks the native command Applied and
// stores/applies the original suffix entries, before publishing staged RAM.
// Native and WAL state are not atomically visible across their databases.
// Failures retain the ordinary ordered prefix and scalar replay boundaries.
func (a *Authority) RegisterNativeWALSuffix(nativeDomain, walDomain string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return ErrClosed
	}
	if !a.cfg.Weighted || a.state.Active || a.raft != nil || a.hashicorp != nil {
		return errors.New("native/WAL suffix requires weighted pre-consensus registration")
	}
	if nativeDomain == walDomain || a.domains[nativeDomain] == nil || a.walOnly[nativeDomain] != nil ||
		a.walOnly[walDomain] == nil || a.walOnlyBatch[walDomain] == nil {
		return errors.New("native/WAL suffix requires a native domain and a registered WAL-only batch domain")
	}
	if _, exists := a.nativeWALSuffixes[nativeDomain]; exists {
		return errors.New("native/WAL suffix first domain already registered")
	}
	if a.nativeWALSuffixes == nil {
		a.nativeWALSuffixes = make(map[string]string)
	}
	a.nativeWALSuffixes[nativeDomain] = walDomain
	return nil
}

// Only an entire fresh bounded exact slice qualifies. Old/pending, incomplete,
// mixed, aborted, malformed or oversized slices keep the original adapter.
func (a *Authority) nativeWALSuffixEntries(commands []raft.Entry) ([]Entry, Status, bool) {
	if len(commands) < 2 || len(commands) > MaxWALOnlyBatchEntries {
		return nil, Status{}, false
	}
	s := a.journalStatusApply()
	if s.Pending || s.Last != s.Committed || s.Applied != s.Committed || s.Last == ^uint64(0) {
		return nil, Status{}, false
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	if len(a.nativeWALSuffixes) == 0 {
		return nil, Status{}, false
	}
	entries := make([]Entry, len(commands))
	previous, total, suffix := s.HeadHash, 0, ""
	for i, command := range commands {
		if len(command.Data) > MaxWALOnlyBatchBytes-total || uint64(i) >= ^uint64(0)-s.Last {
			return nil, Status{}, false
		}
		if _, recognized, _ := decodeMigrationFenceCommand(command.Data); recognized {
			return nil, Status{}, false
		}
		e, err := a.decodeWeightedEntry(command.Data)
		if err != nil || e.Decision != "" || e.Sequence != s.Last+uint64(i)+1 || e.Previous != previous {
			return nil, Status{}, false
		}
		if i == 0 {
			suffix = a.nativeWALSuffixes[e.Domain]
			if suffix == "" {
				return nil, Status{}, false
			}
		} else if e.Domain != suffix {
			return nil, Status{}, false
		}
		entries[i] = e
		total += len(command.Data)
		previous = e.Hash
	}
	return entries, s, true
}

// applyNativeWALSuffix runs beneath raftApplyMu and returns the same published
// prefix on error as the original native-then-WAL adapter. In particular, a
// failed suffix cannot erase a native prefix that already applied and synced.
func (a *Authority) applyNativeWALSuffix(ctx context.Context, entries []Entry, s Status) (int, error) {
	if a.deferredNativeWALJournalEnabled() {
		return a.applyNativeWALSuffixDeferred(ctx, entries, s)
	}
	first := entries[0]
	first.Decision = "commit"
	committed, err := a.storeCommittedEntryWithStatusValidated(first, s)
	if err != nil {
		return 0, err
	}
	a.mu.RLock()
	apply := a.domains[first.Domain]
	stage, stageBatch := a.walOnly[entries[1].Domain], a.walOnlyBatch[entries[1].Domain]
	a.mu.RUnlock()
	if err := apply(ctx, first.Sequence, first.Payload); err != nil {
		return 0, err
	}
	// Private only: Authority must not expose native Applied before a durable
	// completion transaction. Copy the borrowed DomainApplied map first.
	applied := committed
	applied.Applied, applied.Pending = first.Sequence, false
	applied.DomainApplied = cloneDomainApplied(committed.DomainApplied)
	if applied.DomainApplied == nil {
		applied.DomainApplied = make(map[string]uint64)
	}
	applied.DomainApplied[first.Domain] = first.Sequence
	finishPrefix := func(cause error) (int, error) {
		if err := a.saveStateTx(applied, nil); err != nil {
			return 0, errors.Join(cause, err)
		}
		return 1, cause
	}
	// Own canonical original bytes before lending payloads to Stage.
	data := make([][]byte, len(entries)-1)
	commands := make([]BatchCommand, len(entries)-1)
	for i, entry := range entries[1:] {
		entry.Decision = "commit"
		data[i], err = json.Marshal(entry)
		if err != nil {
			return finishPrefix(err)
		}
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
		count, prefixErr := finishPrefix(err)
		if count == 0 {
			return count, prefixErr
		}
		// Match ordinary WAL-only Stage failure: retain every original decided
		// suffix entry as committed/Pending, without publishing lease RAM.
		state := applied
		for _, entry := range entries[1:] {
			entry.Decision = "commit"
			state, err = a.storeCommittedEntryWithStatusValidated(entry, state)
			if err != nil {
				return count, errors.Join(prefixErr, err)
			}
		}
		return count, prefixErr
	}
	published := false
	defer func() {
		if !published {
			staged.Discard()
		}
	}()
	last := entries[len(entries)-1]
	complete := applied
	complete.Last, complete.Committed, complete.Applied = last.Sequence, last.Sequence, last.Sequence
	complete.HeadHash, complete.Pending = last.Hash, false
	complete.DomainApplied = cloneDomainApplied(applied.DomainApplied)
	complete.DomainApplied[last.Domain] = last.Sequence
	complete = a.persistentState(complete)
	err = a.db.Update(func(tx *bolt.Tx) error {
		for i, entry := range entries[1:] {
			if err := tx.Bucket(entriesBucket).Put(seqKey(entry.Sequence), data[i]); err != nil {
				return err
			}
		}
		if err := putState(tx, complete); err != nil {
			return err
		}
		if a.walOnlyCommitBefore != nil {
			return a.walOnlyCommitBefore()
		}
		return nil
	})
	if err != nil {
		// Release Stage before the recovery-prefix transaction. A rolled-back
		// WAL completion must retain the original successful native prefix.
		published = true // the owner is finished by Discard, not Publish
		staged.Discard()
		return finishPrefix(err)
	}
	if a.walOnlyCommitAfter != nil {
		a.walOnlyCommitAfter()
	}
	// After durability, cancellation cannot suppress the infallible transfer.
	published = true
	staged.Publish()
	a.mu.Lock()
	a.state = complete
	a.mu.Unlock()
	return len(entries), nil
}
