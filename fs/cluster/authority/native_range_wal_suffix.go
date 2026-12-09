package authority

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

// nativeRangeWALSuffix is one explicit ordered pattern: complete runs of native
// domains followed by a contiguous run of exactly one WAL-only batch domain.
// It is immutable after registration and keyed by the first native domain.
type nativeRangeWALSuffix struct {
	native []string
	wal    string
}

// RegisterNativeRangeWALSuffix opts one complete native range followed by a
// contiguous WAL-only batch run into a single Authority completion. The native
// range keeps its original per-domain Apply/Sync obligation; the WAL suffix is
// staged only after every native callback finishes, and both are marked Applied
// by one Authority transaction before the staged WAL state becomes visible.
//
// This is the mixed counterpart of RegisterNativeRange. WAL-only domains remain
// forbidden inside the native pattern, and the suffix may only occupy the tail.
// Registration is explicit, weighted-only and immutable before consensus.
//
// A failure before the completion transaction retains the committed/Pending
// journal shape. Native state may already be ahead; ordinary idempotent scalar
// Apply replays every original entry. No native Sync, Raft command, wire format
// or snapshot format changes.
func (a *Authority) RegisterNativeRangeWALSuffix(nativeDomains []string, walDomain string) error {
	if len(nativeDomains) < 2 || len(nativeDomains) >= MaxWALOnlyBatchEntries {
		return errors.New("native range/WAL suffix requires 2..63 unique native domains")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return ErrClosed
	}
	if !a.cfg.Weighted || a.state.Active || a.raft != nil || a.hashicorp != nil {
		return errors.New("native range/WAL suffix requires weighted pre-consensus registration")
	}
	seen := make(map[string]bool, len(nativeDomains))
	hasBatch := false
	for _, domain := range nativeDomains {
		if seen[domain] || a.domains[domain] == nil || a.walOnly[domain] != nil {
			return errors.New("native range/WAL suffix requires unique registered non-WAL-only native domains")
		}
		seen[domain] = true
		hasBatch = hasBatch || a.nativeBatch[domain] != nil
	}
	if !hasBatch {
		return errors.New("native range/WAL suffix requires a registered native batch domain")
	}
	if walDomain == "" || seen[walDomain] || a.walOnly[walDomain] == nil || a.walOnlyBatch[walDomain] == nil {
		return errors.New("native range/WAL suffix requires a registered WAL-only batch suffix domain")
	}
	first := nativeDomains[0]
	if native, exists := a.nativeRanges[first]; exists && !slices.Equal(native, nativeDomains) {
		return errors.New("native range/WAL suffix conflicts with a registered native range")
	}
	if _, exists := a.nativeWALSuffixes[first]; exists {
		return errors.New("native range/WAL suffix first domain already registered")
	}
	if _, exists := a.nativeRangeWALSuffixes[first]; exists {
		return errors.New("native range/WAL suffix first domain already registered")
	}
	if a.nativeRangeWALSuffixes == nil {
		a.nativeRangeWALSuffixes = make(map[string]nativeRangeWALSuffix)
	}
	a.nativeRangeWALSuffixes[first] = nativeRangeWALSuffix{
		native: append([]string(nil), nativeDomains...),
		wal:    walDomain,
	}
	return nil
}

// nativeRangeWALSuffixEntries has no journal or native side effects. Only a
// complete fresh bounded slice with the exact registered native runs followed
// by at least one WAL suffix command qualifies. Any other shape keeps the
// original prefix-preserving scalar adapter.
func (a *Authority) nativeRangeWALSuffixEntries(commands []raft.Entry) ([]Entry, Status, bool) {
	if len(commands) < 3 || len(commands) > MaxWALOnlyBatchEntries {
		return nil, Status{}, false
	}
	s := a.journalStatusApply()
	if s.Pending || s.Last != s.Committed || s.Applied != s.Committed || s.Last == ^uint64(0) {
		return nil, Status{}, false
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	if len(a.nativeRangeWALSuffixes) == 0 {
		return nil, Status{}, false
	}
	var registered nativeRangeWALSuffix
	entries := make([]Entry, len(commands))
	previous, total, run, sawWAL := s.HeadHash, 0, 0, false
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
			registered = a.nativeRangeWALSuffixes[e.Domain]
			if len(registered.native) == 0 || len(registered.native) >= len(commands) || a.walOnly[e.Domain] != nil {
				return nil, Status{}, false
			}
		}
		if i > 0 && e.Domain != entries[i-1].Domain {
			if e.Domain == registered.wal {
				sawWAL = true
			} else {
				if sawWAL {
					return nil, Status{}, false
				}
				run++
			}
		}
		if e.Domain == registered.wal {
			sawWAL = true
		} else {
			if sawWAL || run >= len(registered.native) || e.Domain != registered.native[run] ||
				a.domains[e.Domain] == nil || a.walOnly[e.Domain] != nil {
				return nil, Status{}, false
			}
		}
		entries[i] = e
		total += len(command.Data)
		previous = e.Hash
	}
	if !sawWAL || run != len(registered.native)-1 {
		return nil, Status{}, false
	}
	return entries, s, true
}

// applyNativeRangeWALSuffix runs beneath raftApplyMu. The whole Raft-decided
// range is journaled as one committed/Pending prefix, the native part applies
// and syncs in its original order, and only then is the WAL-only tail staged.
// A final Authority transaction publishes the complete applied cut before the
// staged RAM state becomes visible. On a native failure no applied prefix is
// published. On a suffix failure the natively durable prefix is published and
// the untouched suffix entries remain committed/Pending for scalar replay.
func (a *Authority) applyNativeRangeWALSuffix(ctx context.Context, entries []Entry, status Status) (int, error) {
	if a.deferredNativeWALJournalEnabled() {
		return a.applyNativeRangeWALSuffixDeferred(ctx, entries, status)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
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
	committed, err := a.storeCommittedRangeWithStatus(entries, status)
	if err != nil {
		return 0, err
	}
	frontiers, err := a.applyNativeGroups(ctx, entries[:split], status)
	if err != nil {
		return 0, err
	}
	// The native prefix is natively durable but no Authority Applied prefix may
	// be published until the suffix staging outcome is known.
	finishPrefix := func(cause error) (int, error) {
		applied := committed
		applied.Applied, applied.Pending = entries[split-1].Sequence, true
		applied.DomainApplied = cloneDomainApplied(frontiers)
		if applied.DomainApplied == nil {
			applied.DomainApplied = make(map[string]uint64)
		}
		if saveErr := a.saveStateTx(applied, nil); saveErr != nil {
			return 0, errors.Join(cause, saveErr)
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
	complete := committed
	complete.Last, complete.Committed, complete.Applied = last.Sequence, last.Sequence, last.Sequence
	complete.HeadHash, complete.Pending = last.Hash, false
	complete.DomainApplied = cloneDomainApplied(frontiers)
	if complete.DomainApplied == nil {
		complete.DomainApplied = make(map[string]uint64)
	}
	for _, entry := range suffix {
		complete.DomainApplied[entry.Domain] = entry.Sequence
	}
	complete = a.persistentState(complete)
	err = a.db.Update(func(tx *bolt.Tx) error {
		if err := putState(tx, complete); err != nil {
			return err
		}
		if a.walOnlyCommitBefore != nil {
			return a.walOnlyCommitBefore()
		}
		return nil
	})
	if err != nil {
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
