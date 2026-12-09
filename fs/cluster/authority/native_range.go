package authority

import (
	"context"
	"errors"
	"slices"

	"github.com/lfhy/compactfs/utils/raft"
)

// RegisterNativeRange explicitly permits one ordered pattern of native domain
// runs to share the committed and applied Authority journal transactions. Each
// domain must already be registered, no domain may be WAL-only or repeated,
// and at least one must have a NativeBatch callback. Patterns with the same
// first domain are rejected. The pattern is owned and immutable after return.
// Registration must finish before consensus starts or activation.
//
// The weighted FSM uses this contract only for a complete fresh bounded range
// whose domain runs exactly match the pattern. Singleton runs retain Apply;
// longer runs use NativeBatch when available, otherwise their original Apply
// callbacks in order. Every callback retains its original native durability
// obligation. No native Sync, Raft command, quorum or on-disk format changes.
//
// Native state may become visible after each callback; this is not cross-domain
// atomicity. A failure after the full committed journal transaction leaves the
// entire range Pending with the old Applied cut, and ordinary idempotent Apply
// must replay all entries, including native state already ahead of that cut.
// Unregistered patterns and all existing Register/TransactBatch behavior keep
// their original ordered failure prefixes. HashiCorp and paired are unchanged.
func (a *Authority) RegisterNativeRange(domains ...string) error {
	if len(domains) < 2 || len(domains) > MaxWALOnlyBatchEntries {
		return errors.New("native range requires 2..64 unique ordered domains")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return ErrClosed
	}
	if a.state.Active || a.raft != nil || a.hashicorp != nil {
		return errors.New("cannot register a native range after consensus starts or activation")
	}
	seen := make(map[string]bool, len(domains))
	hasBatch := false
	for _, domain := range domains {
		if seen[domain] || a.domains[domain] == nil || a.walOnly[domain] != nil {
			return errors.New("native range requires unique registered non-WAL-only domains")
		}
		seen[domain] = true
		hasBatch = hasBatch || a.nativeBatch[domain] != nil
	}
	if !hasBatch {
		return errors.New("native range requires a registered native batch domain")
	}
	if _, exists := a.nativeRanges[domains[0]]; exists {
		return errors.New("native range first domain already registered")
	}
	if mixed, exists := a.nativeRangeWALSuffixes[domains[0]]; exists && !slices.Equal(mixed.native, domains) {
		return errors.New("native range conflicts with a registered range/WAL suffix")
	}
	if a.nativeRanges == nil {
		a.nativeRanges = make(map[string][]string)
	}
	a.nativeRanges[domains[0]] = append([]string(nil), domains...)
	return nil
}

// nativeRangeEntries has no journal or native side effects. Any incomplete,
// malformed, old or oversized range returns to the original prefix-preserving
// adapter. Raft already verified raw index/term/checksum metadata; this layer
// independently validates each original Authority command and hash chain.
func (a *Authority) nativeRangeEntries(commands []raft.Entry) ([]Entry, Status, bool) {
	if len(commands) < 2 || len(commands) > MaxWALOnlyBatchEntries {
		return nil, Status{}, false
	}
	s := a.journalStatusApply()
	if s.Pending || s.Last != s.Committed || s.Applied != s.Committed || s.Last == ^uint64(0) {
		return nil, Status{}, false
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	if len(a.nativeRanges) == 0 {
		return nil, Status{}, false
	}
	var pattern []string
	entries := make([]Entry, 0, len(commands))
	previous, total, run := s.HeadHash, 0, 0
	for i, command := range commands {
		if len(command.Data) > MaxWALOnlyBatchBytes-total || uint64(i) >= ^uint64(0)-s.Last {
			return nil, Status{}, false
		}
		if _, recognized, _ := decodeMigrationFenceCommand(command.Data); recognized {
			return nil, Status{}, false
		}
		e, err := a.decodeWeightedEntry(command.Data)
		if err != nil || e.Decision != "" || e.Sequence != s.Last+uint64(i)+1 || e.Previous != previous ||
			a.domains[e.Domain] == nil || a.walOnly[e.Domain] != nil {
			return nil, Status{}, false
		}
		if i == 0 {
			pattern = a.nativeRanges[e.Domain]
			if len(pattern) == 0 {
				return nil, Status{}, false
			}
		} else if e.Domain != entries[i-1].Domain {
			run++
		}
		if run >= len(pattern) || e.Domain != pattern[run] {
			return nil, Status{}, false
		}
		entries = append(entries, e)
		total += len(command.Data)
		previous = e.Hash
	}
	if run != len(pattern)-1 {
		return nil, Status{}, false
	}
	return entries, s, true
}

func (a *Authority) applyNativeRange(ctx context.Context, entries []Entry, s Status) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	committed, err := a.storeCommittedRangeWithStatus(entries, s)
	if err != nil {
		return err
	}
	if _, err := a.applyNativeGroups(ctx, entries, s); err != nil {
		return err
	}
	// As in the existing native batch path, caller cancellation is not a new
	// boundary after all native callbacks succeeded. Finish the durable marker.
	return a.markAppliedRange(entries, committed)
}

// applyNativeGroups runs each contiguous native domain run with its registered
// Batch callback when it owns more than one command, otherwise with its
// original Apply. It returns the private domain frontiers; callers publish them
// only after their own completion transaction. Caller cancellation after the
// last native callback is not a boundary.
func (a *Authority) applyNativeGroups(ctx context.Context, entries []Entry, s Status) (map[string]uint64, error) {
	frontiers := cloneDomainApplied(s.DomainApplied)
	if frontiers == nil {
		frontiers = make(map[string]uint64)
	}
	for start := 0; start < len(entries); {
		end := start + 1
		for end < len(entries) && entries[end].Domain == entries[start].Domain {
			end++
		}
		domain := entries[start].Domain
		a.mu.RLock()
		apply, batch := a.domains[domain], a.nativeBatch[domain]
		a.mu.RUnlock()
		if end-start > 1 && batch != nil {
			commands := make([]BatchCommand, end-start)
			previous := frontiers[domain]
			for i, entry := range entries[start:end] {
				commands[i] = BatchCommand{Sequence: entry.Sequence, Previous: previous, Payload: entry.Payload}
				previous = entry.Sequence
			}
			if err := batch(ctx, commands); err != nil {
				return nil, err
			}
		} else {
			for _, entry := range entries[start:end] {
				if err := apply(ctx, entry.Sequence, entry.Payload); err != nil {
					return nil, err
				}
			}
		}
		frontiers[domain] = entries[end-1].Sequence
		start = end
	}
	return frontiers, nil
}
