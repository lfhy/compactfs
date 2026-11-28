package raft

import (
	"context"
	"errors"
	"fmt"
)

// applyBatchLocked enters and returns with applyMu and mu held. first has
// already passed WAL validation and the applied-frontier check. The remaining
// prefetched entries still require individual validation; a bad later entry
// must not prevent the valid prefix from reaching the state machine.
func (r *Node) applyBatchLocked(ctx context.Context, first Entry, pending []rawApplyEntry) (int, error) {
	firstIndex := first.Index
	first.Data = append([]byte(nil), first.Data...)
	entries := []Entry{first}
	used := len(first.Data)
	var validationErr error
	for _, raw := range pending {
		if len(entries) >= r.cfg.MaxBatchEntries {
			break
		}
		if raw.index != firstIndex+uint64(len(entries)) || raw.index > r.state.Commit {
			validationErr = ErrSequence
			break
		}
		var entry Entry
		var err error
		if raw.decoded != nil {
			entry = *raw.decoded
		} else {
			entry, err = r.decodeEntryLocked(raw.index, raw.raw)
		}
		if err != nil {
			validationErr = err
			break
		}
		if entry.Kind != "command" || len(entry.Data) > r.cfg.MaxBatchBytes-used {
			break
		}
		entry.Data = append([]byte(nil), entry.Data...)
		entries = append(entries, entry)
		used += len(entry.Data)
	}
	count := len(entries)
	r.mu.Unlock()
	applied, err := r.cfg.ApplyBatch(ctx, entries)
	r.mu.Lock()
	// The callback owns entries, including their identity fields. Advance only
	// from the validated scalar cut captured before lending it those values.
	if applied < 0 || applied > count {
		return count, errors.Join(err, fmt.Errorf("weighted raft batch Apply returned invalid prefix %d of %d", applied, count))
	}
	if err == nil && applied != count {
		err = fmt.Errorf("weighted raft batch Apply returned incomplete prefix %d of %d without an error", applied, count)
	}
	if applied > 0 {
		last := firstIndex + uint64(applied) - 1
		if r.applied+1 != firstIndex || r.state.Commit < last {
			return count, fmt.Errorf("weighted raft batch apply prefix changed at index %d", firstIndex)
		}
		r.applied = last
		r.signalLocked()
	}
	return count, errors.Join(err, validationErr)
}
