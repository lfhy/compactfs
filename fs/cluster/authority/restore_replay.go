package authority

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	bolt "go.etcd.io/bbolt"
)

// ReplayDomain reconstructs an inactive, WAL-only domain state machine from
// the durable application journal. It is used by offline restore validation
// for domains which deliberately keep no second native database. All other
// domains already carry their own durable watermark and must not be replayed
// through this method because their native state has already been applied.
//
// The caller must register a fresh state machine which has not applied any
// event yet. Replay is forbidden once the authority is active or consensus has
// started; an online Raft replay owns that path instead.
func (a *Authority) ReplayDomain(ctx context.Context, domain string) error {
	if domain == "" {
		return errors.New("authority replay domain required")
	}
	if err := a.acquire(ctx); err != nil {
		return err
	}
	defer a.release()
	a.mu.RLock()
	apply := a.domains[domain]
	active, runtime := a.state.Active, a.raft
	a.mu.RUnlock()
	if apply == nil {
		return fmt.Errorf("authority domain %q not registered", domain)
	}
	if active || runtime != nil {
		return errors.New("offline domain replay requires an inactive authority before consensus starts")
	}
	status, _ := a.snapshotState()
	return a.db.View(func(tx *bolt.Tx) error {
		entries := tx.Bucket(entriesBucket)
		if entries == nil {
			return ErrSequence
		}
		for sequence := uint64(1); sequence <= status.Last; sequence++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			value := entries.Get(seqKey(sequence))
			if value == nil {
				return ErrSequence
			}
			var entry Entry
			if err := json.Unmarshal(value, &entry); err != nil {
				return err
			}
			if entry.Sequence != sequence {
				return ErrSequence
			}
			if entry.Decision != "commit" || entry.Domain != domain {
				continue
			}
			if err := apply(ctx, entry.Sequence, append([]byte(nil), entry.Payload...)); err != nil {
				return fmt.Errorf("replay authority domain %q at sequence %d: %w", domain, sequence, err)
			}
		}
		return nil
	})
}
