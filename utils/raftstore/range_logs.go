package raftstore

import (
	"context"
	"errors"
	"fmt"

	"github.com/hashicorp/raft"
	bolt "go.etcd.io/bbolt"
)

// RangeLogs reads the complete inclusive interval [first, last] in one owned
// database transaction. Missing entries fail; this method never infers snapshot
// coverage. All returned log data belongs to the caller. The limits charge each
// stored key and raw JSON value before decoding, with Observe's hard caps.
// Only the selected interval is checked, not the rest of the store layout or
// its configuration, commit status, FSM, snapshots, leadership or quorum.
//
// The caller retains Store lifecycle ownership until return and must not race
// Close. Cancellation is checked before and during the transaction, but cannot
// interrupt bbolt transaction acquisition. Every error returns a nil slice.
func (s *Store) RangeLogs(ctx context.Context, first, last uint64, limits ObservationLimits) ([]raft.Log, error) {
	if ctx == nil {
		return nil, errors.New("raftstore: nil range context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limits.Records == 0 || limits.Records > MaxObservationRecords || limits.Bytes == 0 || limits.Bytes > MaxObservationBytes {
		return nil, fmt.Errorf("%w: invalid range bounds", ErrObservationLimit)
	}
	if first == 0 || last < first {
		return nil, fmt.Errorf("%w: invalid log interval [%d,%d]", ErrObservationState, first, last)
	}
	// Avoid both range-size overflow and allocating before the record bound.
	if last-first >= limits.Records {
		return nil, fmt.Errorf("%w: log interval exceeds record bound", ErrObservationLimit)
	}
	if s == nil {
		return nil, errClosed
	}
	var logs []raft.Log
	var used uint64
	err := s.tx(true, func(tx *bolt.Tx) error {
		bucket := tx.Bucket(logsBucket)
		if bucket == nil {
			return fmt.Errorf("%w: missing logs bucket", ErrObservationState)
		}
		for index := first; ; index++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			key := logKey(index)
			raw := bucket.Get(key)
			if bucket.Bucket(key) != nil {
				return fmt.Errorf("%w: nested bucket at log %d", ErrObservationState, index)
			}
			if raw == nil {
				return fmt.Errorf("%w: index %d", raft.ErrLogNotFound, index)
			}
			keyBytes, valueBytes := uint64(len(key)), uint64(len(raw))
			if keyBytes > limits.Bytes-used || valueBytes > limits.Bytes-used-keyBytes {
				return fmt.Errorf("%w: log %d raw bytes", ErrObservationLimit, index)
			}
			used += keyBytes + valueBytes
			log, err := decodeObservedLog(raw)
			if err != nil {
				return fmt.Errorf("%w: log %d: %w", ErrObservationState, index, err)
			}
			if log.Index != index || log.Term == 0 || log.Type > raft.LogConfiguration {
				return fmt.Errorf("%w: log %d index/term/type", ErrObservationState, index)
			}
			logs = append(logs, log)
			if index == last {
				return ctx.Err()
			}
		}
	})
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return logs, nil
}
