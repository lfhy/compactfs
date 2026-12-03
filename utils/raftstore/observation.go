package raftstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"

	"github.com/hashicorp/raft"
	bolt "go.etcd.io/bbolt"
)

const (
	ObservationVersion    uint32 = 1
	MaxObservationRecords        = 65536
	MaxObservationBytes          = 64 << 20
)

var (
	ErrObservationLimit = errors.New("raftstore: observation limit exceeded")
	ErrObservationState = errors.New("raftstore: invalid observed state")
)

// ObservationLimits are mandatory scan limits. Bytes counts the lengths of
// every stored key and value, before decoding or copying; Records counts all
// three buckets together. Neither field may be zero or exceed the hard cap.
type ObservationLimits struct {
	Records uint64
	Bytes   uint64
}

type StableRecord struct {
	Key   []byte
	Value []byte
}

type Uint64Record struct {
	Key   []byte
	Value uint64
}

// Observation is one local, transaction-consistent logical store image. All
// slices are owned by the caller. Logs contains the actual persisted records
// in index order; holes are retained, never treated as a covered prefix.
// Snapshots, configuration identity, commit/applied indexes, leadership and
// quorum are not observed here. SHA256 binds a versioned canonical encoding of
// all three buckets. Bytes reports raw encoding size and is not independently
// bound by that logical digest; this is not a file-byte hash or a signature of
// this mutable result struct. Neither digest nor observation authorizes serving.
type Observation struct {
	Version uint32
	Records uint64
	Bytes   uint64
	Stable  []StableRecord
	Uint64  []Uint64Record
	Logs    []raft.Log
	SHA256  string
}

// Observe captures all fixed store buckets through the already owned database
// handle in one read transaction. The caller must retain store lifecycle
// ownership until it returns: do not race Store.Close against this method.
// Context cancellation is checked before starting, for every record and before
// success. It cannot interrupt bbolt waiting to acquire a transaction/OS lock.
// Every error returns a zero Observation, including cancellation after reads.
func (s *Store) Observe(ctx context.Context, limits ObservationLimits) (Observation, error) {
	var zero Observation
	if ctx == nil {
		return zero, errors.New("raftstore: nil observation context")
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if limits.Records == 0 || limits.Records > MaxObservationRecords || limits.Bytes == 0 || limits.Bytes > MaxObservationBytes {
		return zero, fmt.Errorf("%w: invalid bounds records=%d bytes=%d", ErrObservationLimit, limits.Records, limits.Bytes)
	}
	out := Observation{Version: ObservationVersion}
	digest := sha256.New()
	_, _ = digest.Write([]byte("compactfs-raftstore-observation-v1\x00"))
	err := s.tx(true, func(tx *bolt.Tx) error {
		// Reject the first unknown top-level bucket without scanning its
		// contents: no state outside the fixed v1 layout is silently hidden.
		bucketCount := 0
		if err := tx.ForEach(func(name []byte, _ *bolt.Bucket) error {
			switch {
			case bytes.Equal(name, stableBucket), bytes.Equal(name, u64Bucket), bytes.Equal(name, logsBucket):
				bucketCount++
				return nil
			default:
				return fmt.Errorf("%w: unknown bucket %q", ErrObservationState, name)
			}
		}); err != nil {
			return err
		}
		if bucketCount != 3 {
			return fmt.Errorf("%w: expected three fixed buckets, found %d", ErrObservationState, bucketCount)
		}
		for _, name := range [][]byte{stableBucket, u64Bucket, logsBucket} {
			bucket := tx.Bucket(name)
			if bucket == nil {
				return fmt.Errorf("%w: missing bucket %q", ErrObservationState, name)
			}
			_, _ = digest.Write([]byte{0})
			observationFrame(digest, name)
			cursor := bucket.Cursor()
			var previous uint64
			for key, raw := cursor.First(); key != nil; key, raw = cursor.Next() {
				if err := ctx.Err(); err != nil {
					return err
				}
				if out.Records == limits.Records || uint64(len(key)) > limits.Bytes-out.Bytes || uint64(len(raw)) > limits.Bytes-out.Bytes-uint64(len(key)) {
					return fmt.Errorf("%w: bucket %q before record %d", ErrObservationLimit, name, out.Records+1)
				}
				out.Records++
				out.Bytes += uint64(len(key)) + uint64(len(raw))
				if len(key) == 0 || bucket.Bucket(key) != nil {
					return fmt.Errorf("%w: empty key or nested bucket in %q", ErrObservationState, name)
				}
				canonical := raw
				switch {
				case bytes.Equal(name, stableBucket):
					out.Stable = append(out.Stable, StableRecord{Key: bytes.Clone(key), Value: bytes.Clone(raw)})
				case bytes.Equal(name, u64Bucket):
					if len(raw) != 8 {
						return fmt.Errorf("%w: uint64 key %q has length %d", ErrObservationState, key, len(raw))
					}
					out.Uint64 = append(out.Uint64, Uint64Record{Key: bytes.Clone(key), Value: binary.BigEndian.Uint64(raw)})
				case bytes.Equal(name, logsBucket):
					if len(key) != 8 {
						return fmt.Errorf("%w: log key length %d", ErrObservationState, len(key))
					}
					index := binary.BigEndian.Uint64(key)
					log, err := decodeObservedLog(raw)
					if err != nil {
						return fmt.Errorf("%w: log %d: %w", ErrObservationState, index, err)
					}
					if index == 0 || index <= previous || log.Index != index || log.Term == 0 || log.Type > raft.LogConfiguration {
						return fmt.Errorf("%w: log index/term/type at key %d", ErrObservationState, index)
					}
					canonical, err = json.Marshal(log)
					if err != nil {
						return fmt.Errorf("%w: canonical log %d: %w", ErrObservationState, index, err)
					}
					out.Logs = append(out.Logs, log)
					previous = index
				}
				_, _ = digest.Write([]byte{1})
				observationFrame(digest, key)
				observationFrame(digest, canonical)
			}
			_, _ = digest.Write([]byte{2})
		}
		return ctx.Err()
	})
	if err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	out.SHA256 = hex.EncodeToString(digest.Sum(nil))
	return out, nil
}

func observationFrame(h hash.Hash, value []byte) {
	var size [8]byte
	binary.BigEndian.PutUint64(size[:], uint64(len(value)))
	_, _ = h.Write(size[:])
	_, _ = h.Write(value)
}

// Decode only the exact fields emitted by StoreLog(s), rejecting duplicate,
// unknown, omitted and trailing fields instead of silently hashing defaults.
func decodeObservedLog(raw []byte) (raft.Log, error) {
	var log raft.Log
	d := json.NewDecoder(bytes.NewReader(raw))
	token, err := d.Token()
	if err != nil {
		return log, err
	}
	if token != json.Delim('{') {
		return log, errors.New("expected log object")
	}
	seen := make(map[string]bool, 6)
	for d.More() {
		token, err := d.Token()
		if err != nil {
			return raft.Log{}, err
		}
		key, ok := token.(string)
		if !ok || seen[key] {
			return raft.Log{}, fmt.Errorf("invalid or duplicate log field %q", key)
		}
		seen[key] = true
		var destination any
		switch key {
		case "Index":
			destination = &log.Index
		case "Term":
			destination = &log.Term
		case "Type":
			destination = &log.Type
		case "Data":
			destination = &log.Data
		case "Extensions":
			destination = &log.Extensions
		case "AppendedAt":
			destination = &log.AppendedAt
		default:
			return raft.Log{}, fmt.Errorf("unknown log field %q", key)
		}
		var field json.RawMessage
		if err := d.Decode(&field); err != nil {
			return raft.Log{}, err
		}
		if key != "Data" && key != "Extensions" && bytes.Equal(field, []byte("null")) {
			return raft.Log{}, fmt.Errorf("null log scalar %q", key)
		}
		if err := json.Unmarshal(field, destination); err != nil {
			return raft.Log{}, err
		}
	}
	if _, err := d.Token(); err != nil {
		return raft.Log{}, err
	}
	if len(seen) != 6 {
		return raft.Log{}, errors.New("incomplete log object")
	}
	if _, err := d.Token(); err != io.EOF {
		return raft.Log{}, errors.New("trailing log JSON")
	}
	return log, nil
}
