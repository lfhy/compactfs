package meta

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/zeebo/xxh3"
)

const (
	MutationEventVersion      = 1
	MaxMutationEventBytes     = 64 << 20
	MaxMutationEventReadLimit = 4096
	mutationOutboxBucket      = "replica_outbox_v1"
	mutationAckBucket         = "replica_outbox_ack_v1"
	mutationAppliedBucket     = "replica_applied_v1"
)

var (
	ErrMutationEvent         = errors.New("invalid metadata mutation event")
	ErrMutationEventConflict = errors.New("metadata mutation event conflicts with durable outbox")
	ErrMutationEventOrder    = errors.New("metadata mutation event sequence is out of order")
)

// MutationEvent is an immutable, deterministic metadata batch for eventual
// delivery to another metadata engine. ID is derived from Domain and
// Sequence; Hash covers the exact payload. The payload is produced by
// PrepareReplication and is never a callback to be re-executed remotely.
type MutationEvent struct {
	Version  int    `json:"version"`
	ID       string `json:"id"`
	Domain   string `json:"domain"`
	Sequence uint64 `json:"sequence"`
	Payload  []byte `json:"payload"`
	Hash     string `json:"hash"`
}

// NewMutationEvent validates a deterministic replication payload and assigns
// its stable event ID and XXH3 payload digest. It does not persist anything.
func NewMutationEvent(domain string, sequence uint64, payload []byte) (MutationEvent, error) {
	e := MutationEvent{
		Version:  MutationEventVersion,
		ID:       mutationEventID(domain, sequence),
		Domain:   domain,
		Sequence: sequence,
		Payload:  append([]byte(nil), payload...),
		Hash:     mutationPayloadHash(payload),
	}
	if err := e.Validate(); err != nil {
		return MutationEvent{}, err
	}
	return e, nil
}

// Validate checks identity, size and payload ownership-independent integrity.
func (e MutationEvent) Validate() error {
	if e.Version != MutationEventVersion || e.Domain == "" || len(e.Domain) > 128 || e.Sequence == 0 || len(e.Payload) == 0 || len(e.Payload) > MaxMutationEventBytes {
		return ErrMutationEvent
	}
	if e.ID != mutationEventID(e.Domain, e.Sequence) || len(e.Hash) != 32 || e.Hash != mutationPayloadHash(e.Payload) {
		return ErrMutationEvent
	}
	return nil
}

// EventID returns the stable ID used for retries and deduplication.
func EventID(domain string, sequence uint64) string { return mutationEventID(domain, sequence) }

func mutationEventID(domain string, sequence uint64) string {
	key := make([]byte, 2+len(domain)+8)
	binary.BigEndian.PutUint16(key[:2], uint16(len(domain)))
	copy(key[2:], domain)
	binary.BigEndian.PutUint64(key[2+len(domain):], sequence)
	return hex.EncodeToString(key)
}

func mutationEventKey(sequence uint64) []byte {
	var key [8]byte
	binary.BigEndian.PutUint64(key[:], sequence)
	return key[:]
}

func mutationAckKey(replica string) []byte { return []byte(replica) }

func mutationAppliedKey(domain string, sequence uint64) []byte {
	key := make([]byte, len(domain)+1+8)
	copy(key, domain)
	key[len(domain)] = 0
	binary.BigEndian.PutUint64(key[len(domain)+1:], sequence)
	return key
}

func mutationPayloadHash(payload []byte) string {
	sum := xxh3.Hash128(payload).Bytes()
	return hex.EncodeToString(sum[:])
}

// PutMutationEvent appends an event to the durable outbox in the caller's
// metadata transaction. This is the atomic hook for a future namespace writer:
// metadata edits and the event can be committed together. It never calls Sync.
func PutMutationEvent(tx Tx, event MutationEvent) error {
	if tx == nil {
		return ErrMutationEvent
	}
	if err := event.Validate(); err != nil {
		return err
	}
	key := mutationEventKey(event.Sequence)
	old, err := tx.Get([]byte(mutationOutboxBucket), key)
	if err == nil {
		if bytes.Equal(old, mustEncodeMutationEvent(event)) {
			return nil
		}
		return ErrMutationEventConflict
	}
	if !errors.Is(err, ErrNotFound) {
		return err
	}
	encoded, err := json.Marshal(event)
	if err != nil {
		return err
	}
	return tx.Put([]byte(mutationOutboxBucket), key, encoded)
}

func mustEncodeMutationEvent(event MutationEvent) []byte {
	encoded, _ := json.Marshal(event)
	return encoded
}

// Outbox owns no engine and never closes it. Enqueue, Read and Ack are safe to
// use with all Engine implementations. Sync, when provided by the engine, is
// called after writes; callers must treat a Sync error as an uncertain result
// and retry the same event ID.
type Outbox struct {
	base   Engine
	domain string
}

func NewOutbox(base Engine, domain string) (*Outbox, error) {
	if base == nil || domain == "" || len(domain) > 128 {
		return nil, ErrMutationEvent
	}
	return &Outbox{base: base, domain: domain}, nil
}

// Enqueue persists one event. Re-enqueuing the same ID and bytes is idempotent;
// a sequence reused with different bytes is rejected.
func (o *Outbox) Enqueue(ctx context.Context, event MutationEvent) error {
	if o == nil || o.base == nil || event.Domain != o.domain {
		return ErrMutationEvent
	}
	if err := event.Validate(); err != nil {
		return err
	}
	if err := o.base.Update(ctx, func(tx Tx) error { return PutMutationEvent(tx, event) }); err != nil {
		return err
	}
	if syncer, ok := o.base.(Syncer); ok {
		return syncer.Sync(ctx)
	}
	return nil
}

// Read returns events strictly after sequence, in ascending sequence order.
// The returned payloads are owned by the caller. A gap is reported so a
// delivery loop cannot silently skip an event in one domain.
func (o *Outbox) Read(ctx context.Context, after uint64, limit int) ([]MutationEvent, error) {
	if o == nil || o.base == nil || limit < 1 || limit > MaxMutationEventReadLimit {
		return nil, ErrMutationEvent
	}
	result := make([]MutationEvent, 0, limit)
	var expected uint64
	if after != ^uint64(0) {
		expected = after + 1
	}
	err := o.base.View(ctx, func(view ReadTx) error {
		return view.ForEach([]byte(mutationOutboxBucket), nil, func(key, value []byte) error {
			if len(result) == limit {
				return nil
			}
			if len(key) != 8 {
				return ErrMutationEvent
			}
			sequence := binary.BigEndian.Uint64(key)
			if sequence <= after {
				return nil
			}
			var event MutationEvent
			if err := json.Unmarshal(value, &event); err != nil {
				return err
			}
			if err := event.Validate(); err != nil || event.Domain != o.domain || event.Sequence != sequence {
				return ErrMutationEvent
			}
			if expected != 0 && sequence != expected {
				return fmt.Errorf("%w: expected %d, got %d", ErrMutationEventOrder, expected, sequence)
			}
			result = append(result, MutationEvent{Version: event.Version, ID: event.ID, Domain: event.Domain, Sequence: event.Sequence, Payload: append([]byte(nil), event.Payload...), Hash: event.Hash})
			expected = sequence + 1
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// Ack advances one replica's durable cursor after checking the event's exact
// digest. Events remain in the outbox until every configured replica has
// acknowledged them and the owner explicitly prunes them. This is required
// because one event is delivered to multiple asynchronous replicas.
func (o *Outbox) Ack(ctx context.Context, replica string, sequence uint64, hash string) error {
	if o == nil || o.base == nil || !validReplicaID(replica) || sequence == 0 || len(hash) != 32 {
		return ErrMutationEvent
	}
	err := o.base.Update(ctx, func(tx Tx) error {
		key := mutationEventKey(sequence)
		value, err := tx.Get([]byte(mutationOutboxBucket), key)
		if errors.Is(err, ErrNotFound) {
			return ErrMutationEventConflict
		}
		if err != nil {
			return err
		}
		var event MutationEvent
		if err := json.Unmarshal(value, &event); err != nil {
			return err
		}
		if err := event.Validate(); err != nil || event.Domain != o.domain || event.Sequence != sequence || event.Hash != hash {
			return ErrMutationEventConflict
		}
		ackKey := mutationAckKey(replica)
		old, err := tx.Get([]byte(mutationAckBucket), ackKey)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		if err == nil {
			if len(old) != 8 {
				return ErrMutationEvent
			}
			previous := binary.BigEndian.Uint64(old)
			if previous >= sequence {
				return nil
			}
		}
		var encoded [8]byte
		binary.BigEndian.PutUint64(encoded[:], sequence)
		return tx.Put([]byte(mutationAckBucket), ackKey, encoded[:])
	})
	if err != nil {
		return err
	}
	if syncer, ok := o.base.(Syncer); ok {
		return syncer.Sync(ctx)
	}
	return nil
}

func validReplicaID(replica string) bool {
	if replica == "" || len(replica) > 128 {
		return false
	}
	for _, r := range replica {
		if r == 0 || r == '/' || r == '\\' {
			return false
		}
	}
	return true
}

// AckCursor returns the last event acknowledged by replica. A missing cursor
// is zero, which is also the initial replication position.
func (o *Outbox) AckCursor(ctx context.Context, replica string) (uint64, error) {
	if o == nil || o.base == nil || !validReplicaID(replica) {
		return 0, ErrMutationEvent
	}
	var sequence uint64
	err := o.base.View(ctx, func(view ReadTx) error {
		value, err := view.Get([]byte(mutationAckBucket), mutationAckKey(replica))
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if len(value) != 8 {
			return ErrMutationEvent
		}
		sequence = binary.BigEndian.Uint64(value)
		return nil
	})
	return sequence, err
}

// ApplyMutationEvent atomically applies one validated event and its native
// replay marker through the existing deterministic replication primitive. The
// primitive is idempotent for retries; callers must deliver a domain's events
// in order and must not acknowledge the outbox before this returns nil.
func ApplyMutationEvent(ctx context.Context, base Engine, event MutationEvent) error {
	if base == nil {
		return ErrMutationEvent
	}
	if err := event.Validate(); err != nil {
		return err
	}
	current, err := ReadReplicatedSequence(ctx, base, event.Domain)
	if err != nil {
		return err
	}
	if current >= event.Sequence {
		var applied string
		err = base.View(ctx, func(view ReadTx) error {
			value, err := view.Get([]byte(mutationAppliedBucket), mutationAppliedKey(event.Domain, event.Sequence))
			if errors.Is(err, ErrNotFound) {
				return ErrMutationEventConflict
			}
			if err != nil {
				return err
			}
			applied = string(value)
			return nil
		})
		if err != nil {
			return err
		}
		if applied != event.Hash {
			return ErrMutationEventConflict
		}
		return nil
	}
	if current+1 != event.Sequence {
		return fmt.Errorf("%w: expected %d, got %d", ErrMutationEventOrder, current+1, event.Sequence)
	}
	var batch replicatedBatch
	if err := json.Unmarshal(event.Payload, &batch); err != nil {
		return err
	}
	if batch.Version != 5 || len(batch.Operations) > 1<<20 {
		return ErrMutationEvent
	}
	err = base.Update(ctx, func(tx Tx) error {
		marker, err := replicatedSequence(tx, event.Domain)
		if err != nil {
			return err
		}
		if marker >= event.Sequence {
			return ErrMutationEventConflict
		}
		if marker+1 != event.Sequence {
			return fmt.Errorf("%w: expected %d, got %d", ErrMutationEventOrder, marker+1, event.Sequence)
		}
		for _, op := range batch.Operations {
			if len(op.Bucket) == 0 || len(op.Key) == 0 || bytes.Equal(op.Bucket, replicatedMarkerBucket) || bytes.Equal(op.Bucket, []byte(mutationAppliedBucket)) {
				return ErrMutationEvent
			}
			if op.Delete {
				if err := tx.Delete(op.Bucket, op.Key); err != nil {
					return err
				}
			} else if err := tx.Put(op.Bucket, op.Key, op.Value); err != nil {
				return err
			}
		}
		var encoded [8]byte
		binary.BigEndian.PutUint64(encoded[:], event.Sequence)
		if err := tx.Put(replicatedMarkerBucket, []byte(event.Domain), encoded[:]); err != nil {
			return err
		}
		return tx.Put([]byte(mutationAppliedBucket), mutationAppliedKey(event.Domain, event.Sequence), []byte(event.Hash))
	})
	if err != nil {
		return err
	}
	if syncer, ok := base.(Syncer); ok {
		return syncer.Sync(ctx)
	}
	return nil
}
