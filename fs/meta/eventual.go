package meta

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/zeebo/xxh3"
)

const (
	MutationEventVersion = 1
	// Leave room for JSON/base64 framing inside the existing 64 MiB RPC bound.
	MaxMutationEventBytes     = 32 << 20
	MaxMutationEventReadLimit = 4096
	mutationOutboxBucket      = "replica_outbox_v1"
	mutationAckBucket         = "replica_outbox_ack_v1"
	mutationAppliedBucket     = "replica_applied_v1"
	mutationReplicaBucket     = "replica_position_v1"
	mutationOutboxStateBucket = "replica_outbox_state_v1"
	MaxMutationPageBytes      = 64 << 20
)

var (
	ErrMutationEvent         = errors.New("invalid metadata mutation event")
	ErrMutationEventConflict = errors.New("metadata mutation event conflicts with durable outbox")
	ErrMutationEventOrder    = errors.New("metadata mutation event sequence is out of order")
	ErrMutationSnapshot      = errors.New("metadata replica requires a snapshot")
	ErrMutationBackpressure  = errors.New("metadata outbox capacity exceeded")
)

// MutationEvent is an immutable, deterministic metadata batch for eventual
// delivery to another metadata engine. ID binds Domain, Home incarnation,
// epoch and Sequence; Hash covers the exact payload. The payload is produced by
// PrepareReplication and is never a callback to be re-executed remotely.
type MutationEvent struct {
	Version         int    `json:"version"`
	ID              string `json:"id"`
	Domain          string `json:"domain"`
	HomeIncarnation string `json:"home_incarnation,omitempty"`
	HomeEpoch       string `json:"home_epoch,omitempty"`
	Sequence        uint64 `json:"sequence"`
	Payload         []byte `json:"payload"`
	Hash            string `json:"hash"`
}

// NewMutationEvent validates a deterministic replication payload and assigns
// its stable event ID and XXH3 payload digest. It does not persist anything.
func NewMutationEvent(domain string, sequence uint64, payload []byte) (MutationEvent, error) {
	return NewHomeMutationEvent(domain, "", "", sequence, payload)
}

// NewHomeMutationEvent creates an event bound to one Home identity. The
// incarnation is part of the event identity so a rebuilt writer cannot reuse
// a sequence from an older durable generation.
func NewHomeMutationEvent(domain, incarnation, epoch string, sequence uint64, payload []byte) (MutationEvent, error) {
	e := MutationEvent{
		Version:         MutationEventVersion,
		ID:              mutationEventID(domain, incarnation, epoch, sequence),
		Domain:          domain,
		HomeIncarnation: incarnation,
		HomeEpoch:       epoch,
		Sequence:        sequence,
		Payload:         append([]byte(nil), payload...),
		Hash:            mutationPayloadHash(payload),
	}
	if err := e.Validate(); err != nil {
		return MutationEvent{}, err
	}
	return e, nil
}

// Validate checks identity, size and payload ownership-independent integrity.
func (e MutationEvent) Validate() error {
	if e.Version != MutationEventVersion || e.Domain == "" || !validEventToken(e.Domain, 128) || e.Sequence == 0 || len(e.Payload) == 0 || len(e.Payload) > MaxMutationEventBytes || !validEventToken(e.HomeIncarnation, 256) || !validEventToken(e.HomeEpoch, 256) || (e.HomeIncarnation == "") != (e.HomeEpoch == "") {
		return ErrMutationEvent
	}
	if e.ID != mutationEventID(e.Domain, e.HomeIncarnation, e.HomeEpoch, e.Sequence) || len(e.Hash) != 32 || e.Hash != mutationPayloadHash(e.Payload) {
		return ErrMutationEvent
	}
	_, err := decodeMutationPayload(e.Payload)
	return err
}

func validEventToken(value string, max int) bool {
	if value == "" {
		return true
	}
	if len(value) > max || !utf8.ValidString(value) {
		return false
	}
	for _, r := range value {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}

// EventID identifies an event without an explicit Home generation.
func EventID(domain string, sequence uint64) string {
	return mutationEventID(domain, "", "", sequence)
}

func appendEventString(key []byte, value string) []byte {
	key = binary.BigEndian.AppendUint16(key, uint16(len(value)))
	return append(key, value...)
}

func mutationEventID(domain, incarnation, epoch string, sequence uint64) string {
	key := appendEventString(nil, domain)
	key = appendEventString(key, incarnation)
	key = appendEventString(key, epoch)
	return hex.EncodeToString(binary.BigEndian.AppendUint64(key, sequence))
}

func mutationEventPrefix(domain string) []byte { return appendEventString(nil, domain) }
func mutationEventKey(domain string, sequence uint64) []byte {
	return binary.BigEndian.AppendUint64(mutationEventPrefix(domain), sequence)
}
func mutationAckKey(domain, replica string) []byte {
	return appendEventString(mutationEventPrefix(domain), replica)
}
func mutationAppliedKey(domain string, sequence uint64) []byte {
	return mutationEventKey(domain, sequence)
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
	key := mutationEventKey(event.Domain, event.Sequence)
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
	if err := tx.Put([]byte(mutationOutboxBucket), key, encoded); err != nil {
		return err
	}
	state, err := readOutboxState(tx, event.Domain)
	if err != nil {
		return err
	}
	if event.Sequence <= state.TrimmedThrough {
		return ErrMutationEventConflict
	}
	state.Bytes += uint64(len(encoded))
	if event.Sequence > state.Head {
		state.Head = event.Sequence
	}
	return writeOutboxState(tx, event.Domain, state)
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
	if base == nil || domain == "" || !validEventToken(domain, 128) {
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
	prefix := mutationEventPrefix(o.domain)
	afterKey := mutationEventKey(o.domain, after)
	expected := after + 1
	lastSequence := after
	var payloadBytes int
	err := o.base.View(ctx, func(view ReadTx) error {
		state, err := readOutboxState(view, o.domain)
		if err != nil {
			return err
		}
		if after < state.TrimmedThrough {
			return ErrMutationSnapshot
		}
		bounded := false
		visit := func(key, value []byte) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if len(key) != len(prefix)+8 {
				return false, ErrMutationEvent
			}
			sequence := binary.BigEndian.Uint64(key[len(prefix):])
			var event MutationEvent
			if err := json.Unmarshal(value, &event); err != nil {
				return false, err
			}
			if err := event.Validate(); err != nil || event.Domain != o.domain || event.Sequence != sequence {
				return false, ErrMutationEvent
			}
			if sequence != expected {
				return false, fmt.Errorf("%w: expected %d, got %d", ErrMutationEventOrder, expected, sequence)
			}
			if len(result) != 0 && len(event.Payload) > MaxMutationPageBytes-payloadBytes {
				bounded = true
				return false, nil
			}
			result = append(result, event)
			payloadBytes += len(event.Payload)
			lastSequence = sequence
			expected++
			if len(result) == limit {
				bounded = true
				return false, nil
			}
			return true, nil
		}
		if ranged, ok := view.(RangeReadTx); ok {
			err = ranged.Range([]byte(mutationOutboxBucket), prefix, afterKey, visit)
		} else {
			stop := errors.New("outbox page complete")
			err = view.ForEach([]byte(mutationOutboxBucket), prefix, func(key, value []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				if len(key) != len(prefix)+8 {
					return ErrMutationEvent
				}
				if binary.BigEndian.Uint64(key[len(prefix):]) <= after {
					return nil
				}
				more, err := visit(key, value)
				if err != nil {
					return err
				}
				if !more {
					return stop
				}
				return nil
			})
			if errors.Is(err, stop) {
				err = nil
			}
		}
		if err != nil {
			return err
		}
		if !bounded && lastSequence < state.Head {
			return fmt.Errorf("%w: missing sequence %d through head %d", ErrMutationEventOrder, lastSequence+1, state.Head)
		}
		return nil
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
		key := mutationEventKey(o.domain, sequence)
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
		ackKey := mutationAckKey(o.domain, replica)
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
		value, err := view.Get([]byte(mutationAckBucket), mutationAckKey(o.domain, replica))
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

// ApplyMutationEvent applies the edits, generation, sequence and exact event
// digest in one transaction. Only the next sequence can advance the replica;
// retries of identical events are idempotent. Every success, including a retry,
// completes the engine's Sync barrier when available. An Apply loop must not
// acknowledge an event before this returns nil.
func ApplyMutationEvent(ctx context.Context, base Engine, event MutationEvent) error {
	if base == nil {
		return ErrMutationEvent
	}
	if err := event.Validate(); err != nil {
		return err
	}
	batch, err := decodeMutationPayload(event.Payload)
	if err != nil {
		return err
	}
	err = base.Update(ctx, func(tx Tx) error {
		position, err := readReplicaPosition(tx, event.Domain)
		if err != nil {
			return err
		}
		if (position.Sequence != 0 || position.HomeIncarnation != "" || position.HomeEpoch != "") && (position.HomeIncarnation != event.HomeIncarnation || position.HomeEpoch != event.HomeEpoch) {
			return ErrHomeEpoch
		}
		if position.Sequence >= event.Sequence {
			identity, err := tx.Get([]byte(mutationAppliedBucket), mutationAppliedKey(event.Domain, event.Sequence))
			if err != nil {
				return errors.Join(ErrMutationEventConflict, err)
			}
			if string(identity) != event.ID+":"+event.Hash {
				return ErrMutationEventConflict
			}
			return nil
		}
		if position.Sequence+1 != event.Sequence {
			return fmt.Errorf("%w: expected %d, got %d", ErrMutationEventOrder, position.Sequence+1, event.Sequence)
		}
		for _, op := range batch.Operations {
			if op.Delete {
				if err := tx.Delete(op.Bucket, op.Key); err != nil {
					return err
				}
			} else if err := tx.Put(op.Bucket, op.Key, op.Value); err != nil {
				return err
			}
		}
		encoded, err := json.Marshal(homeSequence{Version: MutationEventVersion, Sequence: event.Sequence, HomeIncarnation: event.HomeIncarnation, HomeEpoch: event.HomeEpoch})
		if err != nil {
			return err
		}
		if err := tx.Put([]byte(mutationReplicaBucket), []byte(event.Domain), encoded); err != nil {
			return err
		}
		return tx.Put([]byte(mutationAppliedBucket), mutationAppliedKey(event.Domain, event.Sequence), []byte(event.ID+":"+event.Hash))
	})
	if err != nil {
		return err
	}
	if syncer, ok := base.(Syncer); ok {
		return syncer.Sync(ctx)
	}
	return nil
}

func decodeMutationPayload(payload []byte) (replicatedBatch, error) {
	var batch replicatedBatch
	if err := json.Unmarshal(payload, &batch); err != nil {
		return batch, errors.Join(ErrMutationEvent, err)
	}
	if batch.Version != replicatedBatchVersion || len(batch.Operations) > 1<<20 {
		return batch, ErrMutationEvent
	}
	for _, op := range batch.Operations {
		if err := validateHomeMutationKey(op.Bucket, op.Key); err != nil {
			return batch, errors.Join(ErrMutationEvent, err)
		}
	}
	return batch, nil
}

func readReplicaPosition(tx ReadTx, domain string) (homeSequence, error) {
	var position homeSequence
	value, err := tx.Get([]byte(mutationReplicaBucket), []byte(domain))
	if errors.Is(err, ErrNotFound) {
		return position, nil
	}
	if err != nil {
		return position, err
	}
	if err := json.Unmarshal(value, &position); err != nil || position.Version != MutationEventVersion || !validEventToken(position.HomeIncarnation, 256) || !validEventToken(position.HomeEpoch, 256) {
		return position, ErrMutationEvent
	}
	return position, nil
}

// MutationPosition describes the generation and durable event cursor of an
// eventual replica. Reading it does not synchronize or publish Namespace RAM.
type MutationPosition struct {
	HomeIncarnation string
	HomeEpoch       string
	Sequence        uint64
}

func ReadMutationPosition(ctx context.Context, base Engine, domain string) (MutationPosition, error) {
	var result MutationPosition
	if base == nil || domain == "" || !validEventToken(domain, 128) {
		return result, ErrMutationEvent
	}
	err := base.View(ctx, func(tx ReadTx) error {
		position, err := readReplicaPosition(tx, domain)
		result = MutationPosition{HomeIncarnation: position.HomeIncarnation, HomeEpoch: position.HomeEpoch, Sequence: position.Sequence}
		return err
	})
	return result, err
}

// InitMutationReplica durably pins a replication-only engine to one Home.
// Existing namespace state without a replica cursor requires explicit snapshot
// installation, rather than applying event 1 over unrelated live metadata.
func InitMutationReplica(ctx context.Context, base Engine, config HomeConfig) error {
	if base == nil || config.Domain == "" || config.HomeIncarnation == "" || config.HomeEpoch == "" || !validEventToken(config.Domain, 128) || !validEventToken(config.HomeIncarnation, 256) || !validEventToken(config.HomeEpoch, 256) {
		return ErrHomeWriter
	}
	syncer, ok := base.(Syncer)
	if !ok {
		return ErrHomeWriter
	}
	err := base.Update(ctx, func(tx Tx) error {
		position, err := readReplicaPosition(tx, config.Domain)
		if err != nil {
			return err
		}
		if position.HomeIncarnation != "" || position.HomeEpoch != "" || position.Sequence != 0 {
			if position.HomeIncarnation != config.HomeIncarnation || position.HomeEpoch != config.HomeEpoch {
				return ErrHomeEpoch
			}
			return nil
		}
		if err := requiresEmptyNamespaceBaseline(tx); err != nil {
			return err
		}
		encoded, err := json.Marshal(homeSequence{Version: MutationEventVersion, HomeIncarnation: config.HomeIncarnation, HomeEpoch: config.HomeEpoch})
		if err != nil {
			return err
		}
		return tx.Put([]byte(mutationReplicaBucket), []byte(config.Domain), encoded)
	})
	if err != nil {
		return err
	}
	return syncer.Sync(ctx)
}

// A new stream cannot reconstruct any Namespace initialized before its first
// event. The shared database's catalog may already name empty scopes, but all
// initialized scopes require explicit snapshot bootstrap.
func requiresEmptyNamespaceBaseline(tx ReadTx) error {
	check := func(view ReadTx) error {
		if _, err := view.Get([]byte(stateBucket), []byte(stateVersion)); err == nil {
			return ErrMutationSnapshot
		} else if !errors.Is(err, ErrNotFound) {
			return err
		}
		return nil
	}
	if err := check(tx); err != nil {
		return err
	}
	names, err := readNamespacesTx(tx)
	if err != nil {
		return err
	}
	for _, id := range names {
		if id == "" {
			continue
		}
		if err := check(scopedReadTx{tx: tx, prefix: namespaceScopePrefix(id)}); err != nil {
			return err
		}
	}
	return nil
}

// ReadMutationSequence is the durable eventual replica cursor. It is separate
// from strict authority's global sequence, which may legitimately have gaps.
func ReadMutationSequence(ctx context.Context, base Engine, domain string) (uint64, error) {
	if base == nil || domain == "" || !validEventToken(domain, 128) {
		return 0, ErrMutationEvent
	}
	var sequence uint64
	err := base.View(ctx, func(tx ReadTx) error {
		position, err := readReplicaPosition(tx, domain)
		sequence = position.Sequence
		return err
	})
	return sequence, err
}

// OutboxState reports pending encoded bytes and the retained replay interval.
// Head includes already-pruned events; TrimmedThrough requires snapshot recovery
// for any replica whose cursor precedes it.
type OutboxState struct {
	Bytes          uint64
	Head           uint64
	TrimmedThrough uint64
}

func readOutboxState(tx ReadTx, domain string) (OutboxState, error) {
	var state OutboxState
	value, err := tx.Get([]byte(mutationOutboxStateBucket), []byte(domain))
	if errors.Is(err, ErrNotFound) {
		return state, nil
	}
	if err != nil {
		return state, err
	}
	if len(value) != 24 {
		return state, ErrMutationEvent
	}
	state.Bytes = binary.BigEndian.Uint64(value[:8])
	state.Head = binary.BigEndian.Uint64(value[8:16])
	state.TrimmedThrough = binary.BigEndian.Uint64(value[16:])
	if state.TrimmedThrough > state.Head {
		return state, ErrMutationEvent
	}
	return state, nil
}
func writeOutboxState(tx Tx, domain string, state OutboxState) error {
	value := binary.BigEndian.AppendUint64(nil, state.Bytes)
	value = binary.BigEndian.AppendUint64(value, state.Head)
	value = binary.BigEndian.AppendUint64(value, state.TrimmedThrough)
	return tx.Put([]byte(mutationOutboxStateBucket), []byte(domain), value)
}
func (o *Outbox) State(ctx context.Context) (OutboxState, error) {
	var state OutboxState
	if o == nil || o.base == nil {
		return state, ErrMutationEvent
	}
	err := o.base.View(ctx, func(tx ReadTx) error {
		var err error
		state, err = readOutboxState(tx, o.domain)
		return err
	})
	return state, err
}

// Prune deletes at most limit events, only when all named replicas have
// durably acknowledged through. The runtime supplies its complete configured
// replica set; an empty set cannot authorize deleting replay history.
func (o *Outbox) Prune(ctx context.Context, through uint64, replicas []string, limit int) (uint64, error) {
	if o == nil || o.base == nil || len(replicas) == 0 || limit < 1 || limit > MaxMutationEventReadLimit {
		return 0, ErrMutationEvent
	}
	for _, replica := range replicas {
		if !validReplicaID(replica) {
			return 0, ErrMutationEvent
		}
	}
	var pruned uint64
	err := o.base.Update(ctx, func(tx Tx) error {
		state, err := readOutboxState(tx, o.domain)
		if err != nil {
			return err
		}
		pruned = state.TrimmedThrough
		if through <= pruned {
			return nil
		}
		if through > state.Head {
			return ErrMutationEventOrder
		}
		for _, replica := range replicas {
			value, err := tx.Get([]byte(mutationAckBucket), mutationAckKey(o.domain, replica))
			if errors.Is(err, ErrNotFound) {
				return ErrMutationEventOrder
			}
			if err != nil {
				return err
			}
			if len(value) != 8 || binary.BigEndian.Uint64(value) < through {
				return ErrMutationEventOrder
			}
		}
		prefix := mutationEventPrefix(o.domain)
		var keys [][]byte
		var removedBytes uint64
		stop := errors.New("prune batch complete")
		err = tx.ForEach([]byte(mutationOutboxBucket), prefix, func(key, value []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if len(key) != len(prefix)+8 {
				return ErrMutationEvent
			}
			seq := binary.BigEndian.Uint64(key[len(prefix):])
			if seq > through {
				return stop
			}
			if seq != pruned+1 {
				return ErrMutationEventOrder
			}
			keys = append(keys, bytes.Clone(key))
			removedBytes += uint64(len(value))
			pruned = seq
			if len(keys) == limit {
				return stop
			}
			return nil
		})
		if err != nil && !errors.Is(err, stop) {
			return err
		}
		if removedBytes > state.Bytes {
			return ErrMutationEvent
		}
		for _, key := range keys {
			if err := tx.Delete([]byte(mutationOutboxBucket), key); err != nil {
				return err
			}
		}
		state.Bytes -= removedBytes
		state.TrimmedThrough = pruned
		return writeOutboxState(tx, o.domain, state)
	})
	if err != nil {
		return 0, err
	}
	if syncer, ok := o.base.(Syncer); ok {
		err = syncer.Sync(ctx)
	}
	return pruned, err
}
