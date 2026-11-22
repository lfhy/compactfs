package meta

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"sync"
)

const homeSequenceBucket = "eventual_home_v1"

var (
	ErrHomeWriter      = errors.New("invalid eventual metadata home writer")
	ErrHomeEpoch       = errors.New("metadata home epoch or incarnation mismatch")
	ErrHomeUnavailable = errors.New("metadata home writer is unavailable")
	ErrHomeOwner       = errors.New("metadata home writer already owned")
)

var homeOwners = struct {
	sync.Mutex
	active map[string]struct{}
}{active: make(map[string]struct{})}

// HomeConfig identifies one namespace's single eventual-consistency writer.
// The writer identity is persisted with its sequence so a second process
// cannot silently reuse the same database as a different Home generation.
// The enclosing runtime owns the persistent engine lock; process ownership
// checks supplement that lock and never provide cross-host fencing.
type HomeConfig struct {
	Domain          string
	HomeIncarnation string
	HomeEpoch       string
	// MaxPendingBytes bounds durable replication backlog; zero uses 256 MiB.
	MaxPendingBytes uint64
}

type homeSequence struct {
	Version         int    `json:"version"`
	Sequence        uint64 `json:"sequence"`
	HomeIncarnation string `json:"home_incarnation"`
	HomeEpoch       string `json:"home_epoch"`
}

// HomeCommit describes the local result. Event is returned with a non-nil
// error when the metadata transaction committed but the durability barrier
// failed; callers must reconcile this event instead of replaying the mutation.
type HomeCommit struct {
	Event        MutationEvent
	LocalApplied bool
	LocalDurable bool
}

// HomeWriter serializes one namespace's topology mutations, assigns a local
// sequence, and appends the deterministic replication event in the same Engine
// transaction. It has no network or Raft dependency. A caller may run the
// returned event through Outbox delivery after local commit.
type HomeWriter struct {
	base     Engine
	config   HomeConfig
	mu       sync.Mutex
	sequence uint64
	failure  error
	ownerKey string
	closed   bool
}

// NewHomeWriter opens an eventual Home on an existing metadata Engine. A
// persisted writer identity must match exactly; promotion to a new identity
// requires an explicit snapshot/recovery step instead of an implicit takeover.
func NewHomeWriter(ctx context.Context, base Engine, config HomeConfig) (*HomeWriter, error) {
	if base == nil || !validEventToken(config.Domain, 128) || config.Domain == "" || config.HomeIncarnation == "" || config.HomeEpoch == "" || !validEventToken(config.HomeIncarnation, 256) || !validEventToken(config.HomeEpoch, 256) {
		return nil, ErrHomeWriter
	}
	if _, ok := base.(Syncer); !ok {
		return nil, errors.Join(ErrHomeWriter, errors.New("durable Home requires metadata Syncer"))
	}
	ownerKey := homeOwnerKey(base, config.Domain)
	homeOwners.Lock()
	if _, exists := homeOwners.active[ownerKey]; exists {
		homeOwners.Unlock()
		return nil, ErrHomeOwner
	}
	homeOwners.active[ownerKey] = struct{}{}
	homeOwners.Unlock()
	if config.MaxPendingBytes == 0 {
		config.MaxPendingBytes = 256 << 20
	}
	h := &HomeWriter{base: base, config: config, ownerKey: ownerKey}
	initialize := base.Update(ctx, func(tx Tx) error {
		marker, found, err := readHomePosition(tx, config.Domain)
		if err != nil {
			return err
		}
		if found {
			if marker.HomeIncarnation != config.HomeIncarnation || marker.HomeEpoch != config.HomeEpoch {
				return ErrHomeEpoch
			}
			h.sequence = marker.Sequence
			return nil
		}
		// A new stream must include namespace initialization in its outbox.
		// Adopting an existing live database would omit the baseline required
		// by a fresh replica; that requires explicit snapshot bootstrap.
		if err := requiresEmptyNamespaceBaseline(tx); err != nil {
			return err
		}
		marker = homeSequence{Version: MutationEventVersion, HomeIncarnation: config.HomeIncarnation, HomeEpoch: config.HomeEpoch}
		value, err := json.Marshal(marker)
		if err != nil {
			return err
		}
		return tx.Put([]byte(homeSequenceBucket), []byte(config.Domain), value)
	})
	if initialize == nil {
		initialize = base.(Syncer).Sync(ctx)
	}
	if initialize != nil {
		homeOwners.Lock()
		delete(homeOwners.active, ownerKey)
		homeOwners.Unlock()
		return nil, initialize
	}
	return h, nil
}

func homeOwnerKey(base Engine, domain string) string {
	var prefix []byte
	if scoped, ok := base.(scopedView); ok {
		prefix = scoped.scopePrefix()
		base = scoped.scopedBase()
	}
	v := reflect.ValueOf(base)
	if v.IsValid() && v.Kind() == reflect.Pointer {
		return fmt.Sprintf("%T:%x:%x:%s", base, v.Pointer(), prefix, domain)
	}
	return fmt.Sprintf("%T:%x:%s", base, prefix, domain)
}

func (h *HomeWriter) Config() HomeConfig {
	if h == nil {
		return HomeConfig{}
	}
	return h.config
}

func (h *HomeWriter) Sequence() uint64 {
	if h == nil {
		return 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.sequence
}

// Mutate executes one namespace transaction and records the exact bucket
// edits as a deterministic event. The callback runs under the Home writer's
// serial admission lock and must not retain the transaction after returning.
func (h *HomeWriter) Mutate(ctx context.Context, fn func(Tx) error) (HomeCommit, error) {
	if h == nil || h.base == nil || fn == nil {
		return HomeCommit{}, ErrHomeWriter
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return HomeCommit{}, ErrHomeUnavailable
	}
	if h.failure != nil {
		return HomeCommit{}, errors.Join(ErrHomeUnavailable, h.failure)
	}
	if err := ctx.Err(); err != nil {
		return HomeCommit{}, err
	}
	if h.sequence == math.MaxUint64 {
		return HomeCommit{}, ErrHomeUnavailable
	}
	sequence := h.sequence + 1
	var result HomeCommit
	err := h.base.Update(ctx, func(tx Tx) error {
		position, found, err := readHomePosition(tx, h.config.Domain)
		if err != nil {
			return err
		}
		if !found || position.HomeIncarnation != h.config.HomeIncarnation || position.HomeEpoch != h.config.HomeEpoch {
			return ErrHomeEpoch
		}
		if position.Sequence != h.sequence {
			return ErrHomeOwner
		}
		recording := &homeRecordingTx{Tx: tx, edits: make(map[string]map[string]replicatedOperation)}
		if err := fn(recording); err != nil {
			return err
		}
		payload, err := json.Marshal(replicatedBatch{Version: replicatedBatchVersion, Operations: recording.operations()})
		if err != nil {
			return err
		}
		event, err := NewHomeMutationEvent(h.config.Domain, h.config.HomeIncarnation, h.config.HomeEpoch, sequence, payload)
		if err != nil {
			return err
		}
		marker, err := json.Marshal(homeSequence{Version: MutationEventVersion, Sequence: sequence, HomeIncarnation: h.config.HomeIncarnation, HomeEpoch: h.config.HomeEpoch})
		if err != nil {
			return err
		}
		if err := PutMutationEvent(tx, event); err != nil {
			return err
		}
		state, err := readOutboxState(tx, h.config.Domain)
		if err != nil {
			return err
		}
		if state.Bytes > h.config.MaxPendingBytes {
			return ErrMutationBackpressure
		}
		if err := tx.Put([]byte(homeSequenceBucket), []byte(h.config.Domain), marker); err != nil {
			return err
		}
		result.Event = event
		return nil
	})
	if err != nil {
		if result.Event.Sequence != 0 {
			h.failure = err
		}
		return result, err
	}
	h.sequence = sequence
	result.LocalApplied = true
	if syncer, ok := h.base.(Syncer); ok {
		if err := syncer.Sync(ctx); err != nil {
			h.failure = err
			return result, errors.Join(ErrHomeUnavailable, err)
		}
		result.LocalDurable = true
	}
	return result, nil
}

// Close releases this process's Home ownership. It does not close the
// borrowed metadata Engine; callers retain ownership of that lifecycle.
func (h *HomeWriter) Close() error {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	h.mu.Unlock()
	homeOwners.Lock()
	delete(homeOwners.active, h.ownerKey)
	homeOwners.Unlock()
	return nil
}

type homeRecordingTx struct {
	Tx
	edits map[string]map[string]replicatedOperation
}

func (tx *homeRecordingTx) Put(bucket, key, value []byte) error {
	if err := validateHomeMutationKey(bucket, key); err != nil {
		return err
	}
	if err := tx.Tx.Put(bucket, key, value); err != nil {
		return err
	}
	return tx.record(bucket, key, value, false)
}

func (tx *homeRecordingTx) Delete(bucket, key []byte) error {
	if err := validateHomeMutationKey(bucket, key); err != nil {
		return err
	}
	if err := tx.Tx.Delete(bucket, key); err != nil {
		return err
	}
	return tx.record(bucket, key, nil, true)
}

func validateHomeMutationKey(bucket, key []byte) error {
	if len(bucket) == 0 || len(key) == 0 || bytes.Equal(bucket, []byte(mutationOutboxStateBucket)) || bytes.Equal(bucket, []byte(mutationReplicaBucket)) || bytes.Equal(bucket, []byte(mutationOutboxBucket)) || bytes.Equal(bucket, []byte(mutationAckBucket)) || bytes.Equal(bucket, []byte(mutationAppliedBucket)) || bytes.Equal(bucket, []byte(homeSequenceBucket)) || bytes.Equal(bucket, []byte(mutationSnapshotBucket)) || bytes.Equal(bucket, []byte(mutationSnapshotOfferBucket)) || bytes.Equal(bucket, replicatedMarkerBucket) {
		return ErrHomeWriter
	}
	return nil
}

func (tx *homeRecordingTx) record(bucket, key, value []byte, remove bool) error {
	if tx.edits[string(bucket)] == nil {
		tx.edits[string(bucket)] = make(map[string]replicatedOperation)
	}
	tx.edits[string(bucket)][string(key)] = replicatedOperation{Bucket: bytes.Clone(bucket), Key: bytes.Clone(key), Value: bytes.Clone(value), Delete: remove}
	return nil
}

func (tx *homeRecordingTx) operations() []replicatedOperation {
	var operations []replicatedOperation
	for _, values := range tx.edits {
		for _, operation := range values {
			operations = append(operations, operation)
		}
	}
	sort.Slice(operations, func(i, j int) bool {
		if cmp := bytes.Compare(operations[i].Bucket, operations[j].Bucket); cmp != 0 {
			return cmp < 0
		}
		return bytes.Compare(operations[i].Key, operations[j].Key) < 0
	})
	return operations
}

func readHomePosition(tx ReadTx, domain string) (homeSequence, bool, error) {
	var marker homeSequence
	value, err := tx.Get([]byte(homeSequenceBucket), []byte(domain))
	if errors.Is(err, ErrNotFound) {
		return marker, false, nil
	}
	if err != nil {
		return marker, false, err
	}
	if err := json.Unmarshal(value, &marker); err != nil || marker.Version != MutationEventVersion {
		return marker, true, ErrHomeEpoch
	}
	return marker, true, nil
}
