package meta

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"sort"
)

// ErrReplicationSequence rejects a zero application sequence. Authority adapters
// translate it into their own sequence error without coupling metadata to them.
var ErrReplicationSequence = errors.New("invalid replicated metadata sequence")

var replicatedMarkerBucket = []byte("clustermeta_applied_v1")

const replicatedBatchVersion = 6

type replicatedOperation struct {
	Bucket []byte `json:"bucket"`
	Key    []byte `json:"key"`
	Value  []byte `json:"value,omitempty"`
	Delete bool   `json:"delete,omitempty"`
}
type replicatedBatch struct {
	Version    int                   `json:"version"`
	Operations []replicatedOperation `json:"operations"`
}

// PrepareReplication captures a transaction as deterministic bucket edits.
// The caller holds its commit serialization gate until the edits are applied;
// the callback reads one native view and never updates the base engine itself.
func PrepareReplication(ctx context.Context, base Engine, fn func(Tx) error) ([]byte, error) {
	if fn == nil {
		return nil, errors.New("nil metadata transaction")
	}
	batch := replicatedBatch{Version: replicatedBatchVersion}
	err := base.View(ctx, func(base ReadTx) error {
		tx := &replicatedTx{base: base, edits: map[string]map[string]replicatedOperation{}}
		if err := fn(tx); err != nil {
			return err
		}
		batch.Operations = tx.operations()
		return nil
	})
	if err != nil {
		return nil, err
	}
	return json.Marshal(batch)
}

// ApplyReplication atomically commits deterministic edits and the domain replay
// marker, then forces native durability. The caller serializes ordered Apply
// calls; retrying an already-applied or older seq never rewrites state, but it
// still completes native Sync when the base supports it. That makes every
// successful return a durable-apply proof instead of letting a retry hide a
// previous Sync failure.
func ApplyReplication(ctx context.Context, base Engine, domain string, seq uint64, payload []byte) error {
	if seq == 0 {
		return ErrReplicationSequence
	}
	current, err := ReadReplicatedSequence(ctx, base, domain)
	if err != nil {
		return err
	}
	if current >= seq {
		return syncReplicationApply(ctx, base)
	}
	var batch replicatedBatch
	if err := json.Unmarshal(payload, &batch); err != nil {
		return err
	}
	if batch.Version != replicatedBatchVersion || len(batch.Operations) > 1<<20 {
		return errors.New("invalid replicated metadata batch")
	}
	err = base.Update(ctx, func(tx Tx) error {
		current, err := replicatedSequence(tx, domain)
		if err != nil {
			return err
		}
		if current >= seq {
			return nil
		}
		// Authority sequences are global across domains. Namespace entries can
		// therefore skip numbers occupied by placement entries (and aborted
		// transactions create further gaps). Apply remains ordered by Authority;
		// the exact global prefix is validated by Recover before activation.
		for _, op := range batch.Operations {
			if len(op.Bucket) == 0 || len(op.Key) == 0 || bytes.Equal(op.Bucket, replicatedMarkerBucket) {
				return errors.New("invalid replicated metadata operation")
			}
			if op.Delete {
				err = tx.Delete(op.Bucket, op.Key)
			} else {
				err = tx.Put(op.Bucket, op.Key, op.Value)
			}
			if err != nil {
				return err
			}
		}
		var marker [8]byte
		binary.BigEndian.PutUint64(marker[:], seq)
		return tx.Put(replicatedMarkerBucket, []byte(domain), marker[:])
	})
	if err != nil {
		return err
	}
	return syncReplicationApply(ctx, base)
}

// syncReplicationApply is the native durability edge for every successful
// replicated apply. Engines without Syncer remain non-durable and therefore
// must not advertise DurableReplicatedCommitter.
func syncReplicationApply(ctx context.Context, base Engine) error {
	if syncer, ok := base.(Syncer); ok {
		return syncer.Sync(ctx)
	}
	return nil
}

func replicatedSequence(tx ReadTx, domain string) (uint64, error) {
	value, err := tx.Get(replicatedMarkerBucket, []byte(domain))
	if errors.Is(err, ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if len(value) != 8 {
		return 0, errors.New("invalid replicated metadata sequence marker")
	}
	return binary.BigEndian.Uint64(value), nil
}
func ReadReplicatedSequence(ctx context.Context, base Engine, domain string) (uint64, error) {
	var seq uint64
	err := base.View(ctx, func(tx ReadTx) error { var err error; seq, err = replicatedSequence(tx, domain); return err })
	return seq, err
}

type replicatedTx struct {
	base  ReadTx
	edits map[string]map[string]replicatedOperation
}

func (tx *replicatedTx) Get(bucket, key []byte) ([]byte, error) {
	if op, ok := tx.edits[string(bucket)][string(key)]; ok {
		if op.Delete {
			return nil, ErrNotFound
		}
		return append([]byte(nil), op.Value...), nil
	}
	return tx.base.Get(bucket, key)
}
func (tx *replicatedTx) Put(bucket, key, value []byte) error {
	return tx.edit(bucket, key, value, false)
}
func (tx *replicatedTx) Delete(bucket, key []byte) error { return tx.edit(bucket, key, nil, true) }
func (tx *replicatedTx) edit(bucket, key, value []byte, remove bool) error {
	if len(bucket) == 0 || len(key) == 0 || bytes.Equal(bucket, replicatedMarkerBucket) {
		return errors.New("invalid replicated metadata key")
	}
	if tx.edits[string(bucket)] == nil {
		tx.edits[string(bucket)] = map[string]replicatedOperation{}
	}
	tx.edits[string(bucket)][string(key)] = replicatedOperation{Bucket: append([]byte(nil), bucket...), Key: append([]byte(nil), key...), Value: append([]byte(nil), value...), Delete: remove}
	return nil
}
func (tx *replicatedTx) operations() []replicatedOperation {
	var ops []replicatedOperation
	for _, values := range tx.edits {
		for _, op := range values {
			ops = append(ops, op)
		}
	}
	sort.Slice(ops, func(i, j int) bool {
		if cmp := bytes.Compare(ops[i].Bucket, ops[j].Bucket); cmp != 0 {
			return cmp < 0
		}
		return bytes.Compare(ops[i].Key, ops[j].Key) < 0
	})
	return ops
}
func (tx *replicatedTx) ForEach(bucket, prefix []byte, fn func([]byte, []byte) error) error {
	values := map[string][]byte{}
	if err := tx.base.ForEach(bucket, prefix, func(k, v []byte) error { values[string(k)] = append([]byte(nil), v...); return nil }); err != nil {
		return err
	}
	for key, op := range tx.edits[string(bucket)] {
		if bytes.HasPrefix([]byte(key), prefix) {
			if op.Delete {
				delete(values, key)
			} else {
				values[key] = append([]byte(nil), op.Value...)
			}
		}
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		if err := fn([]byte(key), values[key]); err != nil {
			return err
		}
	}
	return nil
}
func (tx *replicatedTx) Range(bucket, prefix, after []byte, fn func([]byte, []byte) (bool, error)) error {
	stopped := false
	return tx.ForEach(bucket, prefix, func(k, v []byte) error {
		if stopped || len(after) > 0 && bytes.Compare(k, after) <= 0 {
			return nil
		}
		more, err := fn(k, v)
		if !more {
			stopped = true
		}
		return err
	})
}

var _ RangeReadTx = (*replicatedTx)(nil)
