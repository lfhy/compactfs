package metadata

import (
	"context"
	"sort"
	"sync"
)

// MemoryEngine is a transactional in-memory Engine for tests and ephemeral
// mounts.
type MemoryEngine struct {
	mu     sync.RWMutex
	closed bool
	bucket map[string]map[string][]byte
}

func NewMemoryEngine() *MemoryEngine {
	return &MemoryEngine{bucket: make(map[string]map[string][]byte)}
}

func (e *MemoryEngine) View(ctx context.Context, fn func(ReadTx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return context.Canceled
	}
	return fn(memoryReadTx{bucket: e.bucket})
}

func (e *MemoryEngine) Update(ctx context.Context, fn func(Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return context.Canceled
	}
	copyBuckets := cloneBuckets(e.bucket)
	tx := memoryWriteTx{memoryReadTx{bucket: copyBuckets}}
	if err := fn(&tx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	e.bucket = copyBuckets
	return nil
}

func (e *MemoryEngine) Close() error {
	e.mu.Lock()
	e.closed = true
	e.mu.Unlock()
	return nil
}

type memoryReadTx struct {
	bucket map[string]map[string][]byte
}

func (tx memoryReadTx) Get(bucket, key []byte) ([]byte, error) {
	values := tx.bucket[string(bucket)]
	value, ok := values[string(key)]
	if !ok {
		return nil, ErrNotFound
	}
	return append([]byte(nil), value...), nil
}

func (tx memoryReadTx) ForEach(bucket, prefix []byte, fn func(key, value []byte) error) error {
	values := tx.bucket[string(bucket)]
	keys := make([]string, 0, len(values))
	for key := range values {
		if len(prefix) == 0 || hasPrefix([]byte(key), prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	for _, key := range keys {
		if err := fn([]byte(key), append([]byte(nil), values[key]...)); err != nil {
			return err
		}
	}
	return nil
}

type memoryWriteTx struct{ memoryReadTx }

func (tx *memoryWriteTx) Put(bucket, key, value []byte) error {
	name := string(bucket)
	if tx.bucket[name] == nil {
		tx.bucket[name] = make(map[string][]byte)
	}
	tx.bucket[name][string(key)] = append([]byte(nil), value...)
	return nil
}

func (tx *memoryWriteTx) Delete(bucket, key []byte) error {
	delete(tx.bucket[string(bucket)], string(key))
	return nil
}

func cloneBuckets(source map[string]map[string][]byte) map[string]map[string][]byte {
	result := make(map[string]map[string][]byte, len(source))
	for bucket, values := range source {
		result[bucket] = make(map[string][]byte, len(values))
		for key, value := range values {
			result[bucket][key] = append([]byte(nil), value...)
		}
	}
	return result
}

func hasPrefix(value, prefix []byte) bool {
	if len(prefix) > len(value) {
		return false
	}
	for i := range prefix {
		if value[i] != prefix[i] {
			return false
		}
	}
	return true
}

var _ Engine = (*MemoryEngine)(nil)
