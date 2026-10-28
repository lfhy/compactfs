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
	tx := newMemoryWriteTx(e.bucket)
	if err := fn(&tx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	tx.commit()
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

type memoryWriteTx struct {
	base    map[string]map[string][]byte
	writes  map[string]map[string][]byte
	deletes map[string]map[string]struct{}
}

func newMemoryWriteTx(base map[string]map[string][]byte) memoryWriteTx {
	return memoryWriteTx{
		base:    base,
		writes:  make(map[string]map[string][]byte),
		deletes: make(map[string]map[string]struct{}),
	}
}

func (tx *memoryWriteTx) Get(bucket, key []byte) ([]byte, error) {
	bucketName, keyName := string(bucket), string(key)
	if keys := tx.deletes[bucketName]; keys != nil {
		if _, deleted := keys[keyName]; deleted {
			return nil, ErrNotFound
		}
	}
	if values := tx.writes[bucketName]; values != nil {
		if value, ok := values[keyName]; ok {
			return append([]byte(nil), value...), nil
		}
	}
	value, ok := tx.base[bucketName][keyName]
	if !ok {
		return nil, ErrNotFound
	}
	return append([]byte(nil), value...), nil
}

func (tx *memoryWriteTx) ForEach(bucket, prefix []byte, fn func(key, value []byte) error) error {
	bucketName := string(bucket)
	keys := make(map[string]struct{})
	for key := range tx.base[bucketName] {
		if len(prefix) == 0 || hasPrefix([]byte(key), prefix) {
			keys[key] = struct{}{}
		}
	}
	for key := range tx.writes[bucketName] {
		if len(prefix) == 0 || hasPrefix([]byte(key), prefix) {
			keys[key] = struct{}{}
		}
	}
	for key := range tx.deletes[bucketName] {
		delete(keys, key)
	}
	ordered := make([]string, 0, len(keys))
	for key := range keys {
		ordered = append(ordered, key)
	}
	sort.Strings(ordered)
	for _, key := range ordered {
		value, err := tx.Get(bucket, []byte(key))
		if err != nil {
			if err == ErrNotFound {
				continue
			}
			return err
		}
		if err := fn([]byte(key), value); err != nil {
			return err
		}
	}
	return nil
}

func (tx *memoryWriteTx) Put(bucket, key, value []byte) error {
	bucketName, keyName := string(bucket), string(key)
	if tx.writes[bucketName] == nil {
		tx.writes[bucketName] = make(map[string][]byte)
	}
	delete(tx.deletes[bucketName], keyName)
	tx.writes[bucketName][keyName] = append([]byte(nil), value...)
	return nil
}

func (tx *memoryWriteTx) Delete(bucket, key []byte) error {
	bucketName, keyName := string(bucket), string(key)
	if tx.deletes[bucketName] == nil {
		tx.deletes[bucketName] = make(map[string]struct{})
	}
	delete(tx.writes[bucketName], keyName)
	tx.deletes[bucketName][keyName] = struct{}{}
	return nil
}

func (tx *memoryWriteTx) commit() {
	for bucketName, keys := range tx.deletes {
		for keyName := range keys {
			delete(tx.base[bucketName], keyName)
		}
	}
	for bucketName, values := range tx.writes {
		if tx.base[bucketName] == nil {
			tx.base[bucketName] = make(map[string][]byte)
		}
		for keyName, value := range values {
			tx.base[bucketName][keyName] = append([]byte(nil), value...)
		}
	}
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
