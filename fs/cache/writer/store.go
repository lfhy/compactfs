// Package writer provides a durable raw-chunk cache. Namespace references
// are the recovery log: referenced raw chunks are pinned until their backend
// replacement is committed and the metadata log has been synced.
package writer

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/utils"
)

type Stats struct {
	CapacityBytes      int64 `json:"capacity_bytes"`
	UsedBytes          int64 `json:"used_bytes"`
	DirtyBytes         int64 `json:"dirty_bytes"`
	DirtyChunks        int64 `json:"dirty_chunks"`
	CleanBytes         int64 `json:"clean_bytes"`
	ReservedBytes      int64 `json:"reserved_bytes"`
	CleanPutBytes      int64 `json:"clean_put_bytes"`
	PutBytes           int64 `json:"put_bytes"`
	PutNanos           int64 `json:"put_nanos"`
	WaitNanos          int64 `json:"wait_nanos"`
	Evictions          int64 `json:"evictions"`
	ReadHits           int64 `json:"read_hits"`
	ReadMisses         int64 `json:"read_misses"`
	Waiters            int64 `json:"waiters"`
	DirectorySyncs     int64 `json:"directory_syncs"`
	DirectorySyncNanos int64 `json:"directory_sync_nanos"`
	DirectoryCoalesced int64 `json:"directory_coalesced"`
}

// Resize preserves every pin. Callers drain backend work before reducing the
// reservation; a capacity below still-pinned usage is rejected.
func (s *Store) Resize(capacity int64) error {
	if capacity <= 0 {
		return errors.New("raw cache capacity must be positive")
	}
	s.putMu.Lock()
	defer s.putMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	previous := s.capacity
	s.capacity = capacity
	if err := s.evictLocked(0); err != nil {
		s.capacity = previous
		return err
	}
	if s.used > capacity {
		s.capacity = previous
		return syscall.ENOSPC
	}
	s.signalLocked()
	return nil
}

type item struct {
	key     string
	size    int64
	pins    int
	element *list.Element
}

type Store struct {
	root          string
	capacity      int64
	lock          *os.File
	directories   [256]directorySync
	putMu         sync.RWMutex // close gate; independent chunk writes run concurrently
	mu            sync.Mutex
	items         map[string]*item
	writing       map[string]chan struct{}
	lru           list.List // only unpinned objects, oldest at the back
	used          int64
	changed       chan struct{}
	closed        bool
	pinWriters    atomic.Int64
	cleanPutBytes atomic.Int64
	putBytes      atomic.Int64
	putNanos      atomic.Int64
	waitNanos     atomic.Int64
	waiters       atomic.Int64
	evictions     atomic.Int64
	hits          atomic.Int64
	misses        atomic.Int64
	dirSyncs      atomic.Int64
	dirSyncNanos  atomic.Int64
	dirCoalesced  atomic.Int64
}

// Open takes an exclusive process lock. owner identifies the metadata store;
// using another namespace's cache is rejected rather than evicting its data.
// Call Recover before serving requests or adding chunks.
func Open(root string, capacity int64, owner string) (_ *Store, resultErr error) {
	if root == "" || capacity <= 0 || owner == "" {
		return nil, errors.New("writeback root, positive capacity and metadata owner are required")
	}
	absolute, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	root = absolute
	if err := utils.MkdirAll(root, 0o700); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(root, ".lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	defer func() {
		if resultErr != nil {
			_ = lock.Close()
		}
	}()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, fmt.Errorf("writeback cache already in use: %w", err)
	}
	identity := []byte("compactfs-writeback-v1\n" + owner)
	ownerPath := filepath.Join(root, ".owner")
	previous, err := os.ReadFile(ownerPath)
	if errors.Is(err, os.ErrNotExist) {
		file, createErr := os.OpenFile(ownerPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if createErr != nil {
			return nil, createErr
		}
		_, err = file.Write(identity)
		if err == nil {
			err = file.Sync()
		}
		closeErr := file.Close()
		if err == nil {
			err = closeErr
		}
	} else if err == nil && string(previous) != string(identity) {
		return nil, errors.New("writeback cache belongs to another metadata store")
	}
	if err != nil {
		return nil, err
	}
	s := &Store{root: root, capacity: capacity, lock: lock, items: make(map[string]*item), writing: make(map[string]chan struct{}), changed: make(chan struct{})}
	defer func() {
		if resultErr != nil {
			_ = s.closeDirectories()
		}
	}()
	// Precreate shards so each chunk needs to sync just its own parent directory.
	for index := 0; index < 256; index++ {
		path := filepath.Join(root, fmt.Sprintf("%02x", index))
		if err := os.MkdirAll(path, 0o700); err != nil {
			return nil, err
		}
		dir, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		s.directories[index].file = dir
	}
	if err := utils.SyncDir(root); err != nil {
		return nil, err
	}
	if err := utils.SyncDir(filepath.Dir(root)); err != nil {
		return nil, err
	}
	err = filepath.WalkDir(root, func(name string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		if strings.HasPrefix(entry.Name(), ".raw-") || strings.HasPrefix(entry.Name(), ".codec-output-") {
			return os.Remove(name)
		}
		if strings.HasPrefix(entry.Name(), ".") {
			return nil
		}
		if _, err := chunk.Key(entry.Name()); err != nil {
			return fmt.Errorf("invalid writeback file %s: %w", name, err)
		}
		if name != s.filename(entry.Name()) {
			return fmt.Errorf("invalid writeback shard: %s", name)
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		value := &item{key: entry.Name(), size: info.Size()}
		s.items[value.key] = value
		s.used += value.size
		return nil
	})
	if err != nil {
		return nil, err
	}
	return s, nil
}

// Recover pins all raw references before any clean-cache eviction. Missing
// dirty data prevents mounting; it must never turn into a sparse zero chunk.
func (s *Store) Recover(pins map[string]int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, count := range pins {
		if count <= 0 {
			return errors.New("invalid writeback pin count")
		}
		if s.items[key] == nil {
			return fmt.Errorf("missing dirty writeback chunk %s in %s", key, s.root)
		}
	}
	s.lru.Init()
	for key, value := range s.items {
		value.pins = pins[key]
		value.element = nil
		if value.pins == 0 {
			value.element = s.lru.PushFront(value)
		}
	}
	return s.evictLocked(0)
}

// PutPin writes one immutable chunk and makes it durable BEFORE it can be
// referenced by the metadata log. Full dirty caches apply cancellable pressure
// to writers; background workers can continue reading and unpinning chunks.
func (s *Store) PutPin(ctx context.Context, key string, data []byte) error {
	s.pinWriters.Add(1)
	defer s.pinWriters.Add(-1)
	if _, err := chunk.Key(key); err != nil {
		return err
	}
	started := time.Now()
	defer func() { s.putNanos.Add(time.Since(started).Nanoseconds()) }()
	s.putMu.RLock()
	defer s.putMu.RUnlock()
	if int64(len(data)) > s.capacity {
		return syscall.ENOSPC
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return os.ErrClosed
		}
		if value := s.items[key]; value != nil {
			if value.size != int64(len(data)) {
				s.mu.Unlock()
				return errors.New("writeback hash/size mismatch")
			}
			if value.element != nil {
				s.lru.Remove(value.element)
				value.element = nil
			}
			value.pins++
			s.mu.Unlock()
			return nil
		}
		if done := s.writing[key]; done != nil {
			// Same-content writers share the first durable publication. They
			// must not reserve capacity twice or replace each other's pin count.
			changed := s.changed
			s.mu.Unlock()
			select {
			case <-done:
			case <-changed:
			case <-ctx.Done():
				return ctx.Err()
			}
			continue
		}
		if err := s.evictLocked(int64(len(data))); err != nil {
			s.mu.Unlock()
			return err
		}
		if s.used+int64(len(data)) <= s.capacity {
			s.used += int64(len(data))
			s.writing[key] = make(chan struct{})
			s.mu.Unlock()
			break
		}
		changed := s.changed
		s.mu.Unlock()
		waitStarted := time.Now()
		s.waiters.Add(1)
		var waitErr error
		select {
		case <-changed:
		case <-ctx.Done():
			waitErr = ctx.Err()
		}
		s.waiters.Add(-1)
		s.waitNanos.Add(time.Since(waitStarted).Nanoseconds())
		if waitErr != nil {
			return waitErr
		}
	}
	return s.publishReserved(ctx, key, data, 1)
}

// publishReserved owns a capacity reservation and same-key publication slot.
// putMu must remain held until durable publication and slot release finish.
func (s *Store) publishReserved(ctx context.Context, key string, data []byte, pins int) (resultErr error) {
	defer func() {
		s.mu.Lock()
		if resultErr != nil {
			s.used -= int64(len(data))
		}
		close(s.writing[key])
		delete(s.writing, key)
		s.signalLocked()
		s.mu.Unlock()
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	if pins == 0 && chunk.Hash(data) != key {
		return errors.New("clean raw chunk hash mismatch")
	}
	name := s.filename(key)
	tmp, err := os.CreateTemp(filepath.Dir(name), ".raw-")
	if err != nil {
		return err
	}
	defer func() { _ = tmp.Close(); _ = os.Remove(tmp.Name()) }()
	if _, err := tmp.Write(data); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// The raw bytes and file length must reach stable storage before the
	// namespace can reference this name. fdatasync avoids flushing unrelated
	// timestamp/inode metadata on Linux; the directory sync below still makes
	// the rename durable and remains part of the publication boundary.
	if err := utils.SyncFileData(tmp); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), name); err != nil {
		return err
	}
	if err := s.directories[shardIndex(key)].sync(s); err != nil {
		_ = os.Remove(name)
		return err
	}
	s.mu.Lock()
	value := &item{key: key, size: int64(len(data)), pins: pins}
	s.items[key] = value
	if pins == 0 {
		value.element = s.lru.PushFront(value)
	}
	s.mu.Unlock()
	if pins == 0 {
		s.cleanPutBytes.Add(int64(len(data)))
	} else {
		s.putBytes.Add(int64(len(data)))
	}
	return nil
}

// PutClean opportunistically publishes verified decoded data without a pin.
// It never waits for capacity, another publisher, or dirty writers, and never
// evicts existing cache data. Five percent (at least one incoming chunk) stays
// free for dirty admission. False means an existing object or pressure skipped
// the fill. A successful fill uses the same crash-safe publication as PutPin.
func (s *Store) PutClean(ctx context.Context, key string, data []byte) (bool, error) {
	if _, err := chunk.Key(key); err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	s.putMu.RLock()
	defer s.putMu.RUnlock()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false, os.ErrClosed
	}
	size := int64(len(data))
	reserve := s.capacity / 20
	if reserve < size {
		reserve = size
	}
	if s.items[key] != nil || s.writing[key] != nil || s.pinWriters.Load() > 0 ||
		s.waiters.Load() > 0 || size > s.capacity-reserve || s.used > s.capacity-reserve-size {
		s.mu.Unlock()
		return false, nil
	}
	s.used += size
	s.writing[key] = make(chan struct{})
	s.mu.Unlock()
	err := s.publishReserved(ctx, key, data, 0)
	return err == nil, err
}

// Unpin must follow durable metadata retirement. Clean raw data is retained
// for range reads and is evicted only when space is needed by new writes.
func (s *Store) Unpin(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	value := s.items[key]
	if value == nil || value.pins <= 0 {
		return
	}
	value.pins--
	if value.pins == 0 {
		value.element = s.lru.PushFront(value)
	}
	s.signalLocked()
}

// Pin protects an already published object while an independent metadata
// snapshot is prepared. The caller must Unpin after copying/uploading it.
func (s *Store) Pin(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return os.ErrClosed
	}
	value := s.items[key]
	if value == nil {
		return fmt.Errorf("missing snapshot raw chunk %s", key)
	}
	if value.element != nil {
		s.lru.Remove(value.element)
		value.element = nil
	}
	value.pins++
	return nil
}

// OpenChunk opens under the eviction lock. An unlinked clean object remains
// readable through the returned fd until the caller closes it.
func (s *Store) OpenChunk(key string) (*os.File, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	value := s.items[key]
	if value == nil {
		s.misses.Add(1)
		return nil, false, nil
	}
	file, err := os.Open(s.filename(key))
	if err != nil {
		return nil, false, err
	}
	if value.element != nil {
		s.lru.MoveToFront(value.element)
	}
	s.hits.Add(1)
	return file, true, nil
}

func (s *Store) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	stats := Stats{CapacityBytes: s.capacity, UsedBytes: s.used,
		CleanPutBytes: s.cleanPutBytes.Load(), PutBytes: s.putBytes.Load(), PutNanos: s.putNanos.Load(), WaitNanos: s.waitNanos.Load(),
		Evictions: s.evictions.Load(), ReadHits: s.hits.Load(), ReadMisses: s.misses.Load(), Waiters: s.waiters.Load()}
	stats.DirectorySyncs = s.dirSyncs.Load()
	stats.DirectorySyncNanos = s.dirSyncNanos.Load()
	stats.DirectoryCoalesced = s.dirCoalesced.Load()
	for _, value := range s.items {
		if value.pins > 0 {
			stats.DirtyBytes += value.size
			stats.DirtyChunks++
		} else {
			stats.CleanBytes += value.size
		}
	}
	stats.ReservedBytes = s.used - stats.DirtyBytes - stats.CleanBytes
	return stats
}

// UnderPressure reports blocked disk admission so the uploader can expedite
// metadata retirement instead of waiting for the periodic group commit.
func (s *Store) UnderPressure() bool { return s.waiters.Load() > 0 }

func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.signalLocked()
	s.mu.Unlock()
	s.putMu.Lock()
	defer s.putMu.Unlock()
	return errors.Join(s.closeDirectories(), s.lock.Close())
}

func (s *Store) closeDirectories() error {
	var result error
	for i := range s.directories {
		if file := s.directories[i].file; file != nil {
			result = errors.Join(result, file.Close())
		}
	}
	return result
}

func (s *Store) filename(key string) string { return filepath.Join(s.root, key[:2], key) }
func (s *Store) signalLocked()              { close(s.changed); s.changed = make(chan struct{}) }

func (s *Store) evictLocked(reserve int64) error {
	for s.used+reserve > s.capacity && s.lru.Len() > 0 {
		last := s.lru.Back()
		value := last.Value.(*item)
		if err := os.Remove(s.filename(value.key)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		s.used -= value.size
		delete(s.items, value.key)
		s.lru.Remove(last)
		s.evictions.Add(1)
	}
	return nil
}
