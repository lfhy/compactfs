// Package raftstore provides a bbolt-backed LogStore and StableStore for the
// upstream HashiCorp Raft engine.
//
// CompactFS keeps its own weighted-Raft implementation in package raft for
// existing journals. This package only supplies durable storage primitives so a
// versioned HashiCorp engine can be added without borrowing raft-boltdb/v2,
// which currently requires a newer Go toolchain than this module.
//
// A Store owns one bbolt database. All methods are safe for concurrent use by
// the Raft engine: each call is one bbolt transaction, StoreLogs is atomic for
// the whole batch, and bbolt fsyncs on commit. Losing the process after a
// successful StoreLog/StoreLogs/Set means the entry is on stable storage as far
// as this host's filesystem and device cache honour fsync; that is not a claim
// about physical power loss or device caches.
package raftstore

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils"
	bolt "go.etcd.io/bbolt"
)

var (
	logsBucket   = []byte("raft-logs-v1")
	stableBucket = []byte("raft-stable-v1")
	u64Bucket    = []byte("raft-stable-u64-v1")

	errClosed = errors.New("raftstore: store is closed")
)

// Store is a durable raft.LogStore and raft.StableStore in one file.
type Store struct {
	db *bolt.DB
}

// Open creates or reopens the store at path. The parent directory must already
// exist so the caller controls permissions; when this call creates the database,
// Open also syncs the parent directory before returning.
func Open(path string) (*Store, error) {
	return open(path, false)
}

// OpenReadOnly opens an existing store without creating buckets or starting a
// write transaction. It is intended for offline validation and diagnostics.
func OpenReadOnly(path string) (*Store, error) {
	return open(path, true)
}

func open(path string, readOnly bool) (*Store, error) {
	if path == "" {
		return nil, errors.New("raftstore: empty path")
	}
	if _, err := os.Stat(filepath.Dir(path)); err != nil {
		return nil, fmt.Errorf("raftstore: parent directory: %w", err)
	}
	info, statErr := os.Lstat(path)
	created := errors.Is(statErr, os.ErrNotExist)
	if statErr != nil && !created {
		return nil, fmt.Errorf("raftstore: inspect %s: %w", path, statErr)
	}
	if statErr == nil && !info.Mode().IsRegular() {
		return nil, fmt.Errorf("raftstore: %s is %s, want regular file", path, info.Mode().Type())
	}
	db, err := bolt.Open(path, 0o600, &bolt.Options{Timeout: 5 * time.Second, ReadOnly: readOnly})
	if err != nil {
		return nil, fmt.Errorf("raftstore: open %s: %w", path, err)
	}
	if readOnly {
		err = db.View(func(tx *bolt.Tx) error {
			for _, name := range [][]byte{logsBucket, stableBucket, u64Bucket} {
				if tx.Bucket(name) == nil {
					return fmt.Errorf("raftstore: missing bucket %q", name)
				}
			}
			return nil
		})
	} else {
		err = db.Update(func(tx *bolt.Tx) error {
			for _, name := range [][]byte{logsBucket, stableBucket, u64Bucket} {
				if _, err := tx.CreateBucketIfNotExists(name); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("raftstore: create buckets: %w", err)
	}
	if created && !readOnly {
		if err := utils.SyncDir(filepath.Dir(path)); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("raftstore: sync database directory: %w", err)
		}
	}
	return &Store{db: db}, nil
}

// Close releases the database. It is safe to call once; further calls error.
func (s *Store) Close() error {
	if s.db == nil {
		return nil
	}
	err := s.db.Close()
	s.db = nil
	return err
}

// DB exposes the underlying handle for diagnostics only. Callers must not write
// outside the raftstore buckets.
func (s *Store) DB() *bolt.DB { return s.db }

func logKey(index uint64) []byte {
	key := make([]byte, 8)
	binary.BigEndian.PutUint64(key, index)
	return key
}

func (s *Store) tx(read bool, fn func(*bolt.Tx) error) error {
	if s.db == nil {
		return errClosed
	}
	if read {
		return s.db.View(fn)
	}
	return s.db.Update(fn)
}

// FirstIndex implements raft.LogStore.
func (s *Store) FirstIndex() (uint64, error) {
	var index uint64
	err := s.tx(true, func(tx *bolt.Tx) error {
		key, _ := tx.Bucket(logsBucket).Cursor().First()
		if len(key) == 0 {
			return nil
		}
		if len(key) != 8 {
			return fmt.Errorf("raftstore: corrupt log key length %d", len(key))
		}
		index = binary.BigEndian.Uint64(key)
		return nil
	})
	return index, err
}

// LastIndex implements raft.LogStore.
func (s *Store) LastIndex() (uint64, error) {
	var index uint64
	err := s.tx(true, func(tx *bolt.Tx) error {
		key, _ := tx.Bucket(logsBucket).Cursor().Last()
		if len(key) == 0 {
			return nil
		}
		if len(key) != 8 {
			return fmt.Errorf("raftstore: corrupt log key length %d", len(key))
		}
		index = binary.BigEndian.Uint64(key)
		return nil
	})
	return index, err
}

// GetLog implements raft.LogStore. A missing entry returns raft.ErrLogNotFound.
func (s *Store) GetLog(index uint64, out *raft.Log) error {
	if out == nil {
		return errors.New("raftstore: nil log destination")
	}
	err := s.tx(true, func(tx *bolt.Tx) error {
		value := tx.Bucket(logsBucket).Get(logKey(index))
		if value == nil {
			return raft.ErrLogNotFound
		}
		return json.Unmarshal(value, out)
	})
	return err
}

// VisitLogs visits every persisted log in index order in one read transaction.
// It validates each key and its decoded index, including records before a
// compacted snapshot cut. Each callback receives an independently owned Log
// which may be retained. A callback must not reenter Store methods or Close;
// its error stops iteration and is returned unchanged.
func (s *Store) VisitLogs(visit func(*raft.Log) error) error {
	if visit == nil {
		return errors.New("raftstore: nil log visitor")
	}
	return s.tx(true, func(tx *bolt.Tx) error {
		var previous uint64
		cursor := tx.Bucket(logsBucket).Cursor()
		for key, raw := cursor.First(); key != nil; key, raw = cursor.Next() {
			if len(key) != 8 {
				return fmt.Errorf("raftstore: corrupt log key length %d", len(key))
			}
			index := binary.BigEndian.Uint64(key)
			if index == 0 || index <= previous {
				return fmt.Errorf("raftstore: invalid log key index %d after %d", index, previous)
			}
			var log raft.Log
			if err := json.Unmarshal(raw, &log); err != nil {
				return fmt.Errorf("raftstore: decode log %d: %w", index, err)
			}
			if log.Index != index {
				return fmt.Errorf("raftstore: log key index %d differs from record %d", index, log.Index)
			}
			if err := visit(&log); err != nil {
				return err
			}
			previous = index
		}
		return nil
	})
}

// StoreLog implements raft.LogStore.
func (s *Store) StoreLog(log *raft.Log) error {
	if log == nil {
		return errors.New("raftstore: nil log")
	}
	return s.tx(false, func(tx *bolt.Tx) error {
		return putLog(tx, log)
	})
}

// StoreLogs implements raft.LogStore atomically for the whole batch.
func (s *Store) StoreLogs(logs []*raft.Log) error {
	for _, log := range logs {
		if log == nil {
			return errors.New("raftstore: nil log in batch")
		}
	}
	return s.tx(false, func(tx *bolt.Tx) error {
		for _, log := range logs {
			if err := putLog(tx, log); err != nil {
				return err
			}
		}
		return nil
	})
}

func putLog(tx *bolt.Tx, log *raft.Log) error {
	value, err := json.Marshal(log)
	if err != nil {
		return fmt.Errorf("raftstore: encode log %d: %w", log.Index, err)
	}
	return tx.Bucket(logsBucket).Put(logKey(log.Index), value)
}

// DeleteRange implements raft.LogStore. The upstream contract is inclusive at
// both ends: DeleteRange(min, max) removes min through max. Using a half-open
// range here can retain the end of a conflicting suffix during follower
// catch-up and create an uncovered durable-log gap.
func (s *Store) DeleteRange(min, max uint64) error {
	if min > max {
		return nil
	}
	return s.tx(false, func(tx *bolt.Tx) error {
		cursor := tx.Bucket(logsBucket).Cursor()
		for key, _ := cursor.Seek(logKey(min)); key != nil; key, _ = cursor.Next() {
			index := binary.BigEndian.Uint64(key)
			if index > max {
				break
			}
			if err := cursor.Delete(); err != nil {
				return err
			}
		}
		return nil
	})
}

// Set implements raft.StableStore.
func (s *Store) Set(key, val []byte) error {
	if len(key) == 0 {
		return errors.New("raftstore: empty stable key")
	}
	stored := append([]byte(nil), val...)
	return s.tx(false, func(tx *bolt.Tx) error {
		return tx.Bucket(stableBucket).Put(key, stored)
	})
}

// Get implements raft.StableStore.
func (s *Store) Get(key []byte) ([]byte, error) {
	if len(key) == 0 {
		return nil, errors.New("raftstore: empty stable key")
	}
	var out []byte
	err := s.tx(true, func(tx *bolt.Tx) error {
		value := tx.Bucket(stableBucket).Get(key)
		if value == nil {
			return nil
		}
		out = append([]byte(nil), value...)
		return nil
	})
	return out, err
}

// SetUint64 implements raft.StableStore.
func (s *Store) SetUint64(key []byte, val uint64) error {
	if len(key) == 0 {
		return errors.New("raftstore: empty stable key")
	}
	var encoded [8]byte
	binary.BigEndian.PutUint64(encoded[:], val)
	return s.tx(false, func(tx *bolt.Tx) error {
		return tx.Bucket(u64Bucket).Put(key, encoded[:])
	})
}

// GetUint64 implements raft.StableStore. A missing key returns zero.
func (s *Store) GetUint64(key []byte) (uint64, error) {
	if len(key) == 0 {
		return 0, errors.New("raftstore: empty stable key")
	}
	var out uint64
	err := s.tx(true, func(tx *bolt.Tx) error {
		value := tx.Bucket(u64Bucket).Get(key)
		if len(value) == 0 {
			return nil
		}
		if len(value) != 8 {
			return fmt.Errorf("raftstore: corrupt uint64 %q", key)
		}
		out = binary.BigEndian.Uint64(value)
		return nil
	})
	return out, err
}
