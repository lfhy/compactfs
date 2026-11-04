// Package pebble provides an experimental, bounded-memory inode/dentry store.
// It does not yet replace compactfs's chunk-aware Namespace or volume backups.
package pebble

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"strings"
	"sync"
	"time"

	pdb "github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/bloom"
	"github.com/lfhy/compactfs/fs/meta"
)

var (
	ErrClosed   = errors.New("metadata store is closed")
	ErrCorrupt  = errors.New("invalid pebble metadata record")
	ErrNotEmpty = errors.New("directory is not empty")
	ErrCycle    = errors.New("directory rename creates a cycle")
)

// Options controls the two main memory consumers, not total process RSS.
type Options struct {
	CacheBytes    int64
	MemTableBytes uint64
	// NoSync acknowledges WAL writes before fsync. Call Sync before claiming
	// durability. The default synchronizes every successful mutation.
	NoSync bool
}

// Attr is independent of dentry names. Parent is meaningful only on directories.
type Attr struct {
	Inode, Parent, Size uint64
	Mode, UID, GID      uint32
	Nlink               uint32
	Kind                meta.Kind
	Atime, Mtime, Ctime int64 // Unix nanoseconds
}

type Entry struct {
	Name string
	Attr Attr
}

type Store struct {
	lifecycle sync.RWMutex
	writes    sync.Mutex
	db        *pdb.DB
	writeOpts *pdb.WriteOptions
	writeErr  error // protected by writes
	closed    bool  // protected by lifecycle
}

// Open recovers the WAL without loading a namespace into Go maps.
func Open(directory string, options Options) (*Store, error) {
	if options.CacheBytes == 0 {
		options.CacheBytes = 64 << 20
	}
	if options.MemTableBytes == 0 {
		options.MemTableBytes = 16 << 20
	}
	if directory == "" || options.CacheBytes < 1 || options.MemTableBytes < 256<<10 || options.MemTableBytes > 1<<30 {
		return nil, errors.New("directory and positive cache required; memtable must be 256 KiB..1 GiB")
	}
	var levels [7]pdb.LevelOptions
	for i := range levels {
		levels[i].FilterPolicy = bloom.FilterPolicy(10)
	}
	db, err := pdb.Open(directory, &pdb.Options{
		CacheSize: options.CacheBytes, MemTableSize: options.MemTableBytes,
		MemTableStopWritesThreshold: 2, MaxOpenFiles: 256, Levels: levels,
	})
	if err != nil {
		return nil, err
	}
	s := &Store{db: db, writeOpts: pdb.Sync}
	if options.NoSync {
		s.writeOpts = pdb.NoSync
	}
	if err := s.initialize(); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return s, nil
}

func (s *Store) initialize() error {
	value, closer, err := s.db.Get([]byte("V"))
	if err == nil {
		valid := len(value) == 1 && value[0] == 1
		err = closer.Close()
		if !valid {
			return ErrCorrupt
		}
		if err != nil {
			return err
		}
		root, err := getAttr(s.db, 1)
		if err != nil || root.Kind != meta.KindDirectory || root.Parent != 1 {
			return errors.Join(ErrCorrupt, err)
		}
		_, err = nextInode(s.db)
		return err
	}
	if !errors.Is(err, pdb.ErrNotFound) {
		return err
	}
	it, err := s.db.NewIter(nil)
	if err != nil {
		return err
	}
	nonempty := it.First()
	err = errors.Join(it.Error(), it.Close())
	if err != nil {
		return err
	}
	if nonempty {
		return ErrCorrupt // never overwrite an unrecognized directory
	}
	now := time.Now().UnixNano()
	root := Attr{Inode: 1, Parent: 1, Kind: meta.KindDirectory, Mode: 0755, Nlink: 2, Atime: now, Mtime: now, Ctime: now}
	b := s.db.NewBatch()
	defer b.Close()
	if err := b.Set([]byte("V"), []byte{1}, nil); err != nil {
		return err
	}
	if err := b.Set([]byte("N"), uintKey(2), nil); err != nil {
		return err
	}
	if err := putAttr(b, root); err != nil {
		return err
	}
	return b.Commit(pdb.Sync)
}

type getter interface {
	Get([]byte) ([]byte, io.Closer, error)
}

func uintKey(inode uint64) []byte {
	return binary.BigEndian.AppendUint64(nil, inode)
}

func inodeKey(inode uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte{'I'}, inode)
}

func dentryKey(parent uint64, name string) []byte {
	return append(binary.BigEndian.AppendUint64([]byte{'D'}, parent), name...)
}

func validName(name string) bool {
	return name != "" && name != "." && name != ".." && len(name) <= 255 && !strings.ContainsAny(name, "/\x00")
}

const attrBytes = 72

func putAttr(b *pdb.Batch, a Attr) error {
	var data [attrBytes]byte
	data[0] = 1
	data[1] = byte(a.Kind)
	for i, v := range []uint64{a.Inode, a.Parent, a.Size, uint64(a.Atime), uint64(a.Mtime), uint64(a.Ctime)} {
		binary.BigEndian.PutUint64(data[8+i*8:], v)
	}
	for i, v := range []uint32{a.Mode, a.UID, a.GID, a.Nlink} {
		binary.BigEndian.PutUint32(data[56+i*4:], v)
	}
	return b.Set(inodeKey(a.Inode), data[:], nil)
}

func getAttr(g getter, inode uint64) (Attr, error) {
	data, closer, err := g.Get(inodeKey(inode))
	if errors.Is(err, pdb.ErrNotFound) {
		return Attr{}, meta.ErrNotFound
	}
	if err != nil {
		return Attr{}, err
	}
	defer closer.Close()
	if len(data) != attrBytes || data[0] != 1 {
		return Attr{}, ErrCorrupt
	}
	a := Attr{Kind: meta.Kind(data[1]),
		Inode: binary.BigEndian.Uint64(data[8:]), Parent: binary.BigEndian.Uint64(data[16:]), Size: binary.BigEndian.Uint64(data[24:]),
		Atime: int64(binary.BigEndian.Uint64(data[32:])), Mtime: int64(binary.BigEndian.Uint64(data[40:])), Ctime: int64(binary.BigEndian.Uint64(data[48:])),
		Mode: binary.BigEndian.Uint32(data[56:]), UID: binary.BigEndian.Uint32(data[60:]), GID: binary.BigEndian.Uint32(data[64:]), Nlink: binary.BigEndian.Uint32(data[68:])}
	if a.Inode != inode || a.Nlink == 0 || (a.Kind != meta.KindDirectory && a.Kind != meta.KindFile) {
		return Attr{}, ErrCorrupt
	}
	return a, nil
}

func getDentry(g getter, parent uint64, name string) (uint64, meta.Kind, error) {
	data, closer, err := g.Get(dentryKey(parent, name))
	if errors.Is(err, pdb.ErrNotFound) {
		return 0, 0, meta.ErrNotFound
	}
	if err != nil {
		return 0, 0, err
	}
	defer closer.Close()
	if len(data) != 9 || (meta.Kind(data[8]) != meta.KindDirectory && meta.Kind(data[8]) != meta.KindFile) {
		return 0, 0, ErrCorrupt
	}
	return binary.BigEndian.Uint64(data), meta.Kind(data[8]), nil
}

func putDentry(b *pdb.Batch, parent uint64, name string, a Attr) error {
	return b.Set(dentryKey(parent, name), append(uintKey(a.Inode), byte(a.Kind)), nil)
}

func nextInode(g getter) (uint64, error) {
	v, closer, err := g.Get([]byte("N"))
	if err != nil {
		return 0, err
	}
	defer closer.Close()
	if len(v) != 8 || binary.BigEndian.Uint64(v) < 2 {
		return 0, ErrCorrupt
	}
	return binary.BigEndian.Uint64(v), nil
}

func directory(g getter, inode uint64) (Attr, error) {
	a, err := getAttr(g, inode)
	if err == nil && a.Kind != meta.KindDirectory {
		err = meta.ErrNotDirectory
	}
	return a, err
}

func (s *Store) acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.lifecycle.RLock()
	if s.closed {
		s.lifecycle.RUnlock()
		return ErrClosed
	}
	return nil
}

func (s *Store) write(ctx context.Context, fn func(*pdb.Batch) error) error {
	if err := s.acquire(ctx); err != nil {
		return err
	}
	defer s.lifecycle.RUnlock()
	s.writes.Lock()
	defer s.writes.Unlock()
	if s.writeErr != nil {
		return s.writeErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	b := s.db.NewIndexedBatch()
	defer b.Close()
	if err := fn(b); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Once commit starts, return its actual result even if ctx is canceled.
	s.writeErr = b.Commit(s.writeOpts)
	return s.writeErr
}

func (s *Store) GetAttr(ctx context.Context, inode uint64) (Attr, error) {
	if err := s.acquire(ctx); err != nil {
		return Attr{}, err
	}
	defer s.lifecycle.RUnlock()
	return getAttr(s.db, inode)
}

func (s *Store) Lookup(ctx context.Context, parent uint64, name string) (Attr, error) {
	if !validName(name) {
		return Attr{}, meta.ErrInvalidName
	}
	if err := s.acquire(ctx); err != nil {
		return Attr{}, err
	}
	defer s.lifecycle.RUnlock()
	view := s.db.NewSnapshot()
	defer view.Close()
	ino, kind, err := getDentry(view, parent, name)
	if err != nil {
		if errors.Is(err, meta.ErrNotFound) {
			if _, parentErr := directory(view, parent); parentErr != nil {
				return Attr{}, parentErr
			}
		}
		return Attr{}, err
	}
	a, err := getAttr(view, ino)
	if err == nil && a.Kind != kind {
		err = ErrCorrupt
	}
	return a, err
}

func (s *Store) Create(ctx context.Context, parent uint64, name string, attr Attr) (Attr, error) {
	if !validName(name) || (attr.Kind != meta.KindFile && attr.Kind != meta.KindDirectory) {
		return Attr{}, meta.ErrInvalidName
	}
	var result Attr
	err := s.write(ctx, func(b *pdb.Batch) error {
		p, err := directory(b, parent)
		if err != nil {
			return err
		}
		if _, _, err := getDentry(b, parent, name); !errors.Is(err, meta.ErrNotFound) {
			if err == nil {
				return meta.ErrExists
			}
			return err
		}
		ino, err := nextInode(b)
		if err != nil {
			return err
		}
		if ino == math.MaxUint64 {
			return errors.New("inode numbers exhausted")
		}
		now := time.Now().UnixNano()
		result = attr
		result.Inode, result.Parent, result.Nlink = ino, 0, 1
		result.Mode &= 07777
		result.Atime, result.Mtime, result.Ctime = now, now, now
		if attr.Kind == meta.KindDirectory {
			result.Parent, result.Size, result.Nlink = parent, 0, 2
			if p.Nlink == math.MaxUint32 {
				return errors.New("directory link count exhausted")
			}
			p.Nlink++
		}
		p.Mtime, p.Ctime = now, now
		if err := putAttr(b, p); err != nil {
			return err
		}
		if err := putAttr(b, result); err != nil {
			return err
		}
		if err := putDentry(b, parent, name, result); err != nil {
			return err
		}
		return b.Set([]byte("N"), uintKey(ino+1), nil)
	})
	if err != nil {
		return Attr{}, err
	}
	return result, nil
}

// ReadDir returns attributes from one snapshot, ordered strictly after cursor.
// The last returned Name is the next cursor. Empty output means EOF. Concurrent
// mutations can be visible on subsequent pages; no snapshot outlives this call.
func (s *Store) ReadDir(ctx context.Context, parent uint64, cursor string, limit int) ([]Entry, error) {
	if limit < 1 || limit > meta.MaxDirectoryPageSize {
		return nil, errors.New("directory limit must be 1..4096")
	}
	if err := s.acquire(ctx); err != nil {
		return nil, err
	}
	defer s.lifecycle.RUnlock()
	view := s.db.NewSnapshot()
	defer view.Close()
	if _, err := directory(view, parent); err != nil {
		return nil, err
	}
	lower := dentryKey(parent, "")
	upper := append([]byte(nil), lower...)
	// The key space following D|parent, including parent==MaxUint64.
	for i := len(upper) - 1; i >= 0; i-- {
		upper[i]++
		if upper[i] != 0 {
			upper = upper[:i+1]
			break
		}
	}
	it, err := view.NewIter(&pdb.IterOptions{LowerBound: lower, UpperBound: upper})
	if err != nil {
		return nil, err
	}
	defer it.Close()
	start := dentryKey(parent, cursor)
	valid := it.SeekGE(start)
	if valid && cursor != "" && bytes.Equal(it.Key(), start) {
		valid = it.Next()
	}
	entries := make([]Entry, 0, limit)
	for ; valid && len(entries) < limit; valid = it.Next() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		value := it.Value()
		if len(it.Key()) <= len(lower) || len(value) != 9 {
			return nil, ErrCorrupt
		}
		a, err := getAttr(view, binary.BigEndian.Uint64(value))
		if err != nil {
			return nil, err
		}
		if a.Kind != meta.Kind(value[8]) {
			return nil, ErrCorrupt
		}
		entries = append(entries, Entry{Name: string(it.Key()[len(lower):]), Attr: a})
	}
	return entries, it.Error()
}

// Sync establishes a WAL durability boundary after all prior writes.
func (s *Store) Sync(ctx context.Context) error {
	if err := s.acquire(ctx); err != nil {
		return err
	}
	defer s.lifecycle.RUnlock()
	s.writes.Lock()
	defer s.writes.Unlock()
	if s.writeErr != nil {
		return s.writeErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.writeErr = s.db.LogData(nil, pdb.Sync)
	return s.writeErr
}

// Metrics exposes block cache, WAL, MemTable and SST counters for experiments.
func (s *Store) Metrics() (*pdb.Metrics, error) {
	if err := s.acquire(context.Background()); err != nil {
		return nil, err
	}
	defer s.lifecycle.RUnlock()
	return s.db.Metrics(), nil
}

// Flush moves mutable tables to SST for a repeatable cold-block-cache reopen.
func (s *Store) Flush(ctx context.Context) error {
	if err := s.acquire(ctx); err != nil {
		return err
	}
	defer s.lifecycle.RUnlock()
	return s.db.Flush()
}

func (s *Store) Close() error {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return errors.Join(s.writeErr, s.db.Close())
}
