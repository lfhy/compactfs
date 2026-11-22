package meta

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	pdb "github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"go.etcd.io/bbolt"
)

// ErrReadOnly is returned by an explicitly read-only metadata engine. Opening
// in this mode never creates directories, databases, headers, owner locks or
// WAL entries and never repairs an incomplete native tail.
var ErrReadOnly = errors.New("metadata engine is read-only")

// OpenReadOnly opens an existing metadata database for inspection. Missing,
// foreign or incomplete storage is rejected without initialization or repair.
// Callers which require a stable snapshot across processes must still hold the
// appropriate external writer lock; this function only guarantees no mutation
// from the metadata open or read path.
func OpenReadOnly(options Options) (Engine, error) {
	if options.Path == "" {
		return nil, errors.New("metadata path required")
	}
	options.Path = filepath.Clean(options.Path)
	if _, err := os.Lstat(options.Path); errors.Is(err, os.ErrNotExist) {
		return nil, errors.New("metadata does not exist; read-only open never initializes storage")
	} else if err != nil {
		return nil, err
	}
	kind, err := options.Kind()
	if err != nil {
		return nil, err
	}
	switch kind {
	case EngineBolt:
		return openBoltReadOnly(options.Path)
	case EnginePebble:
		return openPebbleReadOnly(options.Path, options.CacheBytes)
	case EngineNative:
		return openNativeReadOnly(options.Path)
	default:
		return nil, fmt.Errorf("unsupported read-only metadata engine %q", kind)
	}
}

type boltReadEngine struct {
	mu     sync.RWMutex
	db     *bbolt.DB
	closed bool
}

func openBoltReadOnly(path string) (*boltReadEngine, error) {
	db, err := bbolt.Open(path, 0o600, &bbolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return nil, fmt.Errorf("open read-only bbolt metadata: %w", err)
	}
	return &boltReadEngine{db: db}, nil
}

func (e *boltReadEngine) Name() string { return EngineBolt }

func (e *boltReadEngine) View(ctx context.Context, fn func(ReadTx) error) error {
	if fn == nil {
		return errors.New("nil metadata view")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return errors.New("metadata database is closed")
	}
	return e.db.View(func(tx *bbolt.Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return fn(boltReadTx{tx: tx})
	})
}

func (e *boltReadEngine) Update(ctx context.Context, _ func(Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return ErrReadOnly
}

func (e *boltReadEngine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil
	}
	e.closed = true
	return e.db.Close()
}

type pebbleReadEngine struct {
	mu     sync.RWMutex
	db     *pdb.DB
	closed bool
}

func openPebbleReadOnly(directory string, cacheBytes int64) (*pebbleReadEngine, error) {
	if cacheBytes == 0 {
		cacheBytes = 16 << 20
	}
	if cacheBytes < 0 {
		return nil, errors.New("Pebble read-only cache must not be negative")
	}
	// Pebble creates and truncates its LOCK file even for a read-only open.
	// Inspect the format first and suppress that one filesystem mutation. The
	// caller is responsible for excluding a live writer while this snapshot is
	// open; array diagnostics acquire the local metadata writer lock before
	// calling OpenReadOnly.
	description, err := pdb.Peek(directory, vfs.Default)
	if err != nil {
		return nil, fmt.Errorf("inspect Pebble metadata directory: %w", err)
	}
	if !description.Exists {
		return nil, errors.New("directory is not an initialized Pebble metadata database")
	}
	db, err := pdb.Open(directory, &pdb.Options{
		CacheSize:    cacheBytes,
		MaxOpenFiles: 64,
		ReadOnly:     true,
		FS:           pebbleReadOnlyFS{FS: vfs.Default},
	})
	if err != nil {
		return nil, fmt.Errorf("open read-only Pebble metadata: %w", err)
	}
	closeWith := func(openErr error) (*pebbleReadEngine, error) {
		return nil, errors.Join(openErr, db.Close())
	}
	value, closer, err := db.Get([]byte{0})
	if err != nil {
		return closeWith(fmt.Errorf("read Pebble metadata header: %w", err))
	}
	valid := bytes.Equal(value, pebbleHeader)
	closeErr := closer.Close()
	if !valid {
		return closeWith(errors.New("unknown Pebble metadata format"))
	}
	if closeErr != nil {
		return closeWith(closeErr)
	}
	return &pebbleReadEngine{db: db}, nil
}

// pebbleReadOnlyFS keeps Pebble's read-only open from creating or truncating
// LOCK. It deliberately delegates every data operation so Pebble can still
// read existing WAL, manifest and sstable files.
type pebbleReadOnlyFS struct {
	vfs.FS
}

func (pebbleReadOnlyFS) Lock(string) (io.Closer, error) {
	return pebbleNoopCloser{}, nil
}

type pebbleNoopCloser struct{}

func (pebbleNoopCloser) Close() error { return nil }

func (e *pebbleReadEngine) Name() string { return EnginePebble }

func (e *pebbleReadEngine) View(ctx context.Context, fn func(ReadTx) error) error {
	if fn == nil {
		return errors.New("nil metadata view")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return errors.New("metadata database is closed")
	}
	snapshot := e.db.NewSnapshot()
	defer snapshot.Close()
	return fn(pebbleReadTx{reader: snapshot, ctx: ctx})
}

func (e *pebbleReadEngine) Update(ctx context.Context, _ func(Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return ErrReadOnly
}

func (e *pebbleReadEngine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil
	}
	e.closed = true
	return e.db.Close()
}

type nativeReadEngine struct {
	mu     sync.RWMutex
	root   *nativeNode
	closed bool
}

func openNativeReadOnly(directory string) (*nativeReadEngine, error) {
	info, err := os.Lstat(directory)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, errors.New("native metadata path is not a directory")
	}
	native, err := isNativeDirectory(directory)
	if err != nil {
		return nil, err
	}
	if !native {
		return nil, errors.New("directory is not an initialized native metadata database")
	}
	file, err := os.Open(filepath.Join(directory, nativeFileName))
	if err != nil {
		return nil, err
	}
	root, _, replayErr := nativeReplayReadOnly(file)
	closeErr := file.Close()
	if err := errors.Join(replayErr, closeErr); err != nil {
		return nil, fmt.Errorf("open read-only native metadata: %w", err)
	}
	return &nativeReadEngine{root: root}, nil
}

func (e *nativeReadEngine) Name() string { return EngineNative }

func (e *nativeReadEngine) View(ctx context.Context, fn func(ReadTx) error) error {
	if fn == nil {
		return errors.New("nil metadata view")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return errors.New("metadata database is closed")
	}
	return fn(nativeReadTx{root: e.root, ctx: ctx})
}

func (e *nativeReadEngine) Update(ctx context.Context, _ func(Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return ErrReadOnly
}

func (e *nativeReadEngine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.closed = true
	e.root = nil
	return nil
}
