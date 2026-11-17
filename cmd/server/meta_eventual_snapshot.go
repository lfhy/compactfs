package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
)

// metadataSnapshotCapture borrows the namespace services and Home until
// StopCaptures joins every capture. Its single spool lease bounds aggregate
// disk usage to one image, independently of the configured peer count. Network
// readers hold only that immutable file; they never retain any storage gate.
type metadataSnapshotCapture struct {
	files  *clusterfs.Server
	serial *sync.Mutex
	home   *replica.HomeEngine
	limits meta.MutationSnapshotLimits
	dir    string

	life      context.Context
	cancel    context.CancelFunc
	gate      chan struct{}
	mu        sync.Mutex
	stopping  bool
	failure   error
	lease     *metadataSnapshotReader
	captures  sync.WaitGroup
	stopOnce  sync.Once
	closeOnce sync.Once
	closeErr  error
}

// newMetadataSnapshotCapture creates only its own private sibling directory.
// The enclosing process already owns the metadata writer lock and parent path.
// Spool files are temporary, are not resumed after restart, and are not placed
// in a raw cache which may be disabled or evicted. A process crash can leave
// this private directory behind; construction never removes an earlier run.
func newMetadataSnapshotCapture(metadataPath string, services *namespaceServices, home *replica.HomeEngine, limits meta.MutationSnapshotLimits) (*metadataSnapshotCapture, error) {
	if metadataPath == "" || services == nil || services.Files == nil || services.roots == nil || services.roots.serial == nil || home == nil {
		return nil, errors.New("metadata snapshot capture requires metadata path, namespace services, maintenance serial and Home")
	}
	dir, err := os.MkdirTemp(filepath.Dir(metadataPath), ".compactfs-eventual-snapshot-*")
	if err != nil {
		return nil, err
	}
	life, cancel := context.WithCancel(context.Background())
	c := &metadataSnapshotCapture{files: services.Files, serial: services.roots.serial, home: home, limits: limits, dir: dir, life: life, cancel: cancel, gate: make(chan struct{}, 1)}
	c.gate <- struct{}{}
	return c, nil
}

// Capture waits for the previous reader to close, then drains every namespace
// and captures one shared Home sequence. The maintenance/file/Home lock order
// matches coordinated backup and dynamic namespace publication. No services.mu
// is acquired while the maintenance serial is held. All these gates have been
// released before the returned reader can be used for network transmission.
func (c *metadataSnapshotCapture) Capture(ctx context.Context) (*replica.EventualSnapshot, error) {
	c.mu.Lock()
	if c.stopping {
		err := errors.Join(replica.ErrEventualClosed, c.failure)
		c.mu.Unlock()
		return nil, err
	}
	c.captures.Add(1)
	c.mu.Unlock()
	defer c.captures.Done()

	op, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.life, cancel)
	defer func() { stop(); cancel() }()
	select {
	case <-c.life.Done():
		return nil, replica.ErrEventualClosed
	case <-op.Done():
		return nil, c.captureContext(op)
	case <-c.gate:
	}
	leased := false
	defer func() {
		if !leased {
			c.gate <- struct{}{}
		}
	}()
	if err := c.captureContext(op); err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(c.dir, "image-*")
	if err != nil {
		return nil, err
	}
	defer func() {
		if !leased {
			if err := errors.Join(f.Close(), removeMetadataSnapshotFile(f.Name())); err != nil {
				c.fail(err)
			}
		}
	}()

	var info meta.MutationSnapshotInfo
	err = func() error {
		unlock, err := acquireMaintenanceSerial(op, c.serial)
		if err != nil {
			return err
		}
		defer unlock()
		return c.files.Quiesce(op, func() error {
			var err error
			info, err = c.home.CaptureMutationSnapshot(op, f, c.limits)
			return err
		})
	}()
	if err != nil {
		return nil, err
	}
	// Local file I/O after capture cannot delay unrelated Home commits. Sync
	// makes the complete spool image available before a peer can consume it;
	// source restart still recaptures rather than resuming this temporary file.
	if err := c.captureContext(op); err != nil {
		return nil, err
	}
	if err := f.Sync(); err != nil {
		return nil, err
	}
	stat, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if stat.Size() < 0 || uint64(stat.Size()) != info.Bytes {
		return nil, fmt.Errorf("%w: snapshot spool size differs from capture", meta.ErrMutationSnapshot)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopping {
		return nil, errors.Join(replica.ErrEventualClosed, c.failure)
	}
	if err := op.Err(); err != nil {
		return nil, err
	}
	reader := &metadataSnapshotReader{file: f, owner: c}
	c.lease = reader
	leased = true
	return &replica.EventualSnapshot{Info: info, Reader: reader}, nil
}

func (c *metadataSnapshotCapture) captureContext(ctx context.Context) error {
	if c.life.Err() != nil {
		return replica.ErrEventualClosed
	}
	return ctx.Err()
}

func (c *metadataSnapshotCapture) fail(err error) {
	c.mu.Lock()
	c.failure = errors.Join(c.failure, err)
	c.stopping = true
	c.cancel()
	c.mu.Unlock()
}

// StopCaptures seals admission, cancels waiters and joins admitted captures
// before namespace services may close. An already issued reader remains valid
// so the caller can independently stop and join network senders.
func (c *metadataSnapshotCapture) StopCaptures() {
	c.stopOnce.Do(func() {
		c.mu.Lock()
		c.stopping = true
		c.cancel()
		c.mu.Unlock()
	})
	c.captures.Wait()
}

// Close runs after sender join. It releases an outstanding reader, removes
// only this instance's private spool directory, and never closes borrowed
// file services, maintenance state or Home.
func (c *metadataSnapshotCapture) Close() error {
	c.closeOnce.Do(func() {
		c.StopCaptures()
		c.mu.Lock()
		reader := c.lease
		c.mu.Unlock()
		if reader != nil {
			c.closeErr = reader.Close()
		}
		c.mu.Lock()
		c.closeErr = errors.Join(c.closeErr, c.failure)
		c.mu.Unlock()
		c.closeErr = errors.Join(c.closeErr, os.RemoveAll(c.dir))
	})
	return c.closeErr
}

type metadataSnapshotReader struct {
	file  *os.File
	owner *metadataSnapshotCapture
	once  sync.Once
	err   error
}

func (r *metadataSnapshotReader) Read(p []byte) (int, error) { return r.file.Read(p) }

func (r *metadataSnapshotReader) Close() error {
	r.once.Do(func() {
		r.err = errors.Join(r.file.Close(), removeMetadataSnapshotFile(r.file.Name()))
		if r.err != nil {
			// Do not allocate a second image if the first could not be removed.
			r.owner.fail(r.err)
		}
		r.owner.mu.Lock()
		r.owner.lease = nil
		r.owner.mu.Unlock()
		r.owner.gate <- struct{}{}
	})
	return r.err
}

func removeMetadataSnapshotFile(path string) error {
	err := os.Remove(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}
