package core

import (
	"context"
	"errors"
	"sync"

	"github.com/lfhy/compactfs/fs/meta"
)

// PreparedCreateFile reserves one sparse-file creation through the prospective
// namespace publication. It holds the same topology/quota order as CreateFile
// across the caller's ordered Authority range and publishes the open handle only
// after that whole range succeeded.
type PreparedCreateFile struct {
	fs       *FileSystem
	plan     *meta.PreparedCreate
	name     string
	admitted uint64

	mu   sync.Mutex
	done bool
}

// PrepareCreateFile is the optional ordered-range form of CreateFile. The
// caller must submit plan.Payload() in a range, bind its exact sequence, then
// call Publish(sequence) or Abort. It reuses the ordinary create quota and name
// checks; no RAM dentry or open handle exists before Publish succeeds.
func (f *FileSystem) PrepareCreateFile(ctx context.Context, parent uint64, name string, size int64) (*PreparedCreateFile, error) {
	if f == nil {
		return nil, errors.New("filesystem is nil")
	}
	if size < 0 {
		return nil, errors.New("invalid file size")
	}
	if err := f.checkFileSize(size); err != nil {
		return nil, err
	}
	// Same lock order as CreateFile: topology, then quota.
	f.topologyMu.RLock()
	f.quotaSync.RLock()
	preparer, err := f.namespace.BeginPreparedCreate(ctx)
	if err != nil {
		f.quotaSync.RUnlock()
		f.topologyMu.RUnlock()
		return nil, err
	}
	admitted := uint64(0)
	plan, err := preparer.PrepareSized(ctx, parent, name, 0o600, 0, 0, size, func(entry meta.Entry) error {
		if err := f.quota.BeginCreate(entry.Inode, size); err != nil {
			return err
		}
		admitted = entry.Inode
		return nil
	})
	if err != nil {
		if admitted != 0 {
			f.quota.AbortCreate(admitted)
		}
		f.quotaSync.RUnlock()
		f.topologyMu.RUnlock()
		return nil, err
	}
	return &PreparedCreateFile{fs: f, plan: plan, name: name, admitted: admitted}, nil
}

func (p *PreparedCreateFile) Payload() []byte {
	if p == nil {
		return nil
	}
	return p.plan.Payload()
}

func (p *PreparedCreateFile) Inode() uint64 {
	if p == nil {
		return 0
	}
	return p.plan.Inode()
}

// Entry returns the prospective namespace entry. It contains no chunks and is
// stable until Publish or Abort.
func (p *PreparedCreateFile) Entry() meta.Entry {
	if p == nil {
		return meta.Entry{}
	}
	return p.plan.Entry()
}

func (p *PreparedCreateFile) Bind(sequence uint64) error {
	if p == nil {
		return meta.ErrPreparedModificationConsumed
	}
	return p.plan.Bind(sequence)
}

// Publish installs the namespace image, commits the quota reservation and
// returns the newly opened core handle. A sequence mismatch publishes nothing
// and releases every reservation.
func (p *PreparedCreateFile) Publish(sequence uint64) (*File, error) {
	if p == nil {
		return nil, meta.ErrPreparedModificationConsumed
	}
	p.mu.Lock()
	if p.done {
		p.mu.Unlock()
		return nil, meta.ErrPreparedModificationConsumed
	}
	if p.plan.BoundSequence() == 0 {
		p.mu.Unlock()
		return nil, meta.ErrPreparedModificationUnbound
	}
	p.done = true
	p.mu.Unlock()
	if err := p.plan.Publish(sequence); err != nil {
		if errors.Is(err, meta.ErrPreparedModificationSequence) {
			// The namespace sets its sticky recovery barrier for a mismatch
			// because the native command may already have applied. Quota must
			// follow the same conservative outcome rather than accepting a new
			// reservation for an inode that may appear on restart.
			p.fs.quota.CommitCreate(p.admitted)
		} else {
			p.fs.quota.AbortCreate(p.admitted)
		}
		p.fs.quotaSync.RUnlock()
		p.fs.topologyMu.RUnlock()
		return nil, err
	}
	p.fs.quota.CommitCreate(p.admitted)
	file := p.fs.registerOpenLocked(p.plan.Inode(), p.name)
	if capability, ok := p.fs.namespace.Store().Engine.(meta.DurableReplicatedCommitter); ok && capability.DurableReplicatedCommit() {
		generation := file.h.dirtyGeneration.Load()
		file.h.markDurableAt(generation, true)
	} else {
		file.h.markDirty()
	}
	p.fs.quotaSync.RUnlock()
	p.fs.topologyMu.RUnlock()
	return file, nil
}

// Abort releases the name reservation, quota admission and both topology
// barriers without publishing a dentry or handle.
func (p *PreparedCreateFile) Abort() {
	if p == nil {
		return
	}
	p.mu.Lock()
	if p.done {
		p.mu.Unlock()
		return
	}
	p.done = true
	p.mu.Unlock()
	p.fs.quota.AbortCreate(p.admitted)
	p.plan.Abort()
	p.fs.quotaSync.RUnlock()
	p.fs.topologyMu.RUnlock()
}

// AbandonIndeterminate releases local gates without publishing RAM after the
// ordered range has an unknown outcome. Quota is committed conservatively so a
// create that later appears can never be under-accounted.
func (p *PreparedCreateFile) AbandonIndeterminate() {
	if p == nil {
		return
	}
	p.mu.Lock()
	if p.done {
		p.mu.Unlock()
		return
	}
	p.done = true
	p.mu.Unlock()
	p.fs.quota.CommitCreate(p.admitted)
	p.plan.AbandonIndeterminate()
	p.fs.quotaSync.RUnlock()
	p.fs.topologyMu.RUnlock()
}

// FailClosed releases an unpublished reservation or poisons an already
// published namespace when the handler cannot return the created handle.
// Quota is committed conservatively in either case so a native create that
// appears after restart is never under-accounted.
func (p *PreparedCreateFile) FailClosed() {
	if p == nil {
		return
	}
	p.mu.Lock()
	unpublished := !p.done
	if unpublished {
		p.done = true
	}
	p.mu.Unlock()
	if !unpublished {
		p.plan.FailClosed()
		return
	}
	p.fs.quota.CommitCreate(p.admitted)
	p.plan.FailClosed()
	p.plan.AbandonIndeterminate()
	p.fs.quotaSync.RUnlock()
	p.fs.topologyMu.RUnlock()
}
