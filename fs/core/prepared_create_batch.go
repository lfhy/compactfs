package core

import (
	"context"
	"errors"
	"sync"

	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/quota"
)

// CreateFileBatchItem describes one sparse regular file in a bounded create
// batch. Permissions and ownership match CreateFile.
type CreateFileBatchItem struct {
	Name string
	Size int64
}

type quotaCreateBatchAdmission struct {
	quota *quota.State
	inode uint64
}

func (a *quotaCreateBatchAdmission) Rollback() {
	if a != nil && a.quota != nil {
		a.quota.AbortCreate(a.inode)
	}
}

func (a *quotaCreateBatchAdmission) Conserve() {
	if a != nil && a.quota != nil {
		a.quota.CommitCreate(a.inode)
	}
}

// PreparedCreateFileBatch owns the topology/quota barriers and namespace
// mutation reservation for several new files until Publish, Abort or an
// indeterminate terminal path. No dentry or open handle is visible before the
// one exact namespace sequence is published.
type PreparedCreateFileBatch struct {
	fs    *FileSystem
	plan  *meta.PreparedCreateBatch
	names []string

	mu   sync.Mutex
	done bool
}

// PrepareCreateFileBatch is the bounded multi-file ordered-range form of
// CreateFile. It acquires the same topology-then-quota order once, reserves
// quota for every prospective inode, and constructs one namespace command.
func (f *FileSystem) PrepareCreateFileBatch(ctx context.Context, parent uint64, items []CreateFileBatchItem) (*PreparedCreateFileBatch, error) {
	if f == nil {
		return nil, errors.New("filesystem is nil")
	}
	if len(items) == 0 || len(items) > meta.MaxPreparedCreateBatch {
		return nil, meta.ErrInvalidEntry
	}
	names := make([]string, len(items))
	for index, item := range items {
		if item.Size < 0 {
			return nil, errors.New("invalid file size")
		}
		if err := f.checkFileSize(item.Size); err != nil {
			return nil, err
		}
		names[index] = item.Name
	}
	f.topologyMu.RLock()
	f.quotaSync.RLock()
	preparer, err := f.namespace.BeginPreparedCreate(ctx)
	if err != nil {
		f.quotaSync.RUnlock()
		f.topologyMu.RUnlock()
		return nil, err
	}
	metaItems := make([]meta.CreateBatchItem, len(items))
	for index, item := range items {
		metaItems[index] = meta.CreateBatchItem{Name: item.Name, Mode: 0o600, Size: item.Size}
	}
	plan, err := preparer.PrepareSizedBatch(ctx, parent, metaItems, func(entry meta.Entry) (meta.CreateBatchAdmission, error) {
		if err := f.quota.BeginCreate(entry.Inode, entry.Size); err != nil {
			return nil, err
		}
		return &quotaCreateBatchAdmission{quota: f.quota, inode: entry.Inode}, nil
	})
	if err != nil {
		f.quotaSync.RUnlock()
		f.topologyMu.RUnlock()
		return nil, err
	}
	return &PreparedCreateFileBatch{fs: f, plan: plan, names: names}, nil
}

func (p *PreparedCreateFileBatch) Payload() []byte {
	if p == nil {
		return nil
	}
	return p.plan.Payload()
}

func (p *PreparedCreateFileBatch) Len() int {
	if p == nil {
		return 0
	}
	return p.plan.Len()
}

func (p *PreparedCreateFileBatch) Entries() []meta.Entry {
	if p == nil {
		return nil
	}
	return p.plan.Entries()
}

func (p *PreparedCreateFileBatch) BoundSequence() uint64 {
	if p == nil {
		return 0
	}
	return p.plan.BoundSequence()
}

func (p *PreparedCreateFileBatch) Bind(sequence uint64) error {
	if p == nil {
		return meta.ErrPreparedModificationConsumed
	}
	return p.plan.Bind(sequence)
}

// Publish commits every quota reservation, opens every created Handle and
// releases both outer barriers. The Meta plan owns admission rollback/conserve
// on failure, so this method must not apply a second quota outcome.
func (p *PreparedCreateFileBatch) Publish(sequence uint64) ([]*File, error) {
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
		p.fs.quotaSync.RUnlock()
		p.fs.topologyMu.RUnlock()
		return nil, err
	}
	entries := p.plan.Entries()
	files := make([]*File, len(entries))
	capability, replicated := p.fs.namespace.Store().Engine.(meta.DurableReplicatedCommitter)
	for index, entry := range entries {
		p.fs.quota.CommitCreate(entry.Inode)
		file, fresh := p.fs.registerOpenLocked(entry.Inode, p.names[index])
		markCreatedDurable(file.h, fresh, replicated && capability.DurableReplicatedCommit())
		files[index] = file
	}
	p.fs.quotaSync.RUnlock()
	p.fs.topologyMu.RUnlock()
	return files, nil
}

// Abort rolls back all provisional quota and namespace ownership.
func (p *PreparedCreateFileBatch) Abort() {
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
	p.plan.Abort()
	p.fs.quotaSync.RUnlock()
	p.fs.topologyMu.RUnlock()
}

// AbandonIndeterminate conserves quota and skips the complete prospective inode
// range after an unknown ordered-range outcome.
func (p *PreparedCreateFileBatch) AbandonIndeterminate() {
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
	p.plan.AbandonIndeterminate()
	p.fs.quotaSync.RUnlock()
	p.fs.topologyMu.RUnlock()
}

// FailClosed releases an unpublished reservation or poisons an already
// published namespace when handles cannot be returned.
func (p *PreparedCreateFileBatch) FailClosed() {
	if p == nil {
		return
	}
	p.mu.Lock()
	unpublished := !p.done
	if unpublished {
		p.done = true
	}
	p.mu.Unlock()
	p.plan.FailClosed()
	if unpublished {
		p.fs.quotaSync.RUnlock()
		p.fs.topologyMu.RUnlock()
	}
}
