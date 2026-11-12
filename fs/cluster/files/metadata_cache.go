package files

import (
	"container/list"
	"context"
	"errors"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

// MetadataCacheConfig explicitly opts into bounded-stale remote metadata reads.
// It is shared with storage options; nil retains strict per-query authority RPC.
type MetadataCacheConfig = option.MetadataCacheConfig

type metadataKey struct {
	method        string
	inode, parent uint64
	name, cursor  string
	limit         int
}

type metadataItem struct {
	key          metadataKey
	entry        meta.Entry
	entries      []meta.Entry
	dependencies []uint64
	bytes        int64
	expires      time.Time
}

type metadataToken struct {
	epoch, generation uint64
	expires           time.Time
	valid             bool
}

type metadataCache struct {
	mu                       sync.Mutex
	cfg                      MetadataCacheConfig
	items                    map[metadataKey]*list.Element
	byInode                  map[uint64]map[metadataKey]struct{}
	lru                      list.List
	bytes                    int64
	epoch, generation        uint64
	activeMutations          int
	healthy                  bool
	feedUntil                time.Time
	instance, authorityEpoch string
	cursor                   meta.ChangeCursor
}

func newMetadataCache(cfg *MetadataCacheConfig) (*metadataCache, error) {
	if cfg == nil {
		return nil, nil
	}
	normalized, err := cfg.Normalize()
	if err != nil {
		return nil, err
	}
	return &metadataCache{cfg: normalized, items: make(map[metadataKey]*list.Element), byInode: make(map[uint64]map[metadataKey]struct{})}, nil
}

func (m *metadataCache) clearLocked() {
	clear(m.items)
	clear(m.byInode)
	m.lru.Init()
	m.bytes = 0
	m.epoch++
}

func (m *metadataCache) offline() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.clearLocked()
	m.healthy = false
	m.mu.Unlock()
}

func (m *metadataCache) controlError(err error) {
	if m == nil || err == nil {
		return
	}
	// Normal namespace misses and invalid user operations do not turn a
	// healthy subscription off. Authorization, Gate and transport failures do.
	var rpcError *cluster.RPCError
	if errors.As(err, &rpcError) {
		m.offline()
		return
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		switch errno {
		case syscall.ENOENT, syscall.EEXIST, syscall.ENOTDIR, syscall.EISDIR,
			syscall.ENOTEMPTY, syscall.EINVAL, syscall.EBADF, syscall.ENODATA,
			syscall.EOPNOTSUPP, syscall.ERANGE, syscall.ELOOP, syscall.ENAMETOOLONG:
			return
		}
	}
	m.offline()
}

func (m *metadataCache) beginMutation() func() {
	if m == nil {
		return func() {}
	}
	m.mu.Lock()
	m.activeMutations++
	m.clearLocked()
	m.mu.Unlock()
	return func() {
		m.mu.Lock()
		m.clearLocked()
		m.activeMutations--
		m.mu.Unlock()
	}
}

func (m *metadataCache) removeLocked(element *list.Element) {
	item := element.Value.(*metadataItem)
	delete(m.items, item.key)
	m.lru.Remove(element)
	m.bytes -= item.bytes
	for _, inode := range item.dependencies {
		keys := m.byInode[inode]
		delete(keys, item.key)
		if len(keys) == 0 {
			delete(m.byInode, inode)
		}
	}
}

func (m *metadataCache) invalidateInodeLocked(inode uint64) {
	for key := range m.byInode[inode] {
		m.removeLocked(m.items[key])
	}
}

func (m *metadataCache) applyChanges(generation uint64, changes metadataChangeReply, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	page := changes.Page
	if m.generation != generation || m.instance != changes.Instance || m.authorityEpoch != changes.Epoch || page.Reset {
		m.clearLocked()
	} else if len(page.Batches) != 0 {
		// Fence all in-flight fetches, even if only unrelated cached keys survive.
		m.epoch++
		for _, batch := range page.Batches {
			for _, inode := range batch.Inodes {
				m.invalidateInodeLocked(inode.Inode)
			}
			for _, dentry := range batch.Dentries {
				// Parent dependencies also cover pages and all derived names, including
				// directory moves and aliases. No negative names are cached.
				m.invalidateInodeLocked(dentry.Parent)
			}
		}
	}
	m.generation, m.instance, m.authorityEpoch = generation, changes.Instance, changes.Epoch
	m.cursor = page.Next
	m.healthy = page.Next == page.Head
	m.feedUntil = now.Add(metadataFeedLease)
}

func (m *metadataCache) usableLocked(generation uint64, now time.Time) bool {
	if m.healthy && !now.Before(m.feedUntil) {
		m.clearLocked()
		m.healthy = false
	}
	return m.healthy && m.generation == generation && m.activeMutations == 0
}

func (m *metadataCache) get(key metadataKey, generation uint64, now time.Time) (reply, metadataToken, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	token := metadataToken{epoch: m.epoch, generation: generation, expires: now.Add(m.cfg.TTL)}
	if !m.usableLocked(generation, now) {
		return reply{}, token, false
	}
	token.epoch, token.valid = m.epoch, true
	if element := m.items[key]; element != nil {
		item := element.Value.(*metadataItem)
		if !now.Before(item.expires) {
			m.removeLocked(element)
			return reply{}, token, false
		}
		m.lru.MoveToFront(element)
		return reply{Entry: item.entry, Entries: append([]meta.Entry(nil), item.entries...)}, token, true
	}
	return reply{}, token, false
}

func metadataAttr(entry meta.Entry) meta.Entry {
	entry.Chunks, entry.Xattrs, entry.SymlinkTarget = nil, nil, ""
	entry.Name = strings.Clone(entry.Name)
	return entry
}

func (m *metadataCache) put(key metadataKey, r reply, token metadataToken, generation uint64, now time.Time) {
	if !token.valid || generation != token.generation || !now.Before(token.expires) {
		return
	}
	// Build only bounded attribute copies. The charge includes conservative
	// administrative/dependency overhead; it is not a whole-process RSS limit.
	item := &metadataItem{key: key, expires: token.expires}
	item.key.name, item.key.cursor = strings.Clone(key.name), strings.Clone(key.cursor)
	item.bytes = 512 + int64(len(key.name)+len(key.cursor))
	dependencies := make(map[uint64]struct{})
	add := func(inode uint64) {
		if inode != 0 {
			dependencies[inode] = struct{}{}
		}
	}
	add(key.inode)
	add(key.parent)
	if key.method == "readdir" {
		if len(r.Entries) > 4096 || int64(len(r.Entries)) > m.cfg.MaxBytes/512 {
			return
		}
		item.entries = make([]meta.Entry, len(r.Entries))
		for i, entry := range r.Entries {
			item.entries[i] = metadataAttr(entry)
			item.bytes += 512 + int64(len(entry.Name))
			add(entry.Inode)
		}
	} else {
		item.entry = metadataAttr(r.Entry)
		item.bytes += 512 + int64(len(item.entry.Name))
		add(item.entry.Inode)
	}
	item.dependencies = make([]uint64, 0, len(dependencies))
	for inode := range dependencies {
		item.dependencies = append(item.dependencies, inode)
	}
	item.bytes += int64(len(item.dependencies)) * 128
	if item.bytes > m.cfg.MaxBytes {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.usableLocked(generation, now) || m.epoch != token.epoch {
		return
	}
	if previous := m.items[key]; previous != nil {
		m.removeLocked(previous)
	}
	for len(m.items) >= m.cfg.MaxEntries || m.bytes+item.bytes > m.cfg.MaxBytes {
		m.removeLocked(m.lru.Back())
	}
	m.items[item.key] = m.lru.PushFront(item)
	m.bytes += item.bytes
	for _, inode := range item.dependencies {
		if m.byInode[inode] == nil {
			m.byInode[inode] = make(map[metadataKey]struct{})
		}
		m.byInode[inode][item.key] = struct{}{}
	}
}

func (c *Client) cachedMetadataCall(ctx context.Context, method string, q request) (reply, error) {
	m := c.metadataCache
	if m == nil {
		return c.call(ctx, method, q)
	}
	if err := ctx.Err(); err != nil {
		return reply{}, err
	}
	if err := c.ctx.Err(); err != nil {
		return reply{}, err
	}
	key := metadataKey{method: method, inode: q.Inode, parent: q.Parent, name: q.Name, cursor: q.Cursor, limit: q.Limit}
	c.connectionMu.RLock()
	select {
	case <-c.rpc.Done():
		m.offline()
	default:
	}
	r, token, hit := m.get(key, c.generation, time.Now())
	c.connectionMu.RUnlock()
	if hit {
		return r, nil
	}
	r, generation, err := c.callGeneration(ctx, method, q)
	if err == nil {
		m.put(key, r, token, generation, time.Now())
	}
	return r, err
}
