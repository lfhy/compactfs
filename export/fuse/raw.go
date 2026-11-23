package fuse

import (
	"sync"
	"syscall"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// rawFileSystem adapts metadata replies and records request counts.
// go-fuse v2.12.1's bridge can
// discard the unread suffix when a partial READDIR reply is replayed into a
// smaller READDIRPLUS buffer. Its overflow then skips past that suffix. Keep
// the database cursor at the last emitted item instead; LOOKUP and every
// other request still use the upstream bridge and its inode/FORGET tracking.
type rawFileSystem struct {
	gofuse.RawFileSystem
	storage        core.Access
	recordMetadata func(string)
	mu             sync.Mutex
	dirs           map[uint64]*rawDirectory
	metadataCache  *exclusiveMetadataCache
}

type parentInodeResolver interface {
	ParentInode(uint64) *fusefs.Inode
}

type childCapacityReserver interface {
	ReserveChildCapacity(*fusefs.Inode, int)
}

type lookupRegistrar interface {
	RegisterLookup(parent *fusefs.Inode, name string, child *fusefs.Inode, out *gofuse.EntryOut) gofuse.Status
	RegisterLookupFailure(errno syscall.Errno, out *gofuse.EntryOut) gofuse.Status
}

type uniqueLookupRegistrar interface {
	RegisterLookupKnownUnique(parent *fusefs.Inode, name string, child *fusefs.Inode, out *gofuse.EntryOut) gofuse.Status
}

type existingLookupRegistrar interface {
	RegisterLookupExisting(parent *fusefs.Inode, name string, child *fusefs.Inode, out *gofuse.EntryOut) gofuse.Status
}

type existingLookupByNameRegistrar interface {
	RegisterLookupExistingByName(parent *fusefs.Inode, name string, stable fusefs.StableAttr, out *gofuse.EntryOut) (*fusefs.Inode, bool)
}

type existingLookupBatchRegistrar interface {
	RegisterLookupExistingBatch(parent *fusefs.Inode, requests []fusefs.LookupExistingBatchRequest, results []fusefs.LookupExistingBatchResult) gofuse.Status
}

const existingLookupBatchSize = 24

type existingLookupBatchRecord struct {
	request fusefs.LookupExistingBatchRequest
	entry   meta.Entry
	stamp   metadataReplyStamp
}

type rawDirectory struct {
	mu            sync.Mutex
	nodeID        uint64
	parent        *fusefs.Inode
	closed        bool
	childReserved bool
	handle        directoryHandle
	response      []gofuse.DirEntry // at most one wire reply, never a whole directory
	pageStamp     metadataReplyStamp
	// existingBatch holds only the current bounded READDIRPLUS registration
	// window. Its backing arrays are reused by this directory handle and are
	// flushed before any item falls back to ordinary child registration.
	existingBatch         []existingLookupBatchRecord
	existingBatchRequests []fusefs.LookupExistingBatchRequest
	existingBatchResults  []fusefs.LookupExistingBatchResult
}

func newRawFileSystem(raw gofuse.RawFileSystem, storage core.Access) *rawFileSystem {
	record := func(string) {}
	if observer, ok := storage.(interface{ RecordFuseMetadata(string) }); ok {
		record = observer.RecordFuseMetadata
	}
	return &rawFileSystem{RawFileSystem: raw, storage: storage, recordMetadata: record, dirs: make(map[uint64]*rawDirectory)}
}

func (b *rawFileSystem) OpenDir(cancel <-chan struct{}, input *gofuse.OpenIn, out *gofuse.OpenOut) gofuse.Status {
	b.recordMetadata("opendir")
	if status := b.RawFileSystem.OpenDir(cancel, input, out); !status.Ok() {
		return status
	}
	// Node.OpendirHandle has already validated the directory. Reuse the bridge
	// inode identity when available instead of issuing a second GETATTR RPC;
	// custom raw bridges retain the validating fallback below.
	entry := meta.Entry{Kind: meta.KindDirectory}
	node := &Node{FS: b.storage, Entry: entry}
	var parent *fusefs.Inode
	if resolver, ok := b.RawFileSystem.(parentInodeResolver); ok {
		parent = resolver.ParentInode(input.NodeId)
		if parent != nil {
			if actual, ok := parent.Operations().(*Node); ok {
				stable := parent.StableAttr()
				if stable.Ino == 0 || stable.Mode&syscall.S_IFMT != syscall.S_IFDIR {
					b.RawFileSystem.ReleaseDir(&gofuse.ReleaseIn{InHeader: input.InHeader, Fh: out.Fh})
					return gofuse.ENOTDIR
				}
				entry.Inode = stable.Ino
				node = actual
			} else {
				parent = nil
			}
		}
	}
	if entry.Inode == 0 {
		attr := gofuse.AttrOut{}
		status := b.RawFileSystem.GetAttr(cancel, &gofuse.GetAttrIn{InHeader: input.InHeader}, &attr)
		if !status.Ok() {
			b.RawFileSystem.ReleaseDir(&gofuse.ReleaseIn{InHeader: input.InHeader, Fh: out.Fh})
			return status
		}
		if attr.Ino == 0 || attr.Mode&syscall.S_IFMT != syscall.S_IFDIR {
			b.RawFileSystem.ReleaseDir(&gofuse.ReleaseIn{InHeader: input.InHeader, Fh: out.Fh})
			return gofuse.ENOTDIR
		}
		entry.Inode = attr.Ino
	}
	if node.Entry.Inode == 0 {
		node.Entry = entry
	}
	dir := &rawDirectory{
		nodeID:                input.NodeId,
		parent:                parent,
		handle:                directoryHandle{node: node},
		existingBatch:         make([]existingLookupBatchRecord, 0, existingLookupBatchSize),
		existingBatchRequests: make([]fusefs.LookupExistingBatchRequest, 0, existingLookupBatchSize),
		existingBatchResults:  make([]fusefs.LookupExistingBatchResult, 0, existingLookupBatchSize),
	}
	b.mu.Lock()
	b.dirs[out.Fh] = dir
	b.mu.Unlock()
	if b.metadataCache != nil && b.metadataCache.cacheDirectories {
		// Linux validates cached directory pages against mtime and i_version.
		// Successful local topology operations advance i_version; the attribute
		// fence prevents a late old GETATTR from restoring an old mtime lease.
		out.OpenFlags |= gofuse.FOPEN_CACHE_DIR | gofuse.FOPEN_KEEP_CACHE
	}
	return gofuse.OK
}

func (b *rawFileSystem) ReleaseDir(input *gofuse.ReleaseIn) {
	b.mu.Lock()
	dir := b.dirs[input.Fh]
	delete(b.dirs, input.Fh)
	b.mu.Unlock()
	if dir != nil {
		dir.mu.Lock()
		dir.closed = true
		dir.response = nil
		dir.existingBatch = nil
		dir.existingBatchRequests = nil
		dir.existingBatchResults = nil
		dir.handle.Releasedir(&gofuse.Context{}, input.ReleaseFlags)
		dir.mu.Unlock()
	}
	b.RawFileSystem.ReleaseDir(input)
}

func (b *rawFileSystem) ReadDir(cancel <-chan struct{}, input *gofuse.ReadIn, out *gofuse.DirEntryList) gofuse.Status {
	b.recordMetadata("readdir")
	return b.readDirectory(cancel, input, out, false)
}

func (b *rawFileSystem) ReadDirPlus(cancel <-chan struct{}, input *gofuse.ReadIn, out *gofuse.DirEntryList) gofuse.Status {
	b.recordMetadata("readdirplus")
	return b.readDirectory(cancel, input, out, true)
}

func (b *rawFileSystem) readDirectory(cancel <-chan struct{}, input *gofuse.ReadIn, out *gofuse.DirEntryList, plus bool) gofuse.Status {
	b.mu.Lock()
	dir := b.dirs[input.Fh]
	b.mu.Unlock()
	if dir == nil || dir.nodeID != input.NodeId {
		return gofuse.EBADF
	}
	dir.mu.Lock()
	defer dir.mu.Unlock()
	if dir.closed {
		return gofuse.EBADF
	}
	ctx := &gofuse.Context{Caller: input.Caller, Cancel: cancel}
	var lookup lookupRegistrar
	var hasLookup bool
	var existingByName existingLookupByNameRegistrar
	var hasExistingByName bool
	var existingLookup existingLookupRegistrar
	var hasExistingLookup bool
	var uniqueLookup uniqueLookupRegistrar
	var hasUniqueLookup bool
	var existingBatch existingLookupBatchRegistrar
	var hasExistingBatch bool
	if plus && dir.parent != nil {
		lookup, hasLookup = b.RawFileSystem.(lookupRegistrar)
		existingByName, hasExistingByName = b.RawFileSystem.(existingLookupByNameRegistrar)
		existingLookup, hasExistingLookup = b.RawFileSystem.(existingLookupRegistrar)
		uniqueLookup, hasUniqueLookup = b.RawFileSystem.(uniqueLookupRegistrar)
		existingBatch, hasExistingBatch = b.RawFileSystem.(existingLookupBatchRegistrar)
		// The batch method only replaces the existing-dentry portion of the
		// registration path. Without the bridge's normal registrar there is no
		// safe way to complete a failed sample, so retain the old path.
		hasExistingBatch = hasExistingBatch && hasLookup
	}
	if plus && !dir.childReserved {
		if counter, ok := b.storage.(core.DirectoryEntryCounter); ok {
			if count, err := counter.DirectoryEntryCount(ctx, dir.handle.node.Entry.Inode); err == nil {
				if reserver, ok := b.RawFileSystem.(childCapacityReserver); ok {
					reserver.ReserveChildCapacity(dir.parent, count)
				}
				dir.childReserved = true
			}
		}
	}
	h := &dir.handle
	if hasExistingBatch {
		if cap(dir.existingBatch) < existingLookupBatchSize {
			dir.existingBatch = make([]existingLookupBatchRecord, 0, existingLookupBatchSize)
		}
		if cap(dir.existingBatchRequests) < existingLookupBatchSize {
			dir.existingBatchRequests = make([]fusefs.LookupExistingBatchRequest, 0, existingLookupBatchSize)
		}
		if cap(dir.existingBatchResults) < existingLookupBatchSize {
			dir.existingBatchResults = make([]fusefs.LookupExistingBatchResult, 0, existingLookupBatchSize)
		}
	}
	dir.existingBatch = dir.existingBatch[:0]
	dir.existingBatchRequests = dir.existingBatchRequests[:0]
	dir.existingBatchResults = dir.existingBatchResults[:0]
	if input.Offset != h.offset {
		// A valid cookie in the preceding reply can resume by name, even
		// after the reader consumed only a single item of a large reply.
		for _, e := range dir.response {
			if e.Off == input.Offset && e.Off > 2 {
				h.page, h.position, h.pageStart = nil, 0, input.Offset
				h.names, h.pageCursor = nil, e.Name
				h.offset, h.cursor, h.eof = input.Offset, e.Name, false
				break
			}
		}
	}
	if input.Offset == 0 || input.Offset != h.offset {
		if errno := h.Seekdir(ctx, input.Offset); errno != 0 {
			return gofuse.Status(errno)
		}
	}
	h.setNamesOnly(!plus)
	// Remote clients cannot invalidate a page retained by this directory
	// handle when another client mutates the namespace or inode attributes.
	// Re-fetch its unread suffix for each new READDIR/READDIRPLUS request.
	h.refreshRemotePage()
	dir.response = dir.response[:0]
	flushExistingBatch := func() {
		if len(dir.existingBatch) == 0 {
			return
		}
		requests := dir.existingBatchRequests[:len(dir.existingBatch)]
		for i := range dir.existingBatch {
			requests[i] = dir.existingBatch[i].request
		}
		results := dir.existingBatchResults[:len(requests)]
		status := gofuse.EAGAIN
		if hasExistingBatch {
			status = existingBatch.RegisterLookupExistingBatch(dir.parent, requests, results)
		}
		for i, record := range dir.existingBatch {
			registered := status == gofuse.OK && results[i].Registered
			if registered {
				if !b.metadataCache.validReply(record.stamp) {
					record.request.Out.SetAttrTimeout(0)
				}
				continue
			}
			// Keep the previous by-name bridge as a second chance for custom
			// bridges or an adapter that observed a batch API failure. The normal
			// path below remains the final authority and preserves all fallback
			// behavior from the unbatched implementation.
			// A successful batch method already sampled the dentry and leaves
			// misses for newChildState below, which performs the same check while
			// constructing the fallback inode. Keep the by-name second chance only
			// for custom bridges or a failed batch call.
			if hasExistingByName && (!hasExistingBatch || status != gofuse.OK) {
				if _, ok := existingByName.RegisterLookupExistingByName(dir.parent, record.request.Name, record.request.Stable, record.request.Out); ok {
					if !b.metadataCache.validReply(record.stamp) {
						record.request.Out.SetAttrTimeout(0)
					}
					continue
				}
			}
			child, alreadyLinked := h.node.newChildState(ctx, record.entry)
			register := lookup.RegisterLookup
			if alreadyLinked {
				if hasExistingLookup {
					register = existingLookup.RegisterLookupExisting
				}
			} else if unique, ok := child.Operations().(*Node); ok && unique.Entry.Kind == meta.KindFile && unique.Entry.Nlink == 1 {
				if hasUniqueLookup {
					register = uniqueLookup.RegisterLookupKnownUnique
				}
			}
			if register(dir.parent, record.request.Name, child, record.request.Out) == gofuse.OK {
				if !b.metadataCache.validReply(record.stamp) {
					record.request.Out.SetAttrTimeout(0)
				}
				continue
			}
			b.lookupWithCache(cancel, &input.InHeader, record.request.Name, record.request.Out)
		}
		for i := range dir.existingBatch {
			dir.existingBatch[i] = existingLookupBatchRecord{}
			requests[i] = fusefs.LookupExistingBatchRequest{}
			results[i] = fusefs.LookupExistingBatchResult{}
		}
		dir.existingBatch = dir.existingBatch[:0]
		dir.existingBatchRequests = dir.existingBatchRequests[:0]
		dir.existingBatchResults = dir.existingBatchResults[:0]
	}
	for {
		if plus && h.position == h.pageLen() && !h.eof {
			// ReadDirectory may fetch a whole authoritative attribute page. Keep
			// the fence from before that fetch for every item in the page.
			dir.pageStamp = b.metadataCache.replyStamp()
		}
		previous := h.offset
		e, errno := h.Readdirent(ctx)
		if errno != 0 {
			flushExistingBatch()
			if len(dir.response) == 0 {
				return gofuse.Status(errno)
			}
			return gofuse.OK // retry the failing page in the next request
		}
		if e == nil {
			flushExistingBatch()
			return gofuse.OK
		}
		var attr *gofuse.EntryOut
		if plus {
			attr = out.AddDirLookupEntry(*e)
		}
		if (plus && attr == nil) || (!plus && !out.AddDirEntry(*e)) {
			// Rewind the first item which did not fit. Virtual dot entries do
			// not belong to page, so decrementing position could make it negative.
			flushExistingBatch()
			if errno := h.Seekdir(ctx, previous); errno != 0 {
				return gofuse.Status(errno)
			}
			return gofuse.OK
		}
		dir.response = append(dir.response, *e)
		if plus && e.Name != "." && e.Name != ".." {
			if h.node.FS.IsRemote() {
				// Another client can replace this name or mutate its attributes
				// after ReadDirectory returns and before the reply reaches the
				// kernel. A zero EntryOut is the FUSE name-only PLUS form: it
				// does not register an inode or install these possibly old attrs.
				// A later path lookup must resolve the current remote entry.
				continue
			}
			// Linux ignores the zero EntryOut for virtual dot entries. They
			// must not acquire lookup references in the upstream inode tree.
			// Upstream owns lookup counts, node IDs, child registration and
			// timeouts. A concurrent unlink may produce a zero-nodeid item.
			if hasLookup {
				stamp := dir.pageStamp
				entry, available := h.currentEntryRef()
				if available && hasExistingBatch {
					h.node.permissions.fillEntry(attr, entry, h.node.attrTTL)
					dir.existingBatch = append(dir.existingBatch, existingLookupBatchRecord{
						request: fusefs.LookupExistingBatchRequest{
							Name:   e.Name,
							Stable: fusefs.StableAttr{Ino: entry.Inode, Mode: typeModePtr(entry)},
							Out:    attr,
						},
						entry: *entry,
						stamp: stamp,
					})
					if len(dir.existingBatch) == cap(dir.existingBatch) {
						flushExistingBatch()
					}
					continue
				}
				var child *fusefs.Inode
				var errno syscall.Errno
				var existing bool
				var registered bool
				if available {
					h.node.permissions.fillEntry(attr, entry, h.node.attrTTL)
					if hasExistingByName {
						child, registered = existingByName.RegisterLookupExistingByName(dir.parent, e.Name, fusefs.StableAttr{Ino: entry.Inode, Mode: typeModePtr(entry)}, attr)
					}
					if !registered {
						child, existing = h.node.newChildState(ctx, *entry)
					}
				} else {
					child, errno = h.node.Lookup(ctx, e.Name, attr)
				}
				register := lookup.RegisterLookup
				if registered {
					if !b.metadataCache.validReply(stamp) {
						attr.SetAttrTimeout(0)
					}
					continue
				}
				if errno == 0 {
					if existing {
						if hasExistingLookup {
							register = existingLookup.RegisterLookupExisting
						}
					} else {
						// A newly constructed single-link inode has an authoritative
						// uniqueness proof. An already linked child uses the dedicated
						// bridge path above; this branch registers a new identity.
						if unique, ok := child.Operations().(*Node); ok && unique.Entry.Kind == meta.KindFile && unique.Entry.Nlink == 1 {
							if hasUniqueLookup {
								register = uniqueLookup.RegisterLookupKnownUnique
							}
						}
					}
					if register(dir.parent, e.Name, child, attr) == gofuse.OK {
						if !b.metadataCache.validReply(stamp) {
							attr.SetAttrTimeout(0)
						}
						continue
					}
				}
				if errno != 0 {
					lookup.RegisterLookupFailure(errno, attr)
					if !b.metadataCache.validReply(stamp) {
						attr.SetAttrTimeout(0)
					}
					continue
				}
			}
			b.lookupWithCache(cancel, &input.InHeader, e.Name, attr)
		}
	}
}

func (b *rawFileSystem) Lookup(cancel <-chan struct{}, header *gofuse.InHeader, name string, out *gofuse.EntryOut) gofuse.Status {
	b.recordMetadata("lookup")
	return b.lookupWithCache(cancel, header, name, out)
}

func (b *rawFileSystem) lookupWithCache(cancel <-chan struct{}, header *gofuse.InHeader, name string, out *gofuse.EntryOut) gofuse.Status {
	stamp := b.metadataCache.replyStamp()
	status := b.RawFileSystem.Lookup(cancel, header, name, out)
	if !b.metadataCache.validReply(stamp) {
		out.SetAttrTimeout(0)
	}
	return status
}
func (b *rawFileSystem) GetAttr(cancel <-chan struct{}, input *gofuse.GetAttrIn, out *gofuse.AttrOut) gofuse.Status {
	b.recordMetadata("getattr")
	stamp := b.metadataCache.getAttrStamp()
	status := b.RawFileSystem.GetAttr(cancel, input, out)
	if !b.metadataCache.validGetAttr(input.NodeId, stamp) {
		out.SetTimeout(0)
	}
	return status
}
func (b *rawFileSystem) GetXAttr(cancel <-chan struct{}, header *gofuse.InHeader, attr string, dest []byte) (uint32, gofuse.Status) {
	b.recordMetadata("getxattr")
	return b.RawFileSystem.GetXAttr(cancel, header, attr, dest)
}

func (b *rawFileSystem) SetXAttr(cancel <-chan struct{}, input *gofuse.SetXAttrIn, attr string, data []byte) gofuse.Status {
	failure := b.metadataCache.begin(input.NodeId)
	if failure != gofuse.OK {
		return failure
	}
	defer b.metadataCache.end()
	status := b.RawFileSystem.SetXAttr(cancel, input, attr, data)
	return status
}

func (b *rawFileSystem) RemoveXAttr(cancel <-chan struct{}, header *gofuse.InHeader, attr string) gofuse.Status {
	failure := b.metadataCache.begin(header.NodeId)
	if failure != gofuse.OK {
		return failure
	}
	defer b.metadataCache.end()
	status := b.RawFileSystem.RemoveXAttr(cancel, header, attr)
	return status
}
