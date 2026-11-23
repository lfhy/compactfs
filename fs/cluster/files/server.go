package files

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

type ServerConfig struct {
	// NamespaceID is derived from the authenticated identity, never a request path.
	NamespaceID string
	// Namespaces contains additional, independently owned file services. The
	// default service routes authenticated requests and owns their lifecycle.
	Namespaces         map[string]*Server
	ResolveNamespace   func(context.Context, string) (*Server, error)
	AuthorizePrincipal func(context.Context, cluster.Principal) error
	BeginPrincipal     func(context.Context, cluster.Principal) (func(), error)
	Admission          *Admission
	FileSystem         core.Access
	Store              *clusterstore.Store
	DataKeys           map[string]cluster.NodeKeys
	Encoder            string
	Gate               func(context.Context) error
	// ReadMetadataChanges is an immediate, bounded journal read. The caller
	// explicitly enables the namespace journal and owns its lifetime. Waiting
	// polls may invoke it without Gate for a private RAM-only change hint; only
	// freshly gated samples are delivered. It must not block or access storage.
	ReadMetadataChanges func(context.Context, meta.ChangeCursor, int) (meta.ChangePage, error)
	// MetadataCacheEpoch changes on authority term/activation transitions. A
	// random server-instance ID additionally fences service reconstruction.
	MetadataCacheEpoch func() string
	// MetadataState samples one coherent metadata position during each gated
	// volume handshake. The caller owns publication and durability; an error
	// rejects the handshake rather than advertising an older fallback state.
	MetadataState func(context.Context) (MetadataState, error)
	// HomeEpoch and MinSeq provide a static strict fence when MetadataState is
	// nil. Dynamic authority implementations should supply MetadataState.
	HomeEpoch            string
	MinSeq               uint64
	ClusterID, NodeID    string
	Keys                 map[string]cluster.Identity
	Authority            *cluster.Authority
	Leases               WriterLeases
	RequireDurableLeases bool
	// Issue may be called concurrently for independently admitted plans; it
	// must honor context cancellation and must not panic.
	Issue                       cluster.Issuer
	Authenticate                cluster.Authenticator
	MaxIO, MaxHandles, MaxPlans int
	PlanTTL, SessionTTL         time.Duration
	// Other handles node registration and discovery without exposing storage KV.
	Other   cluster.RPCHandler
	Compute cluster.RPCHandler
}

// WriterLeases is the narrow durable ownership surface used by direct write
// plans. Keeping it separate from the concrete manager makes the commit
// boundary explicit and lets protocol tests verify expiry and refreshes without
// granting access to the rest of the lease state machine.
type WriterLeases interface {
	Acquire(context.Context, writerlease.Request) (writerlease.Record, error)
	Renew(context.Context, string, uint64, time.Duration) (writerlease.Record, error)
	Release(context.Context, string, uint64) error
	Validate(context.Context, writerlease.Record) error
}

func normalizeWriterLeases(leases WriterLeases) WriterLeases {
	if leases == nil {
		return nil
	}
	v := reflect.ValueOf(leases)
	if v.Kind() == reflect.Ptr && v.IsNil() {
		return nil
	}
	return leases
}

type sharedFile struct {
	mu         sync.Mutex
	file       core.DataFile
	refs       int
	writeEpoch *writePlanEpoch // protected by Server.mu; nil is the initial epoch
}
type remoteHandle struct {
	file               *sharedFile
	principal, session string
}
type remoteReference struct {
	reference          core.InodeReference
	principal, session string
}

type session struct {
	principal string
	touched   time.Time
	epoch     *sessionEpoch
	// closing rejects new admissions once a close attempt starts. closeMu
	// serializes close and expiry attempts so a failed CloseLocal is retried
	// without racing a second attempt over the same references or handles.
	// Both fields are protected by Server.mu except for the mutex itself.
	closing bool
	closeMu *sync.Mutex
}

// A non-zero-sized token gives each session lifetime and close attempt a
// distinct identity without allowing counter wraparound or ID reuse to revive
// an in-flight operation admitted before session revocation.
type sessionEpoch struct{ _ byte }

// writePlanEpoch identifies one interval between locally granted direct write
// leases. Its non-zero size makes pointer identity unique while an older plan
// still retains its token. It is not a durable, cross-leader fencing token.
type writePlanEpoch struct{ _ byte }

// touchSession is called only with s.mu held, after the caller validates the
// principal, closing state and session budget. It preserves the epoch and
// close ticket across heartbeats and failed close retries.
func (s *Server) touchSession(id, principal string) session {
	v, ok := s.sessions[id]
	if !ok {
		v = session{principal: principal, epoch: &sessionEpoch{}, closeMu: &sync.Mutex{}}
	} else if v.closeMu == nil {
		v.closeMu = &sync.Mutex{}
	}
	v.touched = time.Now()
	s.sessions[id] = v
	return v
}

type transferPlan struct {
	mu         sync.Mutex
	plan       plan
	file       *sharedFile
	writeEpoch *writePlanEpoch
	offset     int64
	data       []byte
	done       bool
	result     reply
	session    string
	handle     string
}

type Server struct {
	namespaceMu      sync.RWMutex
	namespaceClosing bool
	cfg              ServerConfig
	rpc              *cluster.RPCServer
	mu               sync.Mutex
	files            map[uint64]*sharedFile
	handles          map[string]remoteHandle
	references       map[string]remoteReference
	sessions         map[string]session
	leases           map[string]*writeLease
	plans            map[string]*transferPlan
	pendingPlans     atomic.Int64
	ctx              context.Context
	cancel           context.CancelFunc
	wg               sync.WaitGroup
	releaseWG        sync.WaitGroup
	closed           bool
	// quiescing rejects mutating admissions while a capture barrier is
	// installed. mutationOps counts admissions which continue after Server.mu
	// is released; quiesceDrained is closed when the last one finishes.
	// All three fields are protected by Server.mu.
	quiescing        bool
	mutationOps      int
	quiesceDrained   chan struct{}
	metadataInstance string
	metadataWatchers map[string]struct{}
}

func NewServer(cfg ServerConfig) (*Server, error) {
	if cfg.FileSystem == nil || cfg.Authority == nil || cfg.ClusterID == "" || cfg.NodeID == "" {
		return nil, errors.New("filesystem, authority, cluster and node identity required")
	}
	cfg.Leases = normalizeWriterLeases(cfg.Leases)
	if cfg.RequireDurableLeases && cfg.Leases == nil {
		return nil, errors.New("strict file service requires durable writer leases")
	}
	for id, child := range cfg.Namespaces {
		if id == cfg.NamespaceID || child == nil || child.cfg.NamespaceID != id || len(child.cfg.Namespaces) != 0 || child.cfg.ClusterID != cfg.ClusterID || child.cfg.NodeID != cfg.NodeID {
			return nil, errors.New("invalid namespace file service")
		}
	}
	if cfg.MaxIO <= 0 {
		// Own the router map so later publication never races caller mutation.
		cfg.MaxIO = DefaultMaxIO
	}
	children := make(map[string]*Server, len(cfg.Namespaces))
	for id, child := range cfg.Namespaces {
		children[id] = child
	}
	cfg.Namespaces = children
	if cfg.MaxIO > 64<<20 {
		return nil, errors.New("max IO exceeds 64 MiB")
	}
	if cfg.MaxHandles <= 0 {
		cfg.MaxHandles = 4096
	}
	if cfg.MaxPlans <= 0 {
		cfg.MaxPlans = 64
	}
	if cfg.PlanTTL <= 0 {
		cfg.PlanTTL = 30 * time.Second
	}
	if cfg.SessionTTL <= 0 {
		cfg.SessionTTL = 2 * time.Minute
	}
	ctx, cancel := context.WithCancel(context.Background())
	instance, err := cluster.NewSecret()
	if err != nil {
		cancel()
		return nil, err
	}
	s := &Server{cfg: cfg, files: map[uint64]*sharedFile{}, handles: map[string]remoteHandle{}, sessions: map[string]session{}, plans: map[string]*transferPlan{}, leases: map[string]*writeLease{}, ctx: ctx, cancel: cancel, metadataInstance: instance, metadataWatchers: make(map[string]struct{})}
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: cfg.ClusterID, NodeID: cfg.NodeID, Keys: cfg.Keys, Authenticate: cfg.Authenticate, Handler: s.handle, MaxMessageBytes: controlMessageBytes, MaxInflight: 64})
	if err != nil {
		cancel()
		return nil, err
	}
	s.rpc = rpc
	s.wg.Add(1)
	go s.reap()
	return s, nil
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/v1/control":
		s.rpc.ServeHTTP(w, r)
	case strings.HasPrefix(r.URL.Path, "/v1/files/"):
		s.serveTransfer(w, r)
	case r.URL.Path == "/healthz":
		w.WriteHeader(http.StatusOK)
	default:
		http.NotFound(w, r)
	}
}

func hasRole(p cluster.Principal, role string) bool {
	for _, r := range p.Roles {
		if r == role {
			return true
		}
	}
	return false
}
func mutation(method string) bool {
	if strings.HasPrefix(method, "direct.") && method != "direct.read" {
		return true
	}
	switch method {
	case "setxattr", "removexattr", "mknod", "symlink", "create", "create_data", "setattr", "remove", "rename", "link", "unlink", "rename_entry", "file.setattr", "file.truncate", "file.discard", "write.plan", "block.geometry":
		return true
	}
	return false
}

// stateReadOnly identifies requests which do not depend on a mutable handle,
// plan or writer lease after session admission. They may execute against the
// namespace concurrently instead of serializing behind the server state mutex.
func stateReadOnly(method string) bool {
	switch method {
	case "volume", "heartbeat", "getattr", "lookup", "entry_version", "readlink", "getxattr", "listxattr", "readdir", "file.stat":
		return true
	}
	return false
}

// handleSharedStat protects a cached file with f.mu, not a handle reference.
// This lets the last real handle perform its normal Close/Release and return
// any failure to its caller after the admitted Stat has completed. Acquiring
// f.mu while holding s.mu also keeps zero-ref namespace cleanup ordered after
// Stat. Contention is retried outside the state lock so other inodes proceed.
func (s *Server) handleSharedStat(ctx context.Context, p cluster.Principal, q request, method string) (any, error) {
	var tick *time.Ticker
	defer func() {
		if tick != nil {
			tick.Stop()
		}
	}()

	var admitted bool
	var admittedEpoch *sessionEpoch
	var admittedFile *sharedFile
	for {
		if err := lockContext(ctx, &s.mu); err != nil {
			return nil, err
		}
		if s.closed {
			s.mu.Unlock()
			return failure(syscall.ESHUTDOWN), nil
		}
		current, exists := s.sessions[q.Session]
		if exists && current.principal != p.ID {
			s.mu.Unlock()
			return failure(syscall.EACCES), nil
		}
		if exists && current.closing {
			// A close attempt owns this session until it succeeds or its
			// caller retries. Revoke waiters even while the closer is blocked
			// on an unrelated shared file.
			s.mu.Unlock()
			return failure(syscall.EBADF), nil
		}
		if admitted && (!exists || current.epoch != admittedEpoch) {
			s.mu.Unlock()
			return failure(syscall.EBADF), nil
		}
		if !exists && len(s.sessions) >= s.cfg.MaxHandles {
			s.mu.Unlock()
			return failure(syscall.EMFILE), nil
		}

		var f *sharedFile
		if method == "file.stat" {
			h, ok := s.handles[q.Handle]
			if !exists || !ok || h.principal != p.ID || h.session != q.Session || admitted && h.file != admittedFile {
				s.mu.Unlock()
				return failure(syscall.EBADF), nil
			}
			f = h.file
		} else {
			f = s.files[q.Inode]
		}
		current = s.touchSession(q.Session, p.ID)
		if !admitted {
			admitted = true
			admittedEpoch = current.epoch
			admittedFile = f
		}
		if f == nil {
			fs := s.cfg.FileSystem
			s.mu.Unlock()
			e, err := fs.GetAttr(ctx, q.Inode)
			r := failure(err)
			r.Entry = stripEntry(e)
			return r, nil
		}
		if f.mu.TryLock() {
			s.mu.Unlock()
			e, err := func() (meta.Entry, error) {
				defer f.mu.Unlock()
				return f.file.Stat(ctx)
			}()
			r := failure(err)
			r.Entry = stripEntry(e)
			return r, nil
		}
		s.mu.Unlock()
		if tick == nil {
			tick = time.NewTicker(time.Millisecond)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-tick.C:
		}
	}
}

func (s *Server) handleStateRead(ctx context.Context, p cluster.Principal, q request, method string) (any, error) {
	if method == "getattr" || method == "file.stat" {
		return s.handleSharedStat(ctx, p, q, method)
	}
	// Admit the session under the short state lock. The namespace and inode
	// reads below can then run concurrently: closeSession may retire this
	// session while an admitted read is in flight. A full Server.Close first
	// closes RPC and waits for all handlers, so it cannot free storage beneath
	// this function.
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return failure(syscall.ESHUTDOWN), nil
	}
	if v, ok := s.sessions[q.Session]; ok && v.principal != p.ID {
		s.mu.Unlock()
		return failure(syscall.EACCES), nil
	} else if ok && v.closing {
		s.mu.Unlock()
		return failure(syscall.EBADF), nil
	}
	if _, ok := s.sessions[q.Session]; !ok && len(s.sessions) >= s.cfg.MaxHandles {
		s.mu.Unlock()
		return failure(syscall.EMFILE), nil
	}
	s.touchSession(q.Session, p.ID)
	fs := s.cfg.FileSystem
	s.mu.Unlock()

	switch method {
	case "volume":
		state := MetadataState{Consistency: option.ConsistencyStrict, HomeEpoch: s.cfg.HomeEpoch, MinSeq: s.cfg.MinSeq}
		if s.cfg.MetadataState != nil {
			var err error
			state, err = s.cfg.MetadataState(ctx)
			if err != nil {
				return failure(err), nil
			}
		}
		state, err := normalizeMetadataState(state)
		if err != nil {
			return failure(errors.Join(syscall.EINVAL, err)), nil
		}
		version := Version
		if s.cfg.NamespaceID != "" {
			version = NamespaceVersion
		}
		_, entryVersioning := versionedAccess(fs)
		_, entryPathVersioning := versionedPathAccess(fs)
		return reply{Volume: &VolumeInfo{NamespaceID: s.cfg.NamespaceID, Direct: s.cfg.Store != nil, AtomicAppend: s.cfg.Store != nil, WriterRenew: s.cfg.Store != nil && s.cfg.Leases != nil, WriterRenewObjects: s.cfg.Store != nil && s.cfg.Leases != nil, Encoder: s.cfg.Encoder, Version: version, VolumeID: fs.VolumeID(), Format: fs.Format(), DirectoryPageSize: fs.DirectoryPageSize(), HasWriteback: fs.HasWriteback(), MaxIO: s.cfg.MaxIO, NodeID: s.cfg.NodeID, MetadataChanges: s.cfg.ReadMetadataChanges != nil, EntryVersioning: entryVersioning, EntryPathVersioning: entryPathVersioning, HomeEpoch: state.HomeEpoch, MinSeq: state.MinSeq, Consistency: state.Consistency}}, nil
	case "heartbeat":
		return reply{}, nil
	case "lookup":
		e, err := fs.Lookup(ctx, q.Parent, q.Name)
		r := failure(err)
		r.Entry = stripEntry(e)
		return r, nil
	case "entry_version":
		versioned, ok := versionedAccess(fs)
		if !ok {
			return failure(syscall.ENOTSUP), nil
		}
		version, err := versioned.EntryVersion(ctx, q.Parent, q.Name)
		r := failure(err)
		if err == nil {
			r.Version = &version
		}
		return r, nil
	case "readlink":
		target, err := fs.Readlink(ctx, q.Inode)
		r := failure(err)
		r.Target = []byte(target)
		return r, nil
	case "getxattr":
		value, err := fs.GetXattr(ctx, q.Inode, string(q.XattrName))
		r := failure(err)
		r.XattrValue = value
		return r, nil
	case "listxattr":
		value, err := fs.ListXattr(ctx, q.Inode)
		r := failure(err)
		r.XattrValue = value
		return r, nil
	case "readdir":
		e, err := fs.ReadDirectory(ctx, q.Parent, q.Cursor, q.Limit)
		r := failure(err)
		r.Entries = e
		return r, nil
	}
	return nil, cluster.Error(cluster.CodePermissionDenied, "unsupported state read")
}

func (s *Server) handle(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
	if method == "metadata.changes" {
		return s.handleMetadataChanges(ctx, p, raw)
	}
	if s.cfg.BeginPrincipal != nil {
		release, err := s.cfg.BeginPrincipal(ctx, p)
		if err != nil {
			return nil, err
		}
		defer release()
	}
	if s.cfg.AuthorizePrincipal != nil {
		if err := s.cfg.AuthorizePrincipal(ctx, p); err != nil {
			return nil, err
		}
	}
	// Registration, authority replication, maintenance and writer-lease
	// administration RPCs are owned by their dedicated handlers. Keep the
	// volume method table from mistaking them for filesystem operations while
	// their handlers enforce their own role and authority checks.
	if s.cfg.Other != nil && (strings.HasPrefix(method, "node.") || strings.HasPrefix(method, "authority.") || strings.HasPrefix(method, "backup.") || strings.HasPrefix(method, "writerlease.")) {
		return s.cfg.Other(ctx, p, method, raw)
	}
	if p.NamespaceID != s.cfg.NamespaceID {
		target := s.namespace(p.NamespaceID)
		if target == nil && s.cfg.ResolveNamespace != nil {
			var err error
			target, err = s.cfg.ResolveNamespace(ctx, p.NamespaceID)
			if err != nil {
				return nil, err
			}
		}
		if target != nil {
			return target.handle(ctx, p, method, raw)
		}
		return nil, cluster.Error(cluster.CodePermissionDenied, "namespace unavailable")
	}
	if !hasRole(p, "client") && !hasRole(p, "reader") {
		return nil, cluster.Error(cluster.CodePermissionDenied, "volume access required")
	}
	if s.cfg.Admission != nil {
		release, err := s.cfg.Admission.Acquire(ctx, p.NamespaceID)
		if err != nil {
			return nil, err
		}
		defer release()
	}
	if strings.HasPrefix(method, "compute.") && s.cfg.Compute != nil {
		if !hasRole(p, "client") {
			return nil, cluster.Error(cluster.CodePermissionDenied, "writer required")
		}
		if s.cfg.Gate != nil {
			if err := s.cfg.Gate(ctx); err != nil {
				return nil, err
			}
		}
		return s.cfg.Compute(ctx, p, method, raw)
	}
	q, err := decodeRequest(raw)
	if err != nil {
		return failure(syscall.EINVAL), nil
	}
	if mutation(method) && !(method == "block.geometry" && q.ReadOnly) && !hasRole(p, "client") {
		return nil, cluster.Error(cluster.CodePermissionDenied, "read-only identity")
	}

	if s.cfg.Gate != nil {
		// Authority admission can wait on a quorum read. Do not hold the
		// namespace state lock while waiting, but recheck shutdown and all
		// request ownership below after the gate has admitted the request.
		if err := lockContext(ctx, &s.mu); err != nil {
			return nil, err
		}
		if s.closed {
			s.mu.Unlock()
			return failure(syscall.ESHUTDOWN), nil
		}
		s.mu.Unlock()
		if err := s.cfg.Gate(ctx); err != nil {
			return failure(err), nil
		}
	}

	if stateReadOnly(method) {
		return s.handleStateRead(ctx, p, q, method)
	}
	if fileHandleOperation(method) {
		return s.handleFileOperation(ctx, p, q, method)
	}
	if fileCloseOperation(method) {
		return s.handleFileClose(ctx, p, q, method)
	}
	if sessionCloseOperation(method) {
		return s.handleSessionClose(ctx, p, q)
	}
	if planHandleOperation(method) {
		return s.handlePlanOperation(ctx, p, q, method)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return failure(syscall.ESHUTDOWN), nil
	}
	if s.blockedByQuiesce(method, q.ReadOnly) {
		return failure(syscall.EBUSY), nil
	}
	if v, ok := s.sessions[q.Session]; ok && v.principal != p.ID {
		return failure(syscall.EACCES), nil
	} else if ok && v.closing {
		return failure(syscall.EBADF), nil
	}
	if _, ok := s.sessions[q.Session]; !ok && len(s.sessions) >= s.cfg.MaxHandles {
		return failure(syscall.EMFILE), nil
	}
	s.touchSession(q.Session, p.ID)
	fs := s.cfg.FileSystem
	switch method {
	case "inode.retain":
		if len(s.references)+len(s.handles) >= s.cfg.MaxHandles {
			return failure(syscall.EMFILE), nil
		}
		provider, ok := fs.(core.InodeRetainer)
		if !ok {
			return failure(syscall.ENOTSUP), nil
		}
		id, err := cluster.NewSecret()
		if err != nil {
			return failure(err), nil
		}
		reference, err := provider.RetainInode(ctx, q.Inode)
		if err != nil {
			return failure(err), nil
		}
		if s.references == nil {
			s.references = make(map[string]remoteReference)
		}
		s.references[id] = remoteReference{reference, p.ID, q.Session}
		return reply{Handle: id}, nil
	case "inode.release":
		r, ok := s.references[q.Handle]
		if !ok || r.principal != p.ID || r.session != q.Session {
			return failure(syscall.EBADF), nil
		}
		if err := r.reference.Close(ctx); err != nil {
			return failure(err), nil
		}
		delete(s.references, q.Handle)
		return reply{}, nil
	case "setxattr", "removexattr":
		if f := s.files[q.Inode]; f != nil && s.liveLease(f) {
			return failure(syscall.EAGAIN), nil
		}
		if method == "setxattr" {
			return failure(fs.SetXattr(ctx, q.Inode, string(q.XattrName), q.XattrValue, q.XattrFlags)), nil
		}
		return failure(fs.RemoveXattr(ctx, q.Inode, string(q.XattrName))), nil
	case "symlink":
		e, err := fs.Symlink(ctx, q.Parent, q.Name, string(q.Target), q.UID, q.GID)
		r := failure(err)
		r.Entry = stripEntry(e)
		return r, nil
	case "mknod":
		e, err := fs.CreateDevice(ctx, q.Parent, q.Name, q.Kind, q.Mode, q.UID, q.GID, q.Rdev)
		r := failure(err)
		r.Entry = stripEntry(e)
		return r, nil
	case "create":
		e, err := fs.Create(ctx, q.Parent, q.Name, q.Kind, q.Mode, q.UID, q.GID)
		r := failure(err)
		r.Entry = stripEntry(e)
		return r, nil
	case "link":
		if f := s.files[q.Inode]; f != nil && s.liveLease(f) {
			return failure(syscall.EAGAIN), nil
		}
		e, err := fs.Link(ctx, q.Inode, q.Parent, q.Name)
		r := failure(err)
		r.Entry = stripEntry(e)
		return r, nil
	case "unlink":
		if err := q.UnlinkKind.Validate(); err != nil {
			return failure(err), nil
		}
		versioned, versionedOK := versionedAccess(fs)
		pathVersioned, pathVersionedOK := versionedPathAccess(fs)
		if q.SourceExpected != nil {
			return failure(syscall.EINVAL), nil
		}
		if q.PathGuarded && !pathVersionedOK {
			return failure(syscall.ENOTSUP), nil
		}
		if q.Ancestry != nil && !q.PathGuarded || len(q.Ancestry) > 256 {
			return failure(syscall.EINVAL), nil
		}
		if q.Expected != nil {
			if !versionedOK {
				return failure(syscall.ENOTSUP), nil
			}
			if q.PathGuarded && len(q.Ancestry) == 0 && q.Parent != 1 {
				return failure(syscall.EINVAL), nil
			}
			if q.Expected.IsZero() {
				return failure(meta.ErrVersionConflict), nil
			}
			if err := checkExpectedVersion(ctx, versioned, q.Parent, q.Name, *q.Expected); err != nil {
				return failure(err), nil
			}
		} else if q.PathGuarded {
			return failure(syscall.EINVAL), nil
		}
		e, err := fs.Lookup(ctx, q.Parent, q.Name)
		if err != nil {
			return failure(err), nil
		}
		if err := q.UnlinkKind.Check(e.Kind); err != nil {
			return failure(err), nil
		}
		if f := s.files[e.Inode]; f != nil {
			if s.liveLease(f) {
				return failure(syscall.EAGAIN), nil
			}
			if e.Nlink <= 1 && f.refs == 0 {
				f.mu.Lock()
				err = f.file.CloseLocal(ctx)
				f.mu.Unlock()
				if err != nil {
					return failure(err), nil
				}
				delete(s.files, e.Inode)
			}
		}
		if q.Expected != nil {
			if q.PathGuarded {
				return failure(pathVersioned.UnlinkEntryPathCAS(ctx, q.Parent, q.Name, q.UnlinkKind, *q.Expected, q.Ancestry)), nil
			}
			return failure(versioned.UnlinkEntryCAS(ctx, q.Parent, q.Name, q.UnlinkKind, *q.Expected)), nil
		}
		return failure(fs.Unlink(ctx, q.Parent, q.Name, q.UnlinkKind)), nil
	case "rename_entry":
		if err := meta.ValidateRenameFlags(q.RenameFlags); err != nil {
			return failure(err), nil
		}
		versioned, versionedOK := versionedAccess(fs)
		pathVersioned, pathVersionedOK := versionedPathAccess(fs)
		if q.PathGuarded && !pathVersionedOK {
			return failure(syscall.ENOTSUP), nil
		}
		if q.Ancestry != nil && !q.PathGuarded || len(q.Ancestry) > 256 {
			return failure(syscall.EINVAL), nil
		}
		if q.Expected != nil {
			if !versionedOK {
				return failure(syscall.ENOTSUP), nil
			}
			if q.SourceExpected == nil || q.SourceExpected.IsZero() {
				return failure(syscall.EINVAL), nil
			}
			if q.RenameFlags == meta.RenameExchange {
				return failure(meta.ErrRenameFlags), nil
			}
			if q.PathGuarded && len(q.Ancestry) == 0 && (q.Parent != 1 || q.NewParent != 1) {
				return failure(syscall.EINVAL), nil
			}
			if err := checkExpectedVersion(ctx, versioned, q.Parent, q.Name, *q.SourceExpected); err != nil {
				return failure(err), nil
			}
			if err := checkExpectedVersion(ctx, versioned, q.NewParent, q.NewName, *q.Expected); err != nil {
				return failure(err), nil
			}
		} else if q.SourceExpected != nil || q.PathGuarded {
			return failure(syscall.EINVAL), nil
		}
		source, err := fs.Lookup(ctx, q.Parent, q.Name)
		if err != nil {
			return failure(err), nil
		}
		dst, dstErr := fs.Lookup(ctx, q.NewParent, q.NewName)
		if dstErr != nil && !errors.Is(dstErr, meta.ErrNotFound) {
			return failure(dstErr), nil
		}
		if q.RenameFlags == meta.RenameNoReplace && dstErr == nil {
			return failure(meta.ErrExists), nil
		}
		if q.RenameFlags == meta.RenameExchange && dstErr != nil {
			return failure(dstErr), nil
		}
		if dstErr == nil && dst.Inode == source.Inode && q.Expected == nil {
			return failure(fs.RenameEntryFlags(ctx, q.Parent, q.Name, q.NewParent, q.NewName, q.RenameFlags)), nil
		}
		if f := s.files[source.Inode]; f != nil {
			if s.liveLease(f) {
				return failure(syscall.EAGAIN), nil
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if err := f.file.Sync(ctx, true); err != nil {
				return failure(err), nil
			}
		}
		// A same-inode rename does not replace a separate destination. The
		// If the source is cached, its lock is already held above: treating it
		// as a target could close the source and reacquire that mutex.
		// Still execute the conditional namespace mutation below: preflight
		// checks alone do not make the requested versions atomic.
		if dstErr == nil && dst.Inode != source.Inode {
			if f := s.files[dst.Inode]; f != nil {
				if s.liveLease(f) {
					return failure(syscall.EAGAIN), nil
				}
				if q.RenameFlags != meta.RenameExchange && dst.Nlink <= 1 && f.refs == 0 {
					f.mu.Lock()
					err = f.file.CloseLocal(ctx)
					f.mu.Unlock()
					if err != nil {
						return failure(err), nil
					}
					delete(s.files, dst.Inode)
				}
			}
		}
		if q.Expected != nil {
			if q.PathGuarded {
				return failure(pathVersioned.RenameEntryPathCAS(ctx, q.Parent, q.Name, q.NewParent, q.NewName, *q.SourceExpected, *q.Expected, q.Ancestry)), nil
			}
			return failure(versioned.RenameEntryCAS(ctx, q.Parent, q.Name, q.NewParent, q.NewName, *q.SourceExpected, *q.Expected)), nil
		}
		return failure(fs.RenameEntryFlags(ctx, q.Parent, q.Name, q.NewParent, q.NewName, q.RenameFlags)), nil
	case "open", "create_data":
		if len(s.handles)+len(s.references) >= s.cfg.MaxHandles {
			return failure(syscall.EMFILE), nil
		}
		inode := q.Inode
		var data core.DataFile
		if method == "create_data" {
			data, err = fs.CreateData(ctx, q.Parent, q.Name, q.Size)
			if err != nil {
				return failure(err), nil
			}
			inode = data.Inode()
		}
		f := s.files[inode]
		if f == nil {
			if len(s.files) >= s.cfg.MaxHandles {
				for oldID, old := range s.files {
					if old.refs == 0 {
						old.mu.Lock()
						e := old.file.CloseLocal(ctx)
						old.mu.Unlock()
						if e == nil {
							delete(s.files, oldID)
							break
						}
					}
				}
				if len(s.files) >= s.cfg.MaxHandles {
					if data != nil {
						_ = data.CloseLocal(ctx)
					}
					return failure(syscall.EMFILE), nil
				}
			}
			if data == nil {
				data, err = fs.OpenData(ctx, inode)
				if err != nil {
					return failure(err), nil
				}
			}
			f = &sharedFile{file: data}
			s.files[inode] = f
		} else if data != nil {
			_ = data.CloseLocal(ctx)
		}
		id, err := cluster.NewSecret()
		if err != nil {
			return failure(err), nil
		}
		s.handles[id] = remoteHandle{f, p.ID, q.Session}
		f.refs++
		return reply{Handle: id, Entry: meta.Entry{Inode: inode}}, nil
	case "setattr":
		if f := s.files[q.Inode]; f != nil {
			if s.liveLease(f) {
				return failure(syscall.EAGAIN), nil
			}
			f.mu.Lock()
			e, err := f.file.SetAttr(ctx, q.Attr)
			f.mu.Unlock()
			r := failure(err)
			r.Entry = stripEntry(e)
			return r, nil
		}
		e, err := fs.SetAttr(ctx, q.Inode, q.Attr)
		r := failure(err)
		r.Entry = stripEntry(e)
		return r, nil
	case "remove":
		entry, err := fs.GetAttr(ctx, q.Inode)
		if err != nil {
			return failure(err), nil
		}
		if f := s.files[q.Inode]; f != nil {
			if s.liveLease(f) {
				return failure(syscall.EAGAIN), nil
			}
		}
		if f := s.files[q.Inode]; f != nil && f.refs == 0 && entry.Nlink <= 1 {
			f.mu.Lock()
			err = f.file.CloseLocal(ctx)
			f.mu.Unlock()
			if err != nil {
				return failure(err), nil
			}
			delete(s.files, q.Inode)
		}
		return failure(fs.Remove(ctx, q.Inode)), nil
	case "rename":
		if f := s.files[q.Inode]; f != nil && s.liveLease(f) {
			return failure(syscall.EAGAIN), nil
		}
		// Local handles cache whole entries. Flush/invalidate the source while
		// excluding HTTP writes, so a later tail flush cannot restore its old name.
		if source := s.files[q.Inode]; source != nil {
			source.mu.Lock()
			defer source.mu.Unlock()
			if err := source.file.Sync(ctx, true); err != nil {
				return failure(err), nil
			}
		}
		if dst, e := fs.Lookup(ctx, q.Parent, q.Name); e == nil && dst.Inode != q.Inode {
			if f := s.files[dst.Inode]; f != nil && s.liveLease(f) {
				return failure(syscall.EAGAIN), nil
			}
			if f := s.files[dst.Inode]; f != nil && f.refs == 0 && dst.Nlink <= 1 {
				f.mu.Lock()
				err = f.file.CloseLocal(ctx)
				f.mu.Unlock()
				if err != nil {
					return failure(err), nil
				}
				delete(s.files, dst.Inode)
			}
		}
		return failure(fs.Rename(ctx, q.Inode, q.Parent, q.Name)), nil
	case "sync":
		for _, f := range s.files {
			f.mu.Lock()
			err = f.file.Sync(ctx, true)
			f.mu.Unlock()
			if err != nil {
				return failure(err), nil
			}
		}
		if fs.HasWriteback() {
			return failure(fs.Sync(ctx)), nil
		}
		return failure(fs.SyncMetadata(ctx)), nil
	case "sync_metadata":
		return failure(fs.SyncMetadata(ctx)), nil
	case "block.geometry":
		return failure(fs.EnsureBlockGeometry(ctx, q.Inode, q.Size, q.ReadOnly)), nil
	}
	h, ok := s.handles[q.Handle]
	if !ok || h.principal != p.ID || h.session != q.Session {
		return failure(syscall.EBADF), nil
	}
	f := h.file
	f.mu.Lock()
	defer f.mu.Unlock()
	if strings.HasPrefix(method, "direct.") {
		return s.directHandle(ctx, p, method, q, f)
	}
	return nil, cluster.Error(cluster.CodeInvalidArgument, "unknown filesystem method")
}

func (s *Server) transfer(w http.ResponseWriter, r *http.Request) {
	counted := false
	defer func() {
		if counted {
			s.endMutation()
		}
	}()
	if s.cfg.Gate != nil {
		if err := s.cfg.Gate(r.Context()); err != nil {
			http.Error(w, "authority unavailable", http.StatusServiceUnavailable)
			return
		}
	}
	id := strings.TrimPrefix(r.URL.Path, "/v1/files/")
	if err := lockContext(r.Context(), &s.mu); err != nil {
		return
	}
	t := s.plans[id]
	quiesced := t != nil && t.plan.Operation == "file.write" && s.quiescing
	s.mu.Unlock()
	if quiesced {
		http.Error(w, "volume quiescing; retry the transfer", http.StatusServiceUnavailable)
		return
	}
	if t == nil {
		http.Error(w, "unknown or consumed plan", http.StatusNotFound)
		return
	}
	if err := lockContext(r.Context(), &t.mu); err != nil {
		return
	}
	defer t.mu.Unlock()
	if !time.Now().Before(t.plan.Expires) {
		http.Error(w, "expired plan", http.StatusForbidden)
		return
	}
	verified, err := s.cfg.Authority.VerifyRequest(r, s.cfg.NodeID, t.plan.Operation, t.plan.Object)
	if err != nil || verified.Claims.Grant.NamespaceID != s.cfg.NamespaceID || verified.Claims.Grant.VolumeID != s.cfg.FileSystem.VolumeID() || verified.Claims.Grant.PlanID != t.plan.ID {
		http.Error(w, "invalid credentials", http.StatusForbidden)
		return
	}
	if t.plan.Operation == "file.read" && r.Method == http.MethodGet {
		w.Header().Set("X-Compactfs-Hash", t.plan.Object.Hash)
		w.Header().Set("Content-Length", fmt.Sprint(len(t.data)))
		if n, err := w.Write(t.data); err != nil || n != len(t.data) {
			panic(http.ErrAbortHandler)
		}
		if err := s.consume(r.Context(), id, t); err != nil {
			panic(http.ErrAbortHandler)
		}
		return
	}
	if t.plan.Operation != "file.write" || r.Method != http.MethodPut {
		http.Error(w, "wrong method", http.StatusMethodNotAllowed)
		return
	}
	if r.ContentLength != t.plan.Object.Size {
		http.Error(w, "length mismatch", http.StatusBadRequest)
		return
	}
	body, err := readExact(r.Body, t.plan.Object.Size)
	if err != nil || int64(len(body)) != t.plan.Object.Size || chunk.Hash(body) != t.plan.Object.Hash {
		http.Error(w, "integrity check failed", http.StatusBadRequest)
		return
	}
	if err := r.Context().Err(); err != nil {
		return
	}
	if t.done {
		s.writeAck(w, r, t, t.result)
		return
	}
	if err := lockContext(r.Context(), &s.mu); err != nil {
		return
	}
	if s.quiescing {
		s.mu.Unlock()
		http.Error(w, "volume quiescing; retry the transfer", http.StatusServiceUnavailable)
		return
	}
	sessionLive := s.transferSessionLive(t.session)
	_, handleLive := s.handles[t.handle]
	if s.closed || s.plans[id] != t || !sessionLive || !handleLive || s.liveLease(t.file) || t.file.writeEpoch != t.writeEpoch {
		// t.mu is held and t.done was checked above. A superseded,
		// uncommitted plan can never be used, so release its slot while
		// preserving any different plan currently registered under this ID.
		if s.plans[id] == t && t.file.writeEpoch != t.writeEpoch {
			delete(s.plans, id)
		}
		s.mu.Unlock()
		http.Error(w, "plan revoked", http.StatusGone)
		return
	}
	s.mu.Unlock()
	if s.cfg.Gate != nil {
		if err := s.cfg.Gate(r.Context()); err != nil {
			http.Error(w, "authority unavailable", 503)
			return
		}
	}
	if err := lockContext(r.Context(), &s.mu); err != nil {
		return
	}
	if s.quiescing {
		s.mu.Unlock()
		http.Error(w, "volume quiescing; retry the transfer", http.StatusServiceUnavailable)
		return
	}
	sessionLive = s.transferSessionLive(t.session)
	_, handleLive = s.handles[t.handle]
	if s.closed || s.plans[id] != t || !sessionLive || !handleLive || s.liveLease(t.file) || t.file.writeEpoch != t.writeEpoch {
		// The epoch can also change while the authority gate is waiting.
		if s.plans[id] == t && t.file.writeEpoch != t.writeEpoch {
			delete(s.plans, id)
		}
		s.mu.Unlock()
		http.Error(w, "plan revoked", http.StatusGone)
		return
	}
	// The body write executes after s.mu is released. Account for it so a
	// quiesce barrier installed after this admission waits for the write and
	// flushes it before capture.
	if err := s.beginMutationLocked(); err != nil {
		s.mu.Unlock()
		http.Error(w, "volume quiescing; retry the transfer", http.StatusServiceUnavailable)
		return
	}
	counted = true
	if err := lockContext(r.Context(), &t.file.mu); err != nil {
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	n, err := t.file.file.WriteAt(r.Context(), body, t.offset)
	t.file.mu.Unlock()
	result := failure(err)
	result.N = n
	t.done = true
	t.result = result
	s.writeAck(w, r, t, result)
	if err := s.consume(r.Context(), id, t); err != nil {
		panic(http.ErrAbortHandler)
	}
}

func (s *Server) consume(ctx context.Context, id string, t *transferPlan) error {
	if err := lockContext(ctx, &s.mu); err != nil {
		return err
	}
	defer s.mu.Unlock()
	if s.plans[id] == t {
		delete(s.plans, id)
	}
	return nil
}

// transferSessionLive reports whether an HTTP plan's session is still open.
// A closing session revokes its uncommitted body even if the final session
// entry has not been deleted yet.
func (s *Server) transferSessionLive(id string) bool {
	v, ok := s.sessions[id]
	return ok && !v.closing
}

func (s *Server) writeAck(w http.ResponseWriter, r *http.Request, t *transferPlan, result reply) {
	data, _ := json.Marshal(result)
	payload := []byte(t.plan.ID + "\n" + r.Header.Get(cluster.HeaderRequestID) + "\n" + string(data))
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Compactfs-Ack", cluster.SignReceipt(t.plan.Credentials.SecretAccessKey, payload))
	_, _ = w.Write(data)
}

func (s *Server) reap() {
	defer s.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case now := <-ticker.C:
			type expiringSession struct {
				id      string
				touched time.Time
			}
			var expired []expiringSession
			s.mu.Lock()
			for id, t := range s.plans {
				if !now.Before(t.plan.Expires) {
					delete(s.plans, id)
				}
			}
			for id, v := range s.sessions {
				if now.Sub(v.touched) > s.cfg.SessionTTL {
					expired = append(expired, expiringSession{id, v.touched})
				}
			}
			s.mu.Unlock()
			// Reaping must not hold the state lock while a client file refuses
			// to close. Each attempt revalidates the session's idle time and
			// shares the per-session close ticket with explicit Close calls.
			for _, candidate := range expired {
				ctx, cancel := context.WithTimeout(s.ctx, 30*time.Second)
				_ = s.expireSession(ctx, candidate.id, candidate.touched)
				cancel()
			}
		}
	}
}

func (s *Server) Close(ctx context.Context) error {
	s.namespaceMu.Lock()
	s.namespaceClosing = true
	s.namespaceMu.Unlock()
	s.cancel()
	if err := s.rpc.Close(ctx); err != nil {
		return err
	}
	for _, child := range s.namespaceChildren() {
		if err := child.Close(ctx); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	reaped := make(chan struct{})
	go func() { s.wg.Wait(); close(reaped) }()
	select {
	case <-reaped:
	case <-ctx.Done():
		return ctx.Err()
	}
	// An HTTP write can still own a file lock after the control connections
	// have stopped. Respect the caller's deadline without abandoning a goroutine
	// which could later acquire that lock and close storage after we returned.
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	lock := func(mu *sync.Mutex) error {
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			if mu.TryLock() {
				return nil
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-tick.C:
			}
		}
	}
	if err := lock(&s.mu); err != nil {
		return err
	}
	defer s.mu.Unlock()
	s.closed = true
	s.plans = map[string]*transferPlan{}
	for id := range s.leases {
		s.dropLease(id)
	}
	s.releaseWG.Wait()
	var result error
	for id, r := range s.references {
		if err := r.reference.Close(ctx); err != nil {
			result = errors.Join(result, err)
		} else {
			delete(s.references, id)
		}
	}
	// Keep failed files and their handles reachable even though RPC is stopped.
	// A later Close with a fresh context retries each remaining file exactly once.
	for inode, f := range s.files {
		if err := lock(&f.mu); err != nil {
			result = errors.Join(result, err)
			break
		}
		err := f.file.CloseLocal(ctx)
		f.mu.Unlock()
		if err != nil {
			result = errors.Join(result, err)
			continue
		}
		delete(s.files, inode)
		f.refs = 0
		for id, h := range s.handles {
			if h.file == f {
				delete(s.handles, id)
			}
		}
	}
	for id := range s.sessions {
		live := false
		for _, h := range s.handles {
			if h.session == id {
				live = true
				break
			}
		}
		if !live {
			for _, r := range s.references {
				if r.session == id {
					live = true
					break
				}
			}
		}
		if !live {
			delete(s.sessions, id)
		}
	}
	return result
}

// issue runs only after the file server approves the exact plan.
func (s *Server) issue(ctx context.Context, principal string, grant cluster.Grant) (cluster.Credentials, error) {
	if s.cfg.Issue != nil {
		return s.cfg.Issue(ctx, principal, grant)
	}
	if err := ctx.Err(); err != nil {
		return cluster.Credentials{}, err
	}
	return s.cfg.Authority.Issue(principal, grant)
}
