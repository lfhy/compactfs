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

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

// GenerationBatchIssuer signs independently approved grants after proving the
// captured Files service generation in the same fresh Authority view. It must
// not recursively call the service Gate or Authority ViewBarrier.
type GenerationBatchIssuer func(context.Context, string, []cluster.Grant) ([]cluster.Credentials, error)

// EntryGateFold is an explicit, immutable composition capability for
// whole-file control requests which already own an ordered Authority write
// range. It is not a protocol advertisement and does not change the wire or
// volume format. The omitted dispatcher Gate performs no mutation; the checks
// it used to provide run in the common Authority gate before index allocation.
type EntryGateFold struct {
	// CreateLeaseAdmission validates the captured Files generation before a
	// create reservation and again inside CreateLeaseBatch's prepare callback.
	// It covers the single create and the bounded batch create methods. A nil
	// callback retains the dispatcher entry Gate.
	CreateLeaseAdmission func(context.Context) error
	// PublishCommitClose permits only direct.publish_commit_close to rely on
	// its strict in-range DirectCommitAdmission and durable lease validation.
	// The dispatcher entry Gate remains for every other method.
	PublishCommitClose bool
}

type ServerConfig struct {
	// NamespaceID is derived from the authenticated identity, never a request path.
	NamespaceID string
	// Namespaces contains additional, independently owned file services. The
	// default service routes authenticated requests and owns their lifecycle.
	Namespaces         map[string]*Server
	ResolveNamespace   func(context.Context, string) (*Server, error)
	AuthorizePrincipal func(context.Context, cluster.Principal) error
	BeginPrincipal     func(context.Context, cluster.Principal) (func(), error)
	// RequestAdmission is an optional protocol policy checked before principal
	// refresh, namespace resolution, metadata watchers or Other dispatch. HTTP
	// transfers use method "http.transfer" after ticket authentication; health
	// uses "http.health" with an empty principal. It does not replace Gate or
	// native commit admission. Nil retains the existing protocol behavior.
	RequestAdmission func(context.Context, cluster.Principal, string) error
	Admission        *Admission
	FileSystem       core.Access
	Store            *clusterstore.Store
	// Compactor is an independently owned persistence worker. It is closed
	// before the namespace service releases its storage dependencies. A nil
	// worker preserves the legacy synchronous direct path.
	Compactor CompactionWorker
	DataKeys  map[string]cluster.NodeKeys
	Encoder   string
	Gate      func(context.Context) error
	// EntryGateFold optionally reuses the two required whole-file Authority
	// write ranges as their own generation admission. It must be configured
	// only by a homogeneous weighted-runtime assembly with the complete native
	// and durable-lease prerequisites below. Nil or partial configuration is
	// rejected or keeps the historical entry Gate.
	EntryGateFold EntryGateFold
	// DirectCommitAdmission optionally binds a direct mapping commit to this
	// service's authority generation. It runs inside the strict metadata
	// engine's serialized prepare, before the durable writer-lease check. It
	// must not acquire an authority barrier or call back into the filesystem.
	// This does not fence generic, HTTP transfer, or background mutations.
	DirectCommitAdmission meta.CommitAdmission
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
	// AcquireAfterRelease optionally combines the next direct.begin acquisition
	// with a bounded batch of completed plans' exact cleanup tokens. It must
	// use Leases' same durable manager, honor cancellation, and return a possibly
	// committed token with authority.ErrIndeterminate after an unknown result.
	// The input slice is read-only, borrowed only for the call, and must not be
	// modified or retained. All callback-owned access to that slice must end
	// before return; an already submitted Authority decision can still finish
	// after ErrIndeterminate. Nil retains immediate
	// cleanup and scalar acquisition. This is local composition, not a protocol
	// capability or a replacement for Gate/native commit admission.
	AcquireAfterRelease LeaseAcquireAfterRelease
	// CreateLeaseBatch is the optional weighted Authority ordered-range
	// committer used by create_data_with_lease. It must be the engine's real
	// TransactBatch and return every planned result identity. Nil disables the
	// protocol capability and keeps create_data plus direct.begin unchanged.
	CreateLeaseBatch func(context.Context, func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) ([]clustermeta.Result, error)
	// CreateLeaseBatchHinted declares the namespace/writerlease domains before
	// prepare so group commit can refuse a shared-domain caller without calling
	// prepare a second time. Nil falls back to CreateLeaseBatch.
	CreateLeaseBatchHinted func(context.Context, []string, func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) ([]clustermeta.Result, error)
	// FusedRelease optionally encodes one exact durable writer lease as a
	// relocatable v3 release payload for the same placement+namespace publish
	// range. It must return false unless every voter advertises the v3
	// capability and the record still names the local exact token; nil keeps
	// the scalar release proposal and asynchronous cleanup.
	FusedRelease func(context.Context, writerlease.Record) ([]byte, bool)
	// FusedReleaseBatch optionally encodes the complete exact lease set of a
	// multi-file publish as one relocatable v4 release payload. It must return
	// false unless every voter advertises both the v3 and v4 capabilities and
	// every record still names the local exact token; nil falls back to
	// per-lease FusedRelease.
	FusedReleaseBatch func(context.Context, []writerlease.Record) ([]byte, bool)
	// Issue may be called concurrently for independently admitted plans; it
	// must honor context cancellation and must not panic.
	Issue cluster.Issuer
	// IssueBatch optionally signs independently approved replica or read-page
	// grants under a shared authority barrier. It has the same cancellation and
	// concurrency requirements as Issue and must preserve order and exact scope.
	// When nil, direct grants use Issue once per replica or read page.
	IssueBatch cluster.BatchIssuer
	// IssueBatchAtGeneration additionally proves the Files service generation in
	// the same fresh Authority view that signs these grants. It must not invoke
	// Gate/ViewBarrier recursively. Direct begin/prepare may reuse this proof
	// instead of its historical middle standalone Gate. A canonical hit issues
	// no credentials, so the handler still performs Gate after preparation.
	// Nil is a plain signer and retains every historical Gate.
	IssueBatchAtGeneration      GenerationBatchIssuer
	Authenticate                cluster.Authenticator
	MaxIO, MaxHandles, MaxPlans int
	// ConcurrentWrites allows the compatibility HTTP write lane to enter
	// independent DataFile.WriteAt calls for one shared inode concurrently.
	// It is an explicit local-core scheduling capability: the core DataFile
	// still owns its write/close/flush lifecycle locks, while plan admission,
	// per-plan replay state and the quiesce mutation pin remain unchanged.
	// Direct placement services must leave this disabled; NewServer rejects the
	// combination with Store because that path has its own lease serialization.
	ConcurrentWrites    bool
	PlanTTL, SessionTTL time.Duration
	// PublishCloseCoalesceWindow optionally lets the Files service combine
	// concurrently admitted scalar direct.publish_commit_close requests into
	// the existing bounded K-file publication range. Zero preserves the legacy
	// scalar lock scope. This is scheduling only: every item retains its own
	// session, handle, lease, object, RF3 receipts, fence/CAS check and durable
	// close result, and an indeterminate range is never replayed.
	PublishCloseCoalesceWindow time.Duration
	// PublishCloseCoalesceAuto enables adaptive publish-close scheduling while
	// the explicit window remains zero. The first isolated caller uses the
	// legacy scalar lane without a timer; after a concurrent final is observed,
	// the internal five-millisecond window is used to assemble the existing
	// bounded K-file publication range. Every item retains its own session,
	// handle, lease, object, RF3 receipts, fence/CAS check and durable result.
	// PublishCloseCoalesceWindow and PublishCloseCoalesceAuto are mutually
	// exclusive.
	PublishCloseCoalesceAuto bool
	// publishCloseArrival is a package-private test seam for deterministic
	// maximum-group scheduling. It runs at the coalescer entry before queue
	// admission; nil leaves production scheduling untouched and it never
	// participates in ownership or consistency decisions.
	publishCloseArrival func()
	// publishCloseAdmitted and publishCloseWorkerStart are package-private test
	// seams for deterministic adaptive scheduling. admitted runs after ownership
	// transfer into the queue; workerStart delays only the local coalescer
	// worker. Both are nil in production.
	publishCloseAdmitted    func()
	publishCloseWorkerStart func()
	// Other handles node registration and discovery without exposing storage KV.
	// FastLocalWrite enables the single-shot static-identity write endpoint for
	// a local core. It is valid only with ConcurrentWrites and without a
	// placement Store; distributed direct services retain their own protocol.
	FastLocalWrite bool
	Other          cluster.RPCHandler
	Compute        cluster.RPCHandler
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

// batchWriterLeases is optional so existing embedders retain scalar cleanup.
// Implementations must preserve each complete token and honor cancellation.
// The caller owns records. Implementations must not retain or asynchronously
// use the slice after returning; the worker reuses its bounded backing array.
type batchWriterLeases interface {
	ReleaseBatch(context.Context, []writerlease.Record) error
}

// LeaseAcquireAfterRelease atomically consumes exact completed-plan cleanup
// tokens together with one new acquisition. See ServerConfig.AcquireAfterRelease.
type LeaseAcquireAfterRelease func(context.Context, writerlease.Request, []writerlease.Record) (writerlease.Record, error)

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
	mu         sync.RWMutex
	file       core.DataFile
	refs       int
	writeEpoch *writePlanEpoch // protected by Server.mu; nil is the initial epoch
	// pendingBegin protects the snapshot-to-lease transition while its owner
	// performs durable acquisition and signing outside both locks.
	pendingBegin *directBeginOwner // protected by Server.mu
	// retiring is set while an idle cache entry is being closed for eviction.
	// It is protected by Server.mu. Open waits for a retiring target instead of
	// attaching a new handle to a file whose CloseLocal is in flight.
	retiring bool
	// createLease is a durable acquisition made in the same ordered range as
	// this new file. The first matching direct write adopts it instead of a
	// second Acquire. Protected by Server.mu.
	createLease *createWriteLease
}
type remoteHandle struct {
	file               *sharedFile
	principal, session string
}
type remoteReference struct {
	reference          core.InodeReference
	principal, session string
}

// closedHandleTombstone is created only after a successful file.close or the
// optional whole-file final request completed the real core Close. It lets one
// exact, authenticated file.close retry converge after a lost final ACK.
// It is deliberately not a handle capability: read/write/lease operations and
// mismatched sessions still receive EBADF.
type closedHandleTombstone struct {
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
	// retirementMu serializes the short retirement hold used by a control
	// handler that has committed a replicated record but has not yet returned
	// its acknowledgement to the RPC writer. Close waits for existing holds
	// before canceling the RPC listener.
	retirementMu      sync.Mutex
	retirementHolds   int
	retirementClosing bool
	cfg               ServerConfig
	rpc               *cluster.RPCServer
	mu                sync.Mutex
	// publishClose is created only by an explicit nonzero scheduling window.
	// Its result remains item-local; it is never a distributed ownership proof.
	publishClose     *scalarPublishCloseCoalescer
	files            map[uint64]*sharedFile
	handles          map[string]remoteHandle
	closedHandles    map[string]closedHandleTombstone
	closedHandleFIFO []string
	references       map[string]remoteReference
	sessions         map[string]session
	leases           map[string]*writeLease
	pendingBegins    int // protected by mu; shares MaxPlans with leases
	// pendingBatchSlots is the plan budget already reserved by admitted
	// direct.begin_prepare_batch requests that have not converted it into a
	// pending begin or a lease yet. Protected by mu; shares MaxPlans with
	// leases and pendingBegins so a batch cannot over-admit alongside scalar
	// writers. Waiting is bounded by the request context and is not FIFO.
	pendingBatchSlots int
	plans             map[string]*transferPlan
	// fastRequests is a bounded session-scoped replay fence for static local
	// writes. Completed IDs remain until the bounded window evicts them or the
	// session closes; in-flight duplicates are rejected before the core.
	fastRequests    map[string]struct{}
	fastRequestFIFO []string
	pendingPlans    atomic.Int64
	// writeBodyPool reuses bounded compatibility HTTP request buffers. It is
	// local memory scheduling only; plan admission, hash verification and the
	// core's durability boundary remain unchanged.
	writeBodyPool *writeBodyPool
	ctx           context.Context
	cancel        context.CancelFunc
	wg            sync.WaitGroup
	releaseWG     sync.WaitGroup
	// releaseDone is initialized under mu after RPC/reaper shutdown and the
	// final dropLease. Its sole waiter only joins cleanup tasks; storage stays
	// owned until an explicit Close has waited and reacquired mu.
	releaseDone chan struct{}
	closed      bool
	// Cleanup permits cover active durable plans, queued records and in-flight
	// batches together. Queue publication/sealing happens only under mu.
	cleanupSlots      chan struct{}
	cleanupQueue      chan leaseCleanup
	cleanupWorkerDone chan struct{}
	cleanupBatch      batchWriterLeases
	leaseTurnover     *leaseTurnover
	cleanupSealed     bool
	// quiescing rejects mutating admissions while a capture barrier is
	// installed. recoveryRequired is a sticky local fail-stop after an
	// indeterminate create range; only process restart reconstructs RAM from
	// the native image. mutationOps counts admissions which continue after
	// Server.mu is released; quiesceDrained is closed when the last one
	// finishes. All fields are protected by Server.mu.
	quiescing        bool
	recoveryRequired bool
	mutationOps      int
	quiesceDrained   chan struct{}
	// quiesceProofScope is non-nil only while the actual Quiesce capture
	// callback runs after all fixed namespace barriers have drained/flushed.
	// Its immutable service set and identity are protected by mu.
	quiesceProofScope *quiesceProofScope
	// pendingHandles reserves handle budget for an open or create_data whose
	// core DataFile call is running after Server.mu is released. It is protected
	// by Server.mu and is included in every handle/reference admission check.
	pendingHandles int
	// pendingFiles reserves distinct shared-file slots for an admitted ordered
	// batch after its core preparation, while that batch is outside Server.mu.
	// It is protected by Server.mu and included in every file-table capacity
	// check, so publishing cannot fail merely because an unrelated open took the
	// final slot. A reservation is released when the batch falls back or its
	// newly created shared files have all been installed.
	pendingFiles     int
	metadataInstance string
	metadataWatchers map[string]struct{}
}

func NewServer(cfg ServerConfig) (*Server, error) {
	if cfg.FileSystem == nil || cfg.Authority == nil || cfg.ClusterID == "" || cfg.NodeID == "" {
		return nil, errors.New("filesystem, authority, cluster and node identity required")
	}
	if cfg.EntryGateFold.CreateLeaseAdmission != nil || cfg.EntryGateFold.PublishCommitClose {
		if cfg.Gate == nil {
			return nil, errors.New("entry-gate fold requires a service gate")
		}
	}
	if cfg.IssueBatchAtGeneration != nil && cfg.Gate == nil {
		return nil, errors.New("generation-bound batch issuer requires a service gate")
	}
	cfg.Leases = normalizeWriterLeases(cfg.Leases)
	if cfg.AcquireAfterRelease != nil {
		if _, ok := cfg.Leases.(batchWriterLeases); !ok || !cfg.RequireDurableLeases {
			return nil, errors.New("combined lease acquisition requires durable leases and exact batch cleanup")
		}
	}
	if cfg.RequireDurableLeases && cfg.Leases == nil {
		return nil, errors.New("strict file service requires durable writer leases")
	}
	if cfg.DirectCommitAdmission != nil {
		native, ok := cfg.FileSystem.(interface{ Namespace() *meta.Namespace })
		if !cfg.RequireDurableLeases || cfg.Leases == nil || cfg.Store == nil || !ok || native.Namespace() == nil {
			return nil, errors.New("direct commit admission requires a durable-lease service and an admission-aware namespace engine")
		}
		store := native.Namespace().Store()
		if store == nil {
			return nil, errors.New("direct commit admission requires an admission-aware namespace engine")
		}
		if _, ok := store.Engine.(meta.CommitAdmissionEngine); !ok {
			return nil, errors.New("direct commit admission requires an admission-aware namespace engine")
		}
	}
	if cfg.EntryGateFold.CreateLeaseAdmission != nil && ((cfg.CreateLeaseBatch == nil && cfg.CreateLeaseBatchHinted == nil) || !cfg.RequireDurableLeases || cfg.Leases == nil) {
		return nil, errors.New("create entry-gate fold requires the exact weighted batch committer and durable writer leases")
	}
	if cfg.EntryGateFold.PublishCommitClose {
		if cfg.DirectCommitAdmission == nil || cfg.Store == nil || !cfg.Store.SupportsPublishBatch() || !cfg.RequireDurableLeases || cfg.Leases == nil || (cfg.CreateLeaseBatch == nil && cfg.CreateLeaseBatchHinted == nil) {
			return nil, errors.New("publish-close entry-gate fold requires strict generation, durable-lease and publication-batch admission")
		}
		direct, ok := cfg.FileSystem.(interface{ PreparedExternalDirectSupported() bool })
		if !ok || !direct.PreparedExternalDirectSupported() {
			return nil, errors.New("publish-close entry-gate fold requires prepared direct mapping support")
		}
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
	if cfg.ConcurrentWrites && (cfg.Store != nil || cfg.FileSystem == nil || cfg.FileSystem.IsRemote()) {
		return nil, errors.New("concurrent compatibility writes require a local FileSystem without placement Store")
	}
	if cfg.FastLocalWrite && (!cfg.ConcurrentWrites || cfg.Store != nil || cfg.FileSystem == nil || cfg.FileSystem.IsRemote() || len(cfg.Keys) == 0 || cfg.Authenticate != nil) {
		return nil, errors.New("fast local write requires a local compatibility service with static identities")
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
	if cfg.PublishCloseCoalesceWindow < 0 || cfg.PublishCloseCoalesceWindow > 5*time.Millisecond {
		return nil, errors.New("publish-close coalesce window must be 0..5ms")
	}
	if cfg.PublishCloseCoalesceAuto && cfg.PublishCloseCoalesceWindow != 0 {
		return nil, errors.New("publish-close coalesce window and auto mode are mutually exclusive")
	}
	if cfg.PublishCloseCoalesceWindow > 0 || cfg.PublishCloseCoalesceAuto {
		probe := &Server{cfg: cfg}
		if !probe.wholeFileCloseBatchEnabled() {
			return nil, errors.New("publish-close coalescing requires the whole-file batch capability")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	instance, err := cluster.NewSecret()
	if err != nil {
		cancel()
		return nil, err
	}
	s := &Server{cfg: cfg, files: map[uint64]*sharedFile{}, handles: map[string]remoteHandle{}, closedHandles: make(map[string]closedHandleTombstone), sessions: map[string]session{}, plans: map[string]*transferPlan{}, fastRequests: make(map[string]struct{}), leases: map[string]*writeLease{}, writeBodyPool: newWriteBodyPool(cfg.ConcurrentWrites, cfg.MaxPlans, cfg.MaxIO), ctx: ctx, cancel: cancel, metadataInstance: instance, metadataWatchers: make(map[string]struct{})}
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: cfg.ClusterID, NodeID: cfg.NodeID, Keys: cfg.Keys, Authenticate: cfg.Authenticate, Handler: s.handle, MaxMessageBytes: controlMessageBytes, MaxInflight: 64})
	if err != nil {
		cancel()
		return nil, err
	}
	s.rpc = rpc
	if batch, ok := cfg.Leases.(batchWriterLeases); ok {
		s.cleanupBatch = batch
		if cfg.AcquireAfterRelease != nil {
			s.leaseTurnover = &leaseTurnover{leases: cfg.Leases, cleanup: batch, acquire: cfg.AcquireAfterRelease}
			s.cleanupBatch = s.leaseTurnover
		}
		s.cleanupSlots = make(chan struct{}, cfg.MaxPlans)
		s.cleanupQueue = make(chan leaseCleanup, cfg.MaxPlans)
		s.cleanupWorkerDone = make(chan struct{})
		go s.runLeaseCleanup()
	}
	s.wg.Add(1)
	go s.reap()
	if cfg.PublishCloseCoalesceWindow > 0 || cfg.PublishCloseCoalesceAuto {
		s.publishClose = newScalarPublishCloseCoalescer(s)
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.publishClose.run()
		}()
	}
	return s, nil
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/v1/control":
		s.rpc.ServeHTTP(w, r)
	case r.URL.Path == "/v1/files/write" && r.Method == http.MethodPost:
		s.serveFastWrite(w, r)
	case strings.HasPrefix(r.URL.Path, "/v1/files/"):
		s.serveTransfer(w, r)
	case r.URL.Path == "/healthz":
		if s.cfg.RequestAdmission != nil {
			if err := s.cfg.RequestAdmission(r.Context(), cluster.Principal{}, "http.health"); err != nil {
				http.Error(w, "serving admission unavailable", http.StatusServiceUnavailable)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
	default:
		http.NotFound(w, r)
	}
}

// HoldRetirement lets a control handler register its intent before committing
// a replicated record. Close must not cancel the Files-owned RPC listener until
// the handler's acknowledgement has reached the writer; otherwise a durable
// control record can be applied while its caller sees EOF. The returned
// function is idempotent. Outside an RPC call the handler should release it
// before returning.
func (s *Server) HoldRetirement() func() {
	s.retirementMu.Lock()
	if s.retirementClosing {
		s.retirementMu.Unlock()
		return func() {}
	}
	s.retirementHolds++
	s.retirementMu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			s.retirementMu.Lock()
			if s.retirementHolds > 0 {
				s.retirementHolds--
			}
			s.retirementMu.Unlock()
		})
	}
}

func (s *Server) awaitRetirementHolds(ctx context.Context) error {
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		s.retirementMu.Lock()
		holds := s.retirementHolds
		s.retirementMu.Unlock()
		if holds == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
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
	case "setxattr", "removexattr", "mknod", "symlink", "create", "create_data", "create_data_with_lease", "create_data_with_lease_batch", "create_data_with_lease_multi_parent_batch", "direct.create_data_with_lease_begin_prepare", "setattr", "remove", "rename", "link", "unlink", "rename_entry", "file.setattr", "file.truncate", "file.discard", "write.plan", "block.geometry":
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
		if f != nil && f.retiring {
			// An idle entry is being closed for eviction. Read the namespace
			// instead of blocking on a DataFile whose CloseLocal is in flight.
			f = nil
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
		var statfs *core.FSStats
		if provider, ok := fs.(core.StatFSProvider); ok {
			sampled, statfsErr := provider.StatFS(ctx)
			if statfsErr != nil && !errors.Is(statfsErr, backend.ErrNotSupported) {
				return failure(statfsErr), nil
			}
			if statfsErr == nil {
				statfs = &sampled
			}
		}
		return reply{Volume: &VolumeInfo{NamespaceID: s.cfg.NamespaceID, Direct: s.cfg.Store != nil, FastLocalWrite: s.cfg.FastLocalWrite, DirectReadBatch: s.directReadBatchEnabled(), PublishCommit: s.publishCommitEnabled(), RawFirst: s.asyncCompactionEnabled(), PublishBatch: s.publishBatchEnabled(), BeginPrepare: s.beginPrepareEnabled(), BeginPrepareFullWindow: s.beginPrepareEnabled(), BeginPrepareBatch: s.beginPrepareBatchEnabled(), CreateWithLease: s.createWithLeaseEnabled(), CreateWithLeaseBatch: s.createWithLeaseBatchEnabled(), CreateWithLeaseMultiParentBatch: s.createWithLeaseMultiParentBatchEnabled(), CreatePrepare: s.createPrepareEnabled(), WholeFileClose: s.wholeFileCloseEnabled(), WholeFileCloseBatch: s.wholeFileCloseBatchEnabled(), AtomicAppend: s.cfg.Store != nil, WriterRenew: s.cfg.Store != nil && s.cfg.Leases != nil, WriterRenewObjects: s.cfg.Store != nil && s.cfg.Leases != nil, Encoder: s.cfg.Encoder, Version: version, VolumeID: fs.VolumeID(), Format: fs.Format(), DirectoryPageSize: fs.DirectoryPageSize(), HasWriteback: fs.HasWriteback(), MaxIO: s.cfg.MaxIO, NodeID: s.cfg.NodeID, MetadataChanges: s.cfg.ReadMetadataChanges != nil, EntryVersioning: entryVersioning, EntryPathVersioning: entryPathVersioning, HomeEpoch: state.HomeEpoch, MinSeq: state.MinSeq, Consistency: state.Consistency, StatFS: statfs}}, nil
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
	if s.cfg.RequestAdmission != nil {
		if err := s.cfg.RequestAdmission(ctx, p, method); err != nil {
			return nil, err
		}
	}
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
	if method == "direct.publish_batch" && len(raw) > directPublishBatchBytes {
		return failure(syscall.E2BIG), nil
	}
	q, err := decodeRequest(raw)
	if method == "create_data_with_lease_batch" || method == "create_data_with_lease_multi_parent_batch" {
		q, err = decodeBatchRequest(raw)
	}
	if method == "direct.publish_commit_close_batch" {
		q, err = decodePublishCloseBatchRequest(raw)
	}
	if method == "direct.begin_prepare_batch" {
		q, err = decodeDirectBeginPrepareBatchRequest(raw)
	}
	if err != nil {
		return failure(syscall.EINVAL), nil
	}
	if mutation(method) && !(method == "block.geometry" && q.ReadOnly) && !hasRole(p, "client") {
		return nil, cluster.Error(cluster.CodePermissionDenied, "read-only identity")
	}
	if mutation(method) && !(method == "block.geometry" && q.ReadOnly) {
		if err := lockContext(ctx, &s.mu); err != nil {
			return nil, err
		}
		recovery := s.recoveryRequired
		s.mu.Unlock()
		if recovery {
			return failure(syscall.EBUSY), nil
		}
	}

	if s.cfg.Gate != nil && !s.entryGateFolded(method) {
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
	if method == "sync" {
		return s.handleFilesystemSync(ctx, p, q)
	}
	if method == "sync_metadata" {
		return s.handleMetadataSync(ctx, p, q)
	}
	if method == "setattr" {
		return s.handleSetattr(ctx, p, q)
	}
	if method == "inode.release" {
		return s.handleInodeRelease(ctx, p, q)
	}
	if method == "inode.retain" {
		return s.handleInodeRetain(ctx, p, q)
	}
	if namespaceCreateOperation(method) {
		return s.handleNamespaceCreate(ctx, p, q, method)
	}
	if xattrOperation(method) {
		return s.handleXattr(ctx, p, q, method)
	}
	if blockGeometryOperation(method) {
		return s.handleBlockGeometry(ctx, p, q)
	}
	if linkOperation(method) {
		return s.handleLink(ctx, p, q)
	}
	if removeOperation(method) {
		return s.handleRemove(ctx, p, q)
	}
	if renameEntryOperation(method) {
		return s.handleRenameEntry(ctx, p, q)
	}
	if renameOperation(method) {
		return s.handleRename(ctx, p, q)
	}
	if unlinkOperation(method) {
		return s.handleUnlink(ctx, p, q)
	}
	if createDataOperation(method) {
		return s.handleCreateData(ctx, p, q)
	}
	if method == "create_data_with_lease" {
		return s.handleCreateDataWithLease(ctx, p, q)
	}
	if method == "create_data_with_lease_batch" {
		return s.handleCreateDataWithLeaseBatch(ctx, p, q)
	}
	if method == "create_data_with_lease_multi_parent_batch" {
		return s.handleCreateDataWithLeaseMultiParentBatch(ctx, p, q)
	}
	if method == "direct.create_data_with_lease_begin_prepare" {
		return s.handleCreateDataPrepare(ctx, p, q)
	}
	if method == "direct.begin_prepare_batch" {
		return s.handleDirectBeginPrepareBatch(ctx, p, q)
	}
	if method == "direct.publish_commit_close_batch" {
		return s.handlePublishCommitCloseBatch(ctx, p, q)
	}
	if openOperation(method) {
		return s.handleOpen(ctx, p, q)
	}
	if method == "direct.begin_prepare" {
		return s.handleDirectBeginPrepare(ctx, p, q)
	}
	if method == "direct.prepare" {
		return s.handleDirectPrepare(ctx, p, q)
	}
	if method == "direct.begin" {
		return s.handleDirectBegin(ctx, p, q)
	}
	if method == "direct.publish_commit_close" && s.publishClose != nil {
		if result, err, handled := s.publishClose.request(ctx, p, q); handled {
			return result, err
		}
	}
	return s.handleLegacyDirect(ctx, p, q, method)
}

// entryGateFolded is intentionally method-specific. Other direct mutations,
// generic publication, begin/prepare, state reads and every future method keep
// the historical dispatcher Gate unless they are added here with a complete
// in-range admission proof of their own.
func (s *Server) entryGateFolded(method string) bool {
	switch method {
	case "create_data_with_lease":
		return s.cfg.EntryGateFold.CreateLeaseAdmission != nil && s.createWithLeaseEnabled()
	case "create_data_with_lease_batch":
		return s.cfg.EntryGateFold.CreateLeaseAdmission != nil && s.createWithLeaseBatchEnabled()
	case "create_data_with_lease_multi_parent_batch":
		return s.cfg.EntryGateFold.CreateLeaseAdmission != nil && s.createWithLeaseMultiParentBatchEnabled()
	case "direct.publish_commit_close":
		return s.cfg.EntryGateFold.PublishCommitClose && s.cfg.DirectCommitAdmission != nil && s.wholeFileCloseEnabled()
	default:
		return false
	}
}

// The remaining direct methods retain their original state/file lock scope.
// A provisional begin owns the inode gate without retaining the file mutex
// across durable acquisition/signing. Wait for that owner outside s.mu so an
// old direct request cannot indirectly pin the namespace behind its snapshot.
func (s *Server) handleLegacyDirect(ctx context.Context, p cluster.Principal, q request, method string) (any, error) {
	var epoch *sessionEpoch
	var file *sharedFile
	for {
		result, err, wait := s.tryLegacyDirect(ctx, p, q, method, epoch, file)
		if wait == nil {
			return normalizeWholeFileReply(method, result), err
		}
		if epoch == nil {
			epoch, file = wait.epoch, wait.file
		}
		select {
		case <-wait.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

type directBeginWait struct {
	done  <-chan struct{}
	epoch *sessionEpoch
	file  *sharedFile
}

func (s *Server) tryLegacyDirect(ctx context.Context, p cluster.Principal, q request, method string, epoch *sessionEpoch, file *sharedFile) (any, error, *directBeginWait) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err, nil
	}
	if s.closed {
		return failure(syscall.ESHUTDOWN), nil, nil
	}
	if s.blockedByQuiesce(method, q.ReadOnly) {
		return failure(syscall.EBUSY), nil, nil
	}
	if v, ok := s.sessions[q.Session]; ok && v.principal != p.ID {
		return failure(syscall.EACCES), nil, nil
	} else if ok && v.closing {
		return failure(syscall.EBADF), nil, nil
	}
	if _, ok := s.sessions[q.Session]; !ok && len(s.sessions) >= s.cfg.MaxHandles {
		return failure(syscall.EMFILE), nil, nil
	}
	v := s.touchSession(q.Session, p.ID)
	h, ok := s.handles[q.Handle]
	if !ok || h.principal != p.ID || h.session != q.Session {
		return failure(syscall.EBADF), nil, nil
	}
	if epoch != nil && (v.epoch != epoch || h.file != file) {
		return failure(syscall.EBADF), nil, nil
	}
	f := h.file
	if !strings.HasPrefix(method, "direct.") {
		return nil, cluster.Error(cluster.CodeInvalidArgument, "unknown filesystem method"), nil
	}
	if pending := f.pendingBegin; pending != nil {
		if method == "direct.append" {
			return failure(syscall.EAGAIN), nil, nil
		}
		return nil, nil, &directBeginWait{done: pending.done, epoch: v.epoch, file: f}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	result, err := s.directHandle(ctx, p, method, q, f)
	return result, err, nil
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
	quiesced := t != nil && t.plan.Operation == "file.write" && (s.quiescing || s.recoveryRequired)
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
	// A local-export client may spend the body-transfer interval between the
	// control plan and DataFile.WriteAt. Keep the raw writeback scheduler aware
	// of that whole foreground interval when the core exposes the optional
	// local hint; this is not a lock and never changes the write's durability or
	// ownership boundary.
	releaseForeground := func() {}
	if activity, ok := s.cfg.FileSystem.(core.ForegroundWriteActivity); ok {
		releaseForeground = activity.BeginForegroundWrite()
	}
	defer releaseForeground()
	if r.ContentLength != t.plan.Object.Size {
		http.Error(w, "length mismatch", http.StatusBadRequest)
		return
	}
	var body []byte
	if s.writeBodyPool != nil {
		body, err = s.writeBodyPool.acquire(t.plan.Object.Size)
		if err == nil {
			defer s.writeBodyPool.release(body)
			err = readExactInto(r.Body, body)
		}
	} else {
		body, err = readExact(r.Body, t.plan.Object.Size)
	}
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
	if err := s.lockTransferAfterBegin(r.Context(), t); err != nil {
		if r.Context().Err() == nil {
			http.Error(w, "authority unavailable", http.StatusServiceUnavailable)
		}
		return
	}
	if s.quiescing || s.recoveryRequired {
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
	if err := s.lockTransferAfterBegin(r.Context(), t); err != nil {
		if r.Context().Err() == nil {
			http.Error(w, "authority unavailable", http.StatusServiceUnavailable)
		}
		return
	}
	if s.quiescing || s.recoveryRequired {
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
	var lockErr error
	if s.cfg.ConcurrentWrites {
		lockErr = lockRContext(r.Context(), &t.file.mu)
	} else {
		lockErr = lockRWContext(r.Context(), &t.file.mu)
	}
	if lockErr != nil {
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	n, err := t.file.file.WriteAt(r.Context(), body, t.offset)
	if s.cfg.ConcurrentWrites {
		t.file.mu.RUnlock()
	} else {
		t.file.mu.Unlock()
	}
	result := failure(err)
	result.N = n
	t.done = true
	t.result = result
	s.writeAck(w, r, t, result)
	if err := s.consume(r.Context(), id, t); err != nil {
		panic(http.ErrAbortHandler)
	}
}

// lockTransferAfterBegin returns with s.mu held. A begin that has not yet
// published its lease preserves the old HTTP admission wait, without holding
// namespace state. No mutation/body write has been admitted at either caller;
// after waking, authority and the caller's complete plan/owner gates run again.
// Completed acknowledgements bypass this helper and never repeat WriteAt.
func (s *Server) lockTransferAfterBegin(ctx context.Context, t *transferPlan) error {
	for {
		if err := lockContext(ctx, &s.mu); err != nil {
			return err
		}
		pending := t.file.pendingBegin
		if pending == nil {
			return nil
		}
		s.mu.Unlock()
		select {
		case <-pending.done:
		case <-ctx.Done():
			return ctx.Err()
		}
		if s.cfg.Gate != nil {
			if err := s.cfg.Gate(ctx); err != nil {
				return err
			}
		}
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
			for _, f := range s.files {
				if reserved := f.createLease; reserved != nil && !now.Before(reserved.record.Expires) {
					s.releaseCreateLeaseLocked(f)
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
	s.retirementMu.Lock()
	s.retirementClosing = true
	s.retirementMu.Unlock()
	holdErr := s.awaitRetirementHolds(ctx)
	if err := s.closeCompactor(ctx); err != nil {
		return errors.Join(holdErr, err)
	}
	s.cancel()
	if err := s.rpc.Close(ctx); err != nil {
		return errors.Join(holdErr, err)
	}
	for _, child := range s.namespaceChildren() {
		if err := child.Close(ctx); err != nil {
			return errors.Join(holdErr, err)
		}
	}
	if err := ctx.Err(); err != nil {
		return errors.Join(holdErr, err)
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
	s.closed = true
	s.plans = map[string]*transferPlan{}
	for id := range s.leases {
		s.dropLease(id)
	}
	for _, f := range s.files {
		s.releaseCreateLeaseLocked(f)
	}
	if s.cleanupQueue != nil && !s.cleanupSealed {
		if s.leaseTurnover != nil {
			s.leaseTurnover.seal()
		}
		close(s.cleanupQueue)
		s.cleanupSealed = true
	}
	if s.releaseDone == nil {
		// Every producer holds mu. RPC handlers and the reaper have joined,
		// and closed rejects the remaining HTTP admissions, so no new Add
		// can race this Wait. Repeated Close calls share this one waiter.
		s.releaseDone = make(chan struct{})
		go func(done chan struct{}) {
			s.releaseWG.Wait()
			close(done)
		}(s.releaseDone)
	}
	releaseDone := s.releaseDone
	s.mu.Unlock()
	select {
	case <-releaseDone:
	case <-ctx.Done():
		return ctx.Err()
	}
	if s.cleanupWorkerDone != nil {
		select {
		case <-s.cleanupWorkerDone:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := lock(&s.mu); err != nil {
		return err
	}
	defer s.mu.Unlock()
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
		if err := lockRWContext(ctx, &f.mu); err != nil {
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

func (s *Server) issueBatch(ctx context.Context, principal string, grants []cluster.Grant) ([]cluster.Credentials, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.cfg.IssueBatchAtGeneration != nil {
		credentials, err := s.cfg.IssueBatchAtGeneration(ctx, principal, grants)
		if err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(credentials) != len(grants) {
			return nil, errors.New("generation-bound batch issuer returned an incomplete credential set")
		}
		return credentials, nil
	}
	if s.cfg.IssueBatch != nil {
		credentials, err := s.cfg.IssueBatch(ctx, principal, grants)
		if err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(credentials) != len(grants) {
			return nil, errors.New("batch issuer returned an incomplete credential set")
		}
		return credentials, nil
	}
	credentials := make([]cluster.Credentials, 0, len(grants))
	for _, grant := range grants {
		credential, err := s.issue(ctx, principal, grant)
		if err != nil {
			return nil, err
		}
		credentials = append(credentials, credential)
	}
	return credentials, nil
}
