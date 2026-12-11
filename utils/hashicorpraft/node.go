package hashicorpraft

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	hclog "github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

const (
	defaultTCPTimeout      = 10 * time.Second
	defaultCallTimeout     = 10 * time.Second
	defaultSnapshotBytes   = int64(64 << 20)
	maxSnapshotBytesLimit  = int64(16 << 30)
	defaultSnapshotEvery   = uint64(8192)
	defaultRetainSnapshots = 2
	defaultMaxPool         = 3
	storeFileName          = "raft.db"
	snapshotsDirName       = "snapshots"
)

// Member is one static voter. Dynamic membership changes are outside this
// adapter's current scope.
type Member struct {
	ID      string
	Address string
}

// ApplyFunc applies one committed command. It must be deterministic and must
// not recursively call Node. The context is canceled when the node shuts down.
// Returning an error reports the committed-but-failed local application to the
// requesting Propose caller as ErrCommitted plus ErrIndeterminate; it cannot
// roll the raft log back, so the owner must treat the node as failed and shut
// it down.
type ApplyFunc func(context.Context, *raft.Log) any

// CaptureFunc captures a stable image while raft FSM Snapshot is serialized
// with Apply. Persist may overlap later Applies, so the returned bytes must
// already be an immutable point-in-time image.
type CaptureFunc func(context.Context) ([]byte, error)

// RestoreFunc replaces the complete application state. It receives the
// authenticated adapter metadata and a defensive payload copy. Any returned
// error is treated as a potentially partial mutation: the FSM and Node are
// poisoned, and further Apply, Snapshot, Restore, and running Node operations
// fail with ErrFSMPoisoned.
type RestoreFunc func(context.Context, SnapshotMeta, []byte) error

// Hooks are required application behaviors. This package deliberately does
// not own or pretend to implement the Authority FSM. Every callback must honor
// context cancellation so Shutdown can release the FSM thread.
type Hooks struct {
	Apply   ApplyFunc
	Capture CaptureFunc
	Restore RestoreFunc
}

// Options describes one local static-voter node. Dir must already exist and
// becomes the home of the identity marker, bbolt store, and snapshots. The
// static-group identity is intentionally explicit: GroupID, Generation,
// PeerNodeID, Incarnation, and Epoch are all required.
type Options struct {
	Dir         string
	ClusterID   string
	NodeID      string
	PeerNodeID  string
	Incarnation string
	Epoch       uint64
	GroupID     string
	Generation  uint64
	Bind        string
	Advertise   string
	Members     []Member
	// Membership is an optional operator-staged target voter set. Nil keeps the
	// original static behavior. When a membership-plan.json exists in Dir, Open
	// loads it automatically; a caller-supplied plan must match that file.
	Membership *MembershipPlan
	// JoinExisting makes a fresh directory wait for an existing leader instead
	// of bootstrapping a new cluster. It requires a Membership plan that places
	// this node outside the bootstrap set.
	JoinExisting bool

	// SnapshotPeerNodeIDs optionally binds each snapshot producer's NodeID to
	// its exact PeerNodeID from a trusted static-group manifest. The map must
	// cover Members exactly, including this node's local PeerNodeID. Open owns
	// a defensive copy. A nil map preserves the legacy shared PeerNodeID rule;
	// a non-nil empty or incomplete map is rejected. This is provenance
	// validation, not transport authentication; SecureTransport remains required
	// by production callers.
	SnapshotPeerNodeIDs map[string]string
	// Capabilities is the immutable engine/command set returned by the
	// authenticated all-voter capability probe. It is not part of the legacy
	// transport hello and is copied/normalized at Open.
	Capabilities []Capability

	Timeout           time.Duration
	HeartbeatTimeout  time.Duration
	ElectionTimeout   time.Duration
	CommitTimeout     time.Duration
	LeaderLease       time.Duration
	MaxAppendEntries  int
	SnapshotThreshold uint64
	SnapshotInterval  time.Duration
	TrailingLogs      uint64
	RetainSnapshots   int
	MaxSnapshotBytes  int64
	Logger            hclog.Logger

	// SecureTransport enables mutual-TLS Raft traffic bound to the static
	// cluster/group identity. When nil the adapter keeps the legacy plaintext
	// loopback transport used by development tests.
	SecureTransport *SecureTransport
}

// Status is a point-in-time observation. Ready means a leader is known, the
// node has applied all known commits, and the engine is not shutting down. It
// is not a linearizability proof; use VerifyLeader or ReadBarrier for that.
type Status struct {
	State     string
	LeaderID  string
	Leader    string
	Term      uint64
	Last      uint64
	Commit    uint64
	Applied   uint64
	Ready     bool
	Started   bool
	ClusterID string
	NodeID    string
}

// SnapshotInfo describes the newest durable adapter snapshot published by one
// forced Snapshot call. Bytes and SHA256 cover the exact encoded envelope read
// back through the validating snapshot store; Generation comes from the
// envelope, not from a caller-supplied value.
type SnapshotInfo struct {
	Generation        uint64
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Term              uint64
	Commit            uint64
	Applied           uint64
	Bytes             int64
	SHA256            string
}

// Proposal reports the exact index and term of the applied local command.
type Proposal struct {
	Index    uint64
	Term     uint64
	Response any
}

// Node owns one identity-bound directory and one upstream HashiCorp raft
// engine. A Node is single-use; reopen the directory to restart it.
type Node struct {
	opts Options

	startMu      sync.Mutex
	mu           sync.Mutex
	membershipMu sync.Mutex
	identity     Identity
	store        *raftstore.Store
	boundStore   *staticConfigurationLogStore
	membership   atomic.Pointer[MembershipPlan]
	trans        *raft.NetworkTransport
	engine       *raft.Raft
	fsm          *callbackFSM
	snapshots    *callbackSnapshotStore
	snapshotRoot *os.Root
	secure       *secureStream
	started      bool
	closed       bool
	cleanupDone  chan struct{}
	cleanupErr   error

	lifecycle context.Context
	cancel    context.CancelFunc
}

// Open validates or creates the engine identity and returns a stopped node.
// It does not open the bbolt store or listen on a port until Start.
func Open(opts Options) (*Node, error) {
	opts = withDefaults(opts)
	opts.Members = append([]Member(nil), opts.Members...)
	if opts.Membership != nil {
		plan := opts.Membership.clone()
		opts.Membership = &plan
		if opts.SnapshotPeerNodeIDs == nil {
			opts.SnapshotPeerNodeIDs = plan.snapshotPeerNodeIDs()
		}
	}
	if opts.SnapshotPeerNodeIDs != nil {
		peers := make(map[string]string, len(opts.SnapshotPeerNodeIDs))
		for node, peer := range opts.SnapshotPeerNodeIDs {
			peers[node] = peer
		}
		opts.SnapshotPeerNodeIDs = peers
	}
	capabilities, err := normalizeCapabilities(opts.Capabilities)
	if err != nil {
		return nil, err
	}
	opts.Capabilities = capabilities
	filePlan, err := LoadMembershipPlan(opts.Dir)
	if err != nil {
		return nil, err
	}
	if filePlan != nil {
		if opts.Membership != nil && opts.Membership.Digest != filePlan.Digest {
			return nil, fmt.Errorf("%w: caller plan does not match %s", ErrMembershipPlan, membershipPlanFile)
		}
		opts.Membership = filePlan
	} else if opts.JoinExisting && opts.Membership == nil {
		return nil, fmt.Errorf("%w: join mode requires %s", ErrMembershipPlan, membershipPlanFile)
	}
	if err := ValidateOptions(opts); err != nil {
		return nil, err
	}
	identity, err := EnsureIdentity(opts.Dir, opts.identitySpec())
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	node := &Node{opts: opts, identity: identity, lifecycle: ctx, cancel: cancel}
	node.membership.Store(opts.Membership)
	return node, nil
}

func (opts Options) identitySpec() IdentitySpec {
	return IdentitySpec{
		ClusterID:   opts.ClusterID,
		NodeID:      opts.NodeID,
		PeerNodeID:  opts.PeerNodeID,
		Incarnation: opts.Incarnation,
		Epoch:       opts.Epoch,
		GroupID:     opts.GroupID,
		Generation:  opts.Generation,
		Members:     opts.Members,
	}
}

func withDefaults(opts Options) Options {
	if opts.Timeout <= 0 {
		opts.Timeout = defaultCallTimeout
	}
	if opts.HeartbeatTimeout <= 0 {
		opts.HeartbeatTimeout = time.Second
	}
	if opts.ElectionTimeout <= 0 {
		opts.ElectionTimeout = time.Second
	}
	if opts.CommitTimeout <= 0 {
		opts.CommitTimeout = 50 * time.Millisecond
	}
	if opts.LeaderLease <= 0 {
		opts.LeaderLease = 500 * time.Millisecond
	}
	if opts.MaxAppendEntries <= 0 {
		opts.MaxAppendEntries = 64
	}
	if opts.SnapshotThreshold == 0 {
		opts.SnapshotThreshold = defaultSnapshotEvery
	}
	if opts.SnapshotInterval <= 0 {
		opts.SnapshotInterval = 120 * time.Second
	}
	if opts.TrailingLogs == 0 {
		opts.TrailingLogs = 10240
	}
	if opts.RetainSnapshots <= 0 {
		opts.RetainSnapshots = defaultRetainSnapshots
	}
	if opts.MaxSnapshotBytes <= 0 {
		opts.MaxSnapshotBytes = defaultSnapshotBytes
	}
	if opts.Advertise == "" {
		opts.Advertise = opts.Bind
	}
	return opts
}

// ValidateOptions checks all side-effect-free adapter and upstream Raft
// options. It deliberately does not create an identity marker, open a store,
// bind a listener, or otherwise mutate Options.Dir; callers can use it before
// publishing an engine marker.
func ValidateOptions(raw Options) error {
	opts := withDefaults(raw)
	if _, err := normalizeCapabilities(opts.Capabilities); err != nil {
		return err
	}
	if strings.TrimSpace(opts.Bind) == "" {
		return errors.New("hashicorpraft: empty bind address")
	}
	if strings.TrimSpace(opts.Advertise) == "" {
		return errors.New("hashicorpraft: empty advertise address")
	}
	if _, err := net.ResolveTCPAddr("tcp", opts.Bind); err != nil {
		return fmt.Errorf("hashicorpraft: resolve bind address: %w", err)
	}
	if _, err := net.ResolveTCPAddr("tcp", opts.Advertise); err != nil {
		return fmt.Errorf("hashicorpraft: resolve advertise address: %w", err)
	}
	if opts.MaxSnapshotBytes > maxSnapshotBytesLimit {
		return fmt.Errorf("hashicorpraft: MaxSnapshotBytes %d exceeds limit %d", opts.MaxSnapshotBytes, maxSnapshotBytesLimit)
	}
	if err := validateMembers(opts.Members); err != nil {
		return err
	}
	runtimeMembers := opts.Members
	if opts.Membership != nil {
		if err := opts.Membership.validateFor(opts.ClusterID, opts.GroupID, opts.NodeID, opts.Advertise, opts.Members, opts.JoinExisting); err != nil {
			return err
		}
		if local, ok := opts.Membership.EffectiveMember(opts.NodeID); ok && local.PeerNodeID != "" {
			if local.Address != opts.Advertise || local.PeerNodeID != opts.PeerNodeID || local.Incarnation != opts.Incarnation || local.Epoch != opts.Epoch {
				return fmt.Errorf("%w: plan identity for local node %q differs from the engine identity", ErrIdentity, opts.NodeID)
			}
		}
		runtimeMembers = opts.Membership.members()
	}
	if opts.SnapshotPeerNodeIDs != nil {
		if len(opts.SnapshotPeerNodeIDs) != len(runtimeMembers) {
			return fmt.Errorf("%w: snapshot producer map must cover the complete static membership", ErrIdentity)
		}
		seenPeers := make(map[string]string, len(opts.SnapshotPeerNodeIDs))
		for _, member := range runtimeMembers {
			peer, ok := opts.SnapshotPeerNodeIDs[member.ID]
			if !ok || peer == "" || peer == member.ID || member.ID == opts.NodeID && peer != opts.PeerNodeID {
				return fmt.Errorf("%w: invalid snapshot producer binding for %q", ErrIdentity, member.ID)
			}
			if previous, exists := seenPeers[peer]; exists {
				return fmt.Errorf("%w: snapshot producer peer %q is bound to both %q and %q", ErrIdentity, peer, previous, member.ID)
			}
			seenPeers[peer] = member.ID
		}
	}
	if opts.SecureTransport != nil {
		transport := *opts.SecureTransport
		if opts.Membership != nil {
			applyMembershipPlanPins(&transport, *opts.Membership)
		}
		if err := transport.validate(opts.NodeID, runtimeMembers); err != nil {
			return err
		}
	}
	if !hasMember(runtimeMembers, opts.NodeID, opts.Advertise) {
		return fmt.Errorf("hashicorpraft: local node %q at %q is not the advertised static member", opts.NodeID, opts.Advertise)
	}
	if _, err := identityFromSpec(opts.identitySpec()); err != nil {
		return err
	}
	config := raft.DefaultConfig()
	config.LocalID = raft.ServerID(opts.NodeID)
	config.HeartbeatTimeout = opts.HeartbeatTimeout
	config.ElectionTimeout = opts.ElectionTimeout
	config.CommitTimeout = opts.CommitTimeout
	config.LeaderLeaseTimeout = opts.LeaderLease
	config.MaxAppendEntries = opts.MaxAppendEntries
	config.SnapshotInterval = opts.SnapshotInterval
	config.SnapshotThreshold = opts.SnapshotThreshold
	config.TrailingLogs = opts.TrailingLogs
	config.ShutdownOnRemove = false
	if err := raft.ValidateConfig(config); err != nil {
		return fmt.Errorf("hashicorpraft: invalid raft config: %w", err)
	}
	return nil
}

// Identity returns the durable identity validated by Open.
func (n *Node) Identity() Identity { return n.identity }

// Start opens the store, transport, and snapshot store, reconciles the durable
// bootstrap marker, and starts raft. A fresh directory is bootstrapped from the
// static member list; an existing store skips bootstrap and must satisfy its
// own durable configuration. A complete bootstrap marker without durable term
// state is rejected instead of recreating the cluster.
func (n *Node) Start(ctx context.Context, hooks Hooks) error {
	n.startMu.Lock()
	defer n.startMu.Unlock()
	if hooks.Apply == nil || hooks.Capture == nil || hooks.Restore == nil {
		return errors.New("hashicorpraft: Apply, Capture, and Restore hooks are required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return ErrClosed
	}
	if n.started {
		n.mu.Unlock()
		return errors.New("hashicorpraft: node already started")
	}
	n.mu.Unlock()

	identity, err := EnsureIdentity(n.opts.Dir, n.opts.identitySpec())
	if err != nil {
		return err
	}
	if identity != n.identity {
		return mismatchError(identity, n.identity)
	}
	snapshotDir := filepath.Join(n.opts.Dir, snapshotsDirName)
	if err := rejectHashiCorpPathSymlinks(snapshotDir); err != nil {
		return fmt.Errorf("hashicorpraft: inspect snapshot path: %w", err)
	}
	logger := n.opts.Logger
	if logger == nil {
		logger = hclog.New(&hclog.LoggerOptions{
			Name: "hashicorpraft", Level: hclog.Error, Output: io.Discard,
		})
	}
	store, err := raftstore.Open(filepath.Join(n.opts.Dir, storeFileName))
	if err != nil {
		return err
	}
	boundStore := newStaticConfigurationLogStore(store, identity, n.opts.Membership, n.opts.Members)
	var snapshotRoot *os.Root
	revokeReplay := func() {}
	fail := func(startErr error) error {
		revokeReplay()
		if snapshotRoot != nil {
			_ = snapshotRoot.Close()
		}
		_ = store.Close()
		return startErr
	}
	if err := os.Mkdir(snapshotDir, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return fail(fmt.Errorf("hashicorpraft: create snapshot directory: %w", err))
	}
	snapshotFile, err := raft.NewFileSnapshotStoreWithLogger(snapshotDir, n.opts.RetainSnapshots, logger)
	if err != nil {
		return fail(fmt.Errorf("hashicorpraft: open snapshot store: %w", err))
	}
	snapshotRoot, err = openDurableSnapshotRoot(filepath.Join(snapshotDir, snapshotsDirName))
	if err != nil {
		return fail(fmt.Errorf("hashicorpraft: own snapshot directory: %w", err))
	}
	advertise, err := net.ResolveTCPAddr("tcp", n.opts.Advertise)
	if err != nil {
		return fail(fmt.Errorf("hashicorpraft: resolve advertise address: %w", err))
	}
	trans, secure, err := newTransport(n.opts.Bind, advertise.String(), n.opts, logger)
	if err != nil {
		return fail(fmt.Errorf("hashicorpraft: open transport: %w", err))
	}
	failTransport := func(startErr error) error {
		_ = trans.Close()
		return fail(startErr)
	}
	if err := ctx.Err(); err != nil {
		return failTransport(err)
	}
	config := n.raftConfig(identity, logger)
	configuration := raftConfiguration(n.opts.Members)
	replayCtx, revoke := startupReplayContext(n.lifecycle, store)
	revokeReplay = revoke
	defer func() { revokeReplay() }()
	fsm := newCallbackFSM(identity, hooks, replayCtx, n.opts.MaxSnapshotBytes)
	fsm.snapshotPeerNodeIDs = n.opts.SnapshotPeerNodeIDs
	fsm.setMembershipPlan(n.membership.Load())
	snapshotStore := newCallbackSnapshotStore(snapshotFile, fsm)
	decision, err := prepareBootstrap(n.opts.Dir, identity, store, snapshotStore, configuration, n.opts.JoinExisting, n.opts.Membership, n.opts.Members)
	if err != nil {
		return failTransport(err)
	}
	if decision.bootstrap {
		if err := raft.BootstrapCluster(config, boundStore, store, snapshotFile, trans, configuration); err != nil {
			return failTransport(fmt.Errorf("hashicorpraft: bootstrap static members: %w", err))
		}
	}
	if decision.pruneBootstrapLog {
		// The imported snapshot at index 1 is the sole carrier of the
		// application base image. Removing the duplicate bootstrap log makes
		// a fresh voter's first synchronization use InstallSnapshot instead of
		// replaying index >= 2 against an empty FSM.
		if err := store.DeleteRange(FreshSnapshotIndex, FreshSnapshotIndex); err != nil {
			return failTransport(fmt.Errorf("hashicorpraft: prune imported bootstrap log: %w", err))
		}
		if first, err := store.FirstIndex(); err != nil || (first != 0 && first != FreshSnapshotIndex+1) {
			return failTransport(bootstrapInconsistent("pruned bootstrap log left first index %d err=%v", first, err))
		}
	}
	engine, err := raft.NewRaft(config, fsm, boundStore, store, snapshotStore, trans)
	revokeReplay()
	if err != nil {
		return failTransport(fmt.Errorf("hashicorpraft: start raft: %w", err))
	}
	configurationFuture := engine.GetConfiguration()
	if err := configurationFuture.Error(); err != nil {
		_ = engine.Shutdown().Error()
		return failTransport(fmt.Errorf("hashicorpraft: read durable configuration: %w", err))
	}
	if err := runtimeConfigurationAllowed(configurationFuture.Configuration(), configuration, n.opts.Membership, n.opts.JoinExisting); err != nil {
		_ = engine.Shutdown().Error()
		return failTransport(err)
	}
	if decision.publishComplete {
		if err := writeBootstrapMarker(n.opts.Dir, identity, bootstrapStateCompleted); err != nil {
			_ = engine.Shutdown().Error()
			return failTransport(bootstrapInconsistent("publish complete marker: %v", err))
		}
	}
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		_ = engine.Shutdown().Error()
		_ = trans.Close()
		_ = store.Close()
		_ = snapshotRoot.Close()
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		n.mu.Unlock()
		_ = engine.Shutdown().Error()
		_ = trans.Close()
		_ = store.Close()
		_ = snapshotRoot.Close()
		return err
	}
	n.store = store
	n.boundStore = boundStore
	n.trans = trans
	n.secure = secure
	n.engine = engine
	n.fsm = fsm
	n.snapshots = snapshotStore
	n.snapshotRoot = snapshotRoot
	n.started = true
	n.mu.Unlock()
	return nil
}

func rejectHashiCorpPathSymlinks(path string) error {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return fmt.Errorf("resolve %s: %v", path, err)
	}
	for current := filepath.Clean(absolute); ; current = filepath.Dir(current) {
		info, err := os.Lstat(current)
		if err == nil {
			if info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("path component %s is a symlink", current)
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("inspect %s: %v", current, err)
		}
		parent := filepath.Dir(current)
		if parent == current {
			return nil
		}
	}
}

func (n *Node) raftConfig(identity Identity, logger hclog.Logger) *raft.Config {
	config := raft.DefaultConfig()
	config.LocalID = raft.ServerID(identity.NodeID)
	config.Logger = logger
	config.HeartbeatTimeout = n.opts.HeartbeatTimeout
	config.ElectionTimeout = n.opts.ElectionTimeout
	config.CommitTimeout = n.opts.CommitTimeout
	config.LeaderLeaseTimeout = n.opts.LeaderLease
	config.MaxAppendEntries = n.opts.MaxAppendEntries
	config.SnapshotInterval = n.opts.SnapshotInterval
	config.SnapshotThreshold = n.opts.SnapshotThreshold
	config.TrailingLogs = n.opts.TrailingLogs
	config.ShutdownOnRemove = false
	return config
}

// Shutdown starts a single-use shutdown and waits until ctx expires or all
// owned resources close. If ctx expires, cleanup continues in the background;
// Close waits for that same cleanup.
func (n *Node) Shutdown(ctx context.Context) error {
	n.startMu.Lock()
	defer n.startMu.Unlock()
	n.mu.Lock()
	if n.closed {
		done := n.cleanupDone
		n.mu.Unlock()
		return waitCleanup(ctx, done, n)
	}
	n.closed = true
	n.started = false
	n.cancel()
	engine := n.engine
	trans := n.trans
	store := n.store
	snapshotRoot := n.snapshotRoot
	n.engine = nil
	n.trans = nil
	n.store = nil
	n.boundStore = nil
	n.fsm = nil
	n.snapshots = nil
	n.snapshotRoot = nil
	n.secure = nil
	done := make(chan struct{})
	n.cleanupDone = done
	n.mu.Unlock()

	go func() {
		var errs []error
		if engine != nil {
			if err := engine.Shutdown().Error(); err != nil {
				errs = append(errs, fmt.Errorf("hashicorpraft: shutdown raft: %w", err))
			}
		}
		if trans != nil {
			if err := trans.Close(); err != nil {
				errs = append(errs, fmt.Errorf("hashicorpraft: close transport: %w", err))
			}
		}
		if store != nil {
			if err := store.Close(); err != nil {
				errs = append(errs, fmt.Errorf("hashicorpraft: close store: %w", err))
			}
		}
		if snapshotRoot != nil {
			if err := snapshotRoot.Close(); err != nil {
				errs = append(errs, fmt.Errorf("hashicorpraft: close snapshot directory: %w", err))
			}
		}
		cleanupErr := errors.Join(errs...)
		n.mu.Lock()
		n.cleanupErr = cleanupErr
		n.mu.Unlock()
		close(done)
	}()
	return waitCleanup(ctx, done, n)
}

func (n *Node) cleanupError() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.cleanupErr
}

func waitCleanup(ctx context.Context, done <-chan struct{}, n *Node) error {
	if done == nil {
		return nil
	}
	select {
	case <-done:
		if n != nil {
			return n.cleanupError()
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("hashicorpraft: wait for shutdown: %w", ctx.Err())
	}
}

// Close waits without a deadline for shutdown cleanup.
func (n *Node) Close() error { return n.Shutdown(context.Background()) }

// Status returns a lock-safe snapshot of current raft observations.
func (n *Node) Status() Status {
	n.mu.Lock()
	engine := n.engine
	closed := n.closed
	started := n.started
	n.mu.Unlock()
	status := Status{
		State:     "Stopped",
		Started:   started,
		ClusterID: n.identity.ClusterID,
		NodeID:    n.identity.NodeID,
	}
	if closed {
		status.State = "Closed"
	}
	if engine == nil {
		return status
	}
	leaderAddr, leaderID := engine.LeaderWithID()
	state := engine.State()
	status.State = state.String()
	status.Leader = string(leaderAddr)
	status.LeaderID = string(leaderID)
	status.Term = engine.CurrentTerm()
	status.Last = engine.LastIndex()
	status.Commit = engine.CommitIndex()
	status.Applied = engine.AppliedIndex()
	status.Ready = state != raft.Shutdown && leaderAddr != "" && status.Applied >= status.Commit
	return status
}

// VerifyLeader confirms with a fresh quorum round that this node is still the
// leader. It does not run an FSM barrier.
func (n *Node) VerifyLeader(ctx context.Context) error {
	engine, err := n.running()
	if err != nil {
		return err
	}
	return n.waitFuture(ctx, engine.VerifyLeader(), "verify leader")
}

// ReadBarrier submits a leader barrier that waits for every preceding entry to
// be applied locally. Callers that need a specific term must read Status and
// verify it before dependent work; this package does not hold leadership.
func (n *Node) ReadBarrier(ctx context.Context) error {
	engine, err := n.running()
	if err != nil {
		return err
	}
	return n.waitFuture(ctx, engine.Barrier(remainingTimeout(ctx, n.opts.Timeout)), "read barrier")
}

// Propose submits one command without a caller-selected term.
func (n *Node) Propose(ctx context.Context, command []byte) (Proposal, error) {
	return n.ProposeInTerm(ctx, 0, command)
}

// ProposeInTerm rechecks a nonzero caller term immediately before enqueueing
// and verifies the exact applied log term afterwards. There is no atomic
// compare-and-append primitive in HashiCorp Raft: a term change between the
// enqueue and future completion is reported as ErrTermChanged and marked
// indeterminate because the command may have committed. Shutdown or leadership
// loss after enqueue also returns ErrIndeterminate. If the FSM Apply callback
// ran and failed, the result is ErrCommitted plus ErrIndeterminate.
//
// The upstream ApplyFuture has no cancellation operation. This method returns
// promptly when its context or the Node lifecycle closes, but the internal
// goroutine waiting on future.Error may remain blocked until the upstream
// future completes or that Raft process exits. A Node is single-use and must
// not be reused after shutdown.
func (n *Node) ProposeInTerm(ctx context.Context, expectedTerm uint64, command []byte) (Proposal, error) {
	engine, err := n.running()
	if err != nil {
		return Proposal{}, err
	}
	if err := ctx.Err(); err != nil {
		return Proposal{}, err
	}
	current := engine.CurrentTerm()
	if expectedTerm != 0 && current != expectedTerm {
		return Proposal{}, fmt.Errorf("%w: expected %d, current %d", ErrTermChanged, expectedTerm, current)
	}
	future := engine.Apply(append([]byte(nil), command...), remainingTimeout(ctx, n.opts.Timeout))
	errCh := make(chan error, 1)
	go func() { errCh <- future.Error() }()
	select {
	case futureErr := <-errCh:
		if futureErr != nil {
			return Proposal{Index: future.Index()}, classifyProposalFutureError(futureErr)
		}
	case <-ctx.Done():
		return Proposal{}, fmt.Errorf("%w: %w", ErrIndeterminate, ctx.Err())
	case <-n.lifecycle.Done():
		return Proposal{}, fmt.Errorf("%w: %w", ErrIndeterminate, ErrClosed)
	}
	result, ok := future.Response().(applyResult)
	if !ok {
		return Proposal{Index: future.Index()}, fmt.Errorf("%w: %w: unexpected FSM response type",
			ErrCommitted, ErrIndeterminate)
	}
	proposal := Proposal{Index: result.index, Term: result.term, Response: result.value}
	if result.err != nil {
		return proposal, fmt.Errorf("%w: %w: %w", ErrCommitted, ErrIndeterminate, mapError(result.err))
	}
	if expectedTerm != 0 && result.term != expectedTerm {
		return proposal, fmt.Errorf("%w: expected %d, committed in %d: %w",
			ErrTermChanged, expectedTerm, result.term, ErrIndeterminate)
	}
	return proposal, nil
}

// Snapshot forces one upstream snapshot, including the adapter metadata and
// payload checksum. Start's FileSnapshotStore retention setting applies.
func (n *Node) Snapshot(ctx context.Context) error {
	engine, err := n.running()
	if err != nil {
		return err
	}
	return n.waitFuture(ctx, engine.Snapshot(), "snapshot")
}

// SnapshotInfo forces one upstream snapshot and returns the newest snapshot
// actually published through the validating store. The payload is read back
// through Open so its envelope, configuration and FSM binding are checked
// again; the digest covers the exact encoded bytes a follower would install.
func (n *Node) SnapshotInfo(ctx context.Context) (SnapshotInfo, error) {
	var zero SnapshotInfo
	if err := n.Snapshot(ctx); err != nil {
		return zero, err
	}
	n.mu.Lock()
	store, fsm := n.snapshots, n.fsm
	n.mu.Unlock()
	if store == nil || fsm == nil {
		return zero, ErrNotStarted
	}
	list, err := store.List()
	if err != nil {
		return zero, fmt.Errorf("list durable snapshots: %w", err)
	}
	var newest *raft.SnapshotMeta
	for _, meta := range list {
		if meta != nil && (newest == nil || meta.Index > newest.Index) {
			newest = meta
		}
	}
	if newest == nil {
		return zero, errors.New("hashicorpraft: forced snapshot published no durable file")
	}
	meta, reader, err := store.Open(newest.ID)
	if err != nil {
		return zero, err
	}
	raw, readErr := io.ReadAll(reader)
	closeErr := reader.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return zero, fmt.Errorf("read durable snapshot: %w", err)
	}
	envelope, _, err := decodeSnapshot(bytes.NewReader(raw), fsm.maxSnapshotBytes)
	if err != nil {
		return zero, err
	}
	if meta.Index != envelope.AppliedIndex || meta.Term != envelope.AppliedTerm {
		return zero, fmt.Errorf("hashicorpraft: durable snapshot index/term %d/%d does not match envelope %d/%d",
			meta.Index, meta.Term, envelope.AppliedIndex, envelope.AppliedTerm)
	}
	status := n.Status()
	digest := sha256.Sum256(raw)
	return SnapshotInfo{
		Generation:        envelope.Generation,
		LastIncludedIndex: meta.Index,
		LastIncludedTerm:  meta.Term,
		Term:              status.Term,
		Commit:            status.Commit,
		Applied:           status.Applied,
		Bytes:             int64(len(raw)),
		SHA256:            hex.EncodeToString(digest[:]),
	}, nil
}

// Configuration returns the durable voter set currently known to the engine.
// It is an observation of this process, not a quorum read.
func (n *Node) Configuration(ctx context.Context) ([]Member, error) {
	engine, err := n.running()
	if err != nil {
		return nil, err
	}
	future := engine.GetConfiguration()
	if err := n.waitFuture(ctx, future, "read configuration"); err != nil {
		return nil, err
	}
	configuration := future.Configuration()
	members := make([]Member, 0, len(configuration.Servers))
	for _, server := range configuration.Servers {
		if server.Suffrage != raft.Voter {
			continue
		}
		members = append(members, Member{ID: string(server.ID), Address: string(server.Address)})
	}
	sort.Slice(members, func(i, j int) bool { return members[i].ID < members[j].ID })
	return members, nil
}

// MembershipPlan returns the current live plan. A nil result preserves the
// original static-membership behavior. The returned value is a deep copy.
func (n *Node) MembershipPlan() *MembershipPlan {
	if n == nil {
		return nil
	}
	plan := n.membership.Load()
	if plan == nil {
		return nil
	}
	copy := plan.clone()
	return &copy
}

// InstallMembershipPlan durably publishes and activates the immediate revision
// successor of the live plan without restarting the Raft engine. The plan file
// is synced first, then the authenticated transport route/pin table and the
// configuration-log authorization bound to the running engine. This is still
// only authorization: voter changes continue to commit through the Raft
// configuration log. A caller must install the same plan on every existing
// voter before asking the leader to add or remove a member.
func (n *Node) InstallMembershipPlan(ctx context.Context, plan MembershipPlan) error {
	if n == nil {
		return ErrClosed
	}
	if err := plan.validate(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	n.membershipMu.Lock()
	defer n.membershipMu.Unlock()
	n.startMu.Lock()
	defer n.startMu.Unlock()
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return ErrClosed
	}
	if !n.started || n.boundStore == nil {
		n.mu.Unlock()
		return ErrNotStarted
	}
	secure := n.secure
	boundStore := n.boundStore
	current := n.membership.Load()
	n.mu.Unlock()
	if current == nil {
		return ErrMembershipPlanRequired
	}
	if current.Digest == plan.Digest {
		return nil
	}
	if err := validateMembershipPlanSuccessor(*current, plan); err != nil {
		return err
	}
	if plan.ClusterID != n.opts.ClusterID || plan.GroupID != n.opts.GroupID {
		return fmt.Errorf("%w: plan belongs to cluster/group %q/%q, local is %q/%q",
			ErrMembershipPlan, plan.ClusterID, plan.GroupID, n.opts.ClusterID, n.opts.GroupID)
	}
	bootstrapDigest, err := configurationDigest(raftConfiguration(n.opts.Members))
	if err != nil {
		return fmt.Errorf("%w: bootstrap digest: %v", ErrMembershipPlan, err)
	}
	if plan.BootstrapSHA256 != bootstrapDigest {
		return fmt.Errorf("%w: plan bootstrap digest does not match the engine bootstrap set", ErrMembershipPlan)
	}
	if !plan.hasMember(n.opts.NodeID, n.opts.Advertise) {
		return fmt.Errorf("%w: local node %q at %q is not in the planned voter set",
			ErrMembershipPlan, n.opts.NodeID, n.opts.Advertise)
	}
	if local, ok := plan.EffectiveMember(n.opts.NodeID); ok && local.PeerNodeID != "" {
		if local.PeerNodeID != n.opts.PeerNodeID || local.Incarnation != n.opts.Incarnation || local.Epoch != n.opts.Epoch {
			return fmt.Errorf("%w: plan identity for local node %q differs from the running engine", ErrMembershipPlan, n.opts.NodeID)
		}
	}
	if secure != nil {
		sets := plan.effectiveCertificateSets()
		if len(sets) != len(plan.Members) {
			return fmt.Errorf("%w: successor plan must pin every planned member certificate", ErrMembershipPlan)
		}
		transport := *n.opts.SecureTransport
		applyMembershipPlanPins(&transport, plan)
		if current := secure.local.Load(); current != nil {
			transport.Certificate = current.cert
		}
		if err := transport.validate(n.opts.NodeID, plan.members()); err != nil {
			return fmt.Errorf("%w: successor transport pins: %v", ErrMembershipPlan, err)
		}
	}
	filePlan, err := LoadMembershipPlan(n.opts.Dir)
	if err != nil {
		return err
	}
	if filePlan != nil && filePlan.Digest != current.Digest {
		return fmt.Errorf("%w: %s no longer matches the live plan", ErrMembershipPlan, membershipPlanFile)
	}
	if err := PublishMembershipPlan(n.opts.Dir, plan); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if secure != nil {
		if err := secure.installMembershipPlan(plan); err != nil {
			return fmt.Errorf("%w: install transport plan: %v", ErrMembershipPlan, err)
		}
	}
	boundStore.installMembershipPlan(&plan)
	if peers := plan.snapshotPeerNodeIDs(); peers != nil && n.fsm != nil {
		n.fsm.setSnapshotPeerNodeIDs(peers)
	}
	if n.fsm != nil {
		n.fsm.setMembershipPlan(&plan)
	}
	n.membership.Store(&plan)
	return nil
}

// InstallLocalCertificate atomically switches this node's Raft mTLS leaf after
// the live plan has established an old+new overlap window. The required order
// is:
//
//  1. publish a version 2 plan whose local member set contains the currently
//     running fingerprint and the replacement fingerprint;
//  2. install that exact plan on every voter (InstallMembershipPlan);
//  3. call InstallLocalCertificate on each node.
//
// Until a later plan removes the old fingerprint, peers continue to accept the
// old certificate; that is the explicit rollback window. Refusals wrap
// ErrCertificateRotation and one of ErrCertificatePlanMismatch,
// ErrCertificateNotPinned, or ErrCertificateMaterial. A successful repeat with
// the already-running certificate is idempotent. The plan argument must be the
// live plan's exact digest.
func (n *Node) InstallLocalCertificate(ctx context.Context, cert tls.Certificate, plan MembershipPlan) error {
	if n == nil {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateLocalCertificate(cert); err != nil {
		return fmt.Errorf("%w: %w: %v", ErrCertificateRotation, ErrCertificateMaterial, err)
	}
	if err := plan.validate(); err != nil {
		return fmt.Errorf("%w: %w: %v", ErrCertificateRotation, ErrCertificatePlanMismatch, err)
	}
	n.membershipMu.Lock()
	defer n.membershipMu.Unlock()
	n.startMu.Lock()
	defer n.startMu.Unlock()
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return ErrClosed
	}
	if !n.started || n.secure == nil {
		n.mu.Unlock()
		return fmt.Errorf("%w: node is not a started mutual-TLS node", ErrCertificateRotation)
	}
	secure := n.secure
	current := n.membership.Load()
	n.mu.Unlock()
	if current == nil {
		return fmt.Errorf("%w: %w: no live membership plan", ErrCertificateRotation, ErrCertificatePlanMismatch)
	}
	if current.Digest != plan.Digest {
		return fmt.Errorf("%w: %w: plan %s is not the live plan %s",
			ErrCertificateRotation, ErrCertificatePlanMismatch, plan.Digest, current.Digest)
	}
	if err := secure.installLocalCertificate(cert, plan); err != nil {
		return fmt.Errorf("%w: %w", ErrCertificateRotation, err)
	}
	transport := *n.opts.SecureTransport
	transport.Certificate = cert
	applyMembershipPlanPins(&transport, plan)
	n.opts.SecureTransport = &transport
	return nil
}

// LocalCertificateFingerprint returns the lowercase hex SHA-256 of the leaf
// certificate currently used by the live mutual-TLS transport. An empty value
// means the Node is not running with SecureTransport or has not installed a
// local identity yet. It is an observation, not a promise about peer state.
func (n *Node) LocalCertificateFingerprint() string {
	if n == nil {
		return ""
	}
	n.mu.Lock()
	secure := n.secure
	n.mu.Unlock()
	if secure == nil {
		return ""
	}
	identity := secure.local.Load()
	if identity == nil {
		return ""
	}
	return identity.fingerprint
}

// AddVoter submits one planned voter addition through the Raft configuration
// log. It succeeds only when this process currently leads and the addressed
// server is present in the operator-staged plan. The caller must wait for the
// returned future (done here) before treating the member as part of quorum.
func (n *Node) AddVoter(ctx context.Context, id, address string) error {
	if n == nil {
		return ErrMembershipPlanRequired
	}
	n.membershipMu.Lock()
	defer n.membershipMu.Unlock()
	plan := n.membership.Load()
	if plan == nil {
		return ErrMembershipPlanRequired
	}
	if !plan.hasMember(id, address) {
		return fmt.Errorf("%w: %q at %q", ErrMemberNotPlanned, id, address)
	}
	engine, err := n.running()
	if err != nil {
		return err
	}
	future := engine.AddVoter(raft.ServerID(id), raft.ServerAddress(address), 0, 0)
	return n.waitFuture(ctx, future, "add voter")
}

// TransferLeadership moves active leadership to another voter named by the
// live plan. It is the safe first step for decommissioning the current leader:
// the caller then waits for the returned observation, installs the successor
// plan on the survivors and submits RemoveServer through the new leader. This
// method never changes membership by itself.
func (n *Node) TransferLeadership(ctx context.Context, id string) error {
	if n == nil {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	n.membershipMu.Lock()
	defer n.membershipMu.Unlock()
	plan := n.membership.Load()
	if plan == nil {
		return ErrMembershipPlanRequired
	}
	target, ok := plan.EffectiveMember(id)
	if !ok || strings.TrimSpace(target.Address) == "" {
		return fmt.Errorf("%w: %q", ErrMemberNotPlanned, id)
	}
	if id == n.opts.NodeID {
		return fmt.Errorf("%w: cannot transfer leadership to local node %q", ErrMembershipPlan, id)
	}
	engine, err := n.running()
	if err != nil {
		return err
	}
	timeout := n.opts.Timeout
	if timeout <= 0 {
		timeout = defaultCallTimeout
	}
	// Once the transfer request has been submitted, caller cancellation cannot
	// undo it. The old leader commonly loses its request context while stepping
	// down, so observe the outcome locally under a bounded, non-cancellable
	// context. Reporting the old context error here would audit a completed
	// transfer as failed and force an unnecessary operator retry.
	transferCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	futureErr := n.waitFuture(transferCtx, engine.LeadershipTransferToServer(
		raft.ServerID(id), raft.ServerAddress(target.Address)), "transfer leadership")
	deadline := time.Now().Add(timeout)
	for {
		status := n.Status()
		if status.LeaderID == id && status.State != "Leader" {
			return nil
		}
		if time.Now().After(deadline) {
			if futureErr != nil {
				return futureErr
			}
			return fmt.Errorf("hashicorpraft: leadership transfer to %q was acknowledged but not observed within %s", id, timeout)
		}
		select {
		case <-transferCtx.Done():
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// RemoveServer submits one planned voter removal. Only a current member that
// the plan deliberately omits can be removed; removing a member still named by
// the plan requires publishing a new plan first. This prevents an accidental
// removal from silently leaving the plan and the durable set inconsistent.
func (n *Node) RemoveServer(ctx context.Context, id string) error {
	if n == nil {
		return ErrMembershipPlanRequired
	}
	n.membershipMu.Lock()
	defer n.membershipMu.Unlock()
	plan := n.membership.Load()
	if plan == nil {
		return ErrMembershipPlanRequired
	}
	members, err := n.Configuration(ctx)
	if err != nil {
		return err
	}
	current := false
	for _, member := range members {
		if member.ID == id {
			current = true
			break
		}
	}
	if !current {
		return fmt.Errorf("%w: %q is not a current voter", ErrMemberNotPlanned, id)
	}
	for _, member := range plan.Members {
		if member.ID == id {
			return fmt.Errorf("%w: %q; publish the next plan first", ErrMemberStillPlanned, id)
		}
	}
	engine, err := n.running()
	if err != nil {
		return err
	}
	future := engine.RemoveServer(raft.ServerID(id), 0, 0)
	return n.waitFuture(ctx, future, "remove server")
}

func (n *Node) running() (*raft.Raft, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return nil, ErrClosed
	}
	if !n.started || n.engine == nil {
		return nil, ErrNotStarted
	}
	if n.fsm != nil {
		if poison := n.fsm.poisonError(); poison != nil {
			return nil, fmt.Errorf("%w: %w", ErrFSMPoisoned, poison)
		}
	}
	return n.engine, nil
}

func classifyProposalFutureError(futureErr error) error {
	if futureErr == nil {
		return nil
	}
	mapped := mapError(futureErr)
	// ErrRaftShutdown can be observed either before enqueue while the engine
	// is already closing or after an accepted proposal was abandoned with the
	// upstream apply queue. ApplyFuture does not expose which case occurred,
	// so the conservative classification is indeterminate.
	if errors.Is(futureErr, raft.ErrRaftShutdown) ||
		errors.Is(futureErr, raft.ErrLeadershipLost) {
		return fmt.Errorf("%w: %w", ErrIndeterminate, mapped)
	}
	return mapped
}

func (n *Node) waitFuture(ctx context.Context, future raft.Future, operation string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	errCh := make(chan error, 1)
	go func() { errCh <- future.Error() }()
	select {
	case err := <-errCh:
		return mapError(err)
	case <-ctx.Done():
		return fmt.Errorf("hashicorpraft: %s: %w", operation, ctx.Err())
	case <-n.lifecycle.Done():
		return fmt.Errorf("%w: %s did not complete before shutdown", ErrClosed, operation)
	}
}

func remainingTimeout(ctx context.Context, fallback time.Duration) time.Duration {
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return time.Nanosecond
		}
		if remaining < fallback {
			return remaining
		}
	}
	return fallback
}

func validateMembers(members []Member) error {
	if len(members) == 0 {
		return errors.New("hashicorpraft: at least one static member is required")
	}
	ids := make(map[string]struct{}, len(members))
	addresses := make(map[string]struct{}, len(members))
	for _, member := range members {
		if member.ID == "" || member.Address == "" {
			return errors.New("hashicorpraft: member id and address are required")
		}
		if _, ok := ids[member.ID]; ok {
			return fmt.Errorf("hashicorpraft: duplicate member id %q", member.ID)
		}
		if _, ok := addresses[member.Address]; ok {
			return fmt.Errorf("hashicorpraft: duplicate member address %q", member.Address)
		}
		ids[member.ID] = struct{}{}
		addresses[member.Address] = struct{}{}
	}
	return nil
}

func hasMember(members []Member, id, address string) bool {
	for _, member := range members {
		if member.ID == id && member.Address == address {
			return true
		}
	}
	return false
}

func raftConfiguration(members []Member) raft.Configuration {
	ordered := append([]Member(nil), members...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].ID < ordered[j].ID })
	configuration := raft.Configuration{Servers: make([]raft.Server, 0, len(ordered))}
	for _, member := range ordered {
		configuration.Servers = append(configuration.Servers, raft.Server{
			Suffrage: raft.Voter,
			ID:       raft.ServerID(member.ID),
			Address:  raft.ServerAddress(member.Address),
		})
	}
	return configuration
}

func runtimeConfigurationAllowed(got, bootstrap raft.Configuration, plan *MembershipPlan, join bool) error {
	if plan == nil {
		if !sameConfiguration(got, bootstrap) {
			return fmt.Errorf("%w: durable voters do not match Options.Members", ErrConfiguration)
		}
		return nil
	}
	if len(got.Servers) == 0 {
		if join {
			// A fresh joiner has no configuration until the leader's AddVoter
			// is committed and replicated. Waiting is the only valid state.
			return nil
		}
		return fmt.Errorf("%w: existing member has an empty durable configuration", ErrConfiguration)
	}
	if err := validateConfigurationInHistory(got, *plan, nil); err != nil {
		return err
	}
	return nil
}

func sameConfiguration(got, want raft.Configuration) bool {
	gotServers := append([]raft.Server(nil), got.Servers...)
	wantServers := append([]raft.Server(nil), want.Servers...)
	sort.Slice(gotServers, func(i, j int) bool { return gotServers[i].ID < gotServers[j].ID })
	sort.Slice(wantServers, func(i, j int) bool { return wantServers[i].ID < wantServers[j].ID })
	if len(gotServers) != len(wantServers) {
		return false
	}
	for i := range gotServers {
		if gotServers[i] != wantServers[i] {
			return false
		}
	}
	return true
}
