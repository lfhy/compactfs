// Package authority supplies an ordered application authority journal and
// fixed-membership weighted Raft consensus for metadata and auth state machines.
// The paired authority protocol is also present; its configured fencer must
// actually isolate the peer before promotion.
package authority

import (
	"context"
	"errors"
	"time"

	hclog "github.com/hashicorp/go-hclog"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

const Version = 1

// EngineID names the consensus engine that owns an Authority directory.
type EngineID string

const (
	EngineWeightedRaft    EngineID = "weighted-raft"
	EnginePairedAuthority EngineID = "paired-authority"
	// EngineHashiCorpRaft owns a directory whose consensus log is maintained by
	// the upstream HashiCorp Raft engine. It is only accepted together with an
	// explicit Hashicorp runtime configuration.
	EngineHashiCorpRaft EngineID = "hashicorp-raft"

	// EngineVersionV1 is the only Authority consensus-engine version accepted
	// by this build.
	EngineVersionV1 uint32 = 1
)

type Role string

const (
	Leader   Role = "leader"
	Follower Role = "follower"
)

var (
	ErrNotLeader     = errors.New("metadata authority is not the active leader")
	ErrNotReady      = errors.New("metadata authority requires recovery and activation")
	ErrUnstableCut   = errors.New("metadata authority cut is not yet stable")
	ErrIndeterminate = errors.New("metadata commit outcome is indeterminate; recovery required")
	ErrDiverged      = errors.New("metadata authority histories diverged")
	ErrSequence      = errors.New("invalid metadata authority sequence")
	ErrFenceRequired = errors.New("successful external fencing is required")
	ErrClosed        = errors.New("metadata authority is closed")
	// ErrSnapshotRestartRequired reports a durable runtime InstallSnapshot that
	// can only be materialized by a controlled process restart. It is never a
	// substitute for an ordinary validation, identity or journal divergence error.
	ErrSnapshotRestartRequired = errors.New("runtime snapshot install requires a controlled restart")
)

// SnapshotRestartState identifies the exact durable snapshot cut whose native
// state could not be replaced in the running process. A new Authority starts
// without this state; it is only an in-process handoff to the Meta supervisor.
type SnapshotRestartState struct {
	Generation        uint64
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Commit            uint64
	Applied           uint64
	PayloadSHA256     string
	SourceNodeID      string
	DestinationNodeID string
	LocalCommitted    uint64
}

// ApplyFunc deterministically applies one decided journal entry. Authority
// verifies journal identity before invoking it; applying the same verified
// sequence again must be idempotent. A WAL-only domain keeps its applied marker
// with its RAM state and rebuilds a fresh state machine in journal order.
type ApplyFunc func(context.Context, uint64, []byte) error

// StagedApply owns a validated, unpublished change in a WAL-only RAM domain.
// Both callbacks must be non-nil on successful staging. Authority invokes
// exactly one: Publish after its journal transaction is durable, or Discard
// when it cannot commit. Publish must not fail, panic, perform I/O, or observe
// cancellation; both callbacks must release every resource retained by Stage.
type StagedApply struct {
	Publish func()
	Discard func()
}

// StageApplyFunc validates and stages a bounded deterministic RAM change. It
// may hold a domain lock until Publish or Discard, but must not change visible
// state, perform native persistence, or recursively call Authority. Payload is
// borrowed read-only through the finish callback. An error may return Discard
// to release ownership; otherwise an error must retain no resources.
type StageApplyFunc func(context.Context, uint64, []byte) (StagedApply, error)

// BatchCommand is one original journal command in an ordered WAL-only range.
// Payload is borrowed read-only until Publish or Discard finishes.
type BatchCommand struct {
	Sequence uint64
	// Previous is the immediately preceding applied sequence in this same
	// domain, or zero at genesis. Global Authority sequences may have gaps
	// occupied by other domains, so a native range must validate this explicit
	// predecessor instead of treating adjacent global numbers as a domain chain.
	Previous uint64
	Payload  []byte
}

// StageBatchApplyFunc validates a complete range against private domain state.
// It has the same ownership contract as StageApplyFunc, with one finish for
// the whole range. It must not implement staging by repeatedly borrowing a
// non-reentrant domain lock through StageApplyFunc.
type StageBatchApplyFunc func(context.Context, []BatchCommand) (StagedApply, error)

// NativeBatchApplyFunc applies one complete, contiguous, already committed
// command range to a domain with a second native database. Success requires
// every command to be applied and natively synced before return; an error must
// not be treated as success, and restart/prefix replay may still observe work
// that reached the native database before a failed Sync. A domain with one
// command may retain its ordinary ApplyFunc. The callback is idempotent for the exact verified
// sequence/payload range and must not call Authority recursively.
type NativeBatchApplyFunc func(context.Context, []BatchCommand) error

// PrepareBatchFunc plans independent, original-format commands in order under
// the Authority gate. It must use private virtual state, leave visible state
// unchanged and release all domain locks before returning. It cannot call
// Authority recursively. A failed plan proposes no commands.
type PrepareBatchFunc func(context.Context, uint64) ([][]byte, error)

// PrepareFunc runs under the common authority gate against the last committed
// state. It must not recursively call Commit, Transact or ViewBarrier.
type PrepareFunc func(context.Context, uint64) ([]byte, error)
type Peer interface {
	Call(context.Context, Request) (Response, error)
}
type Config struct {
	Directory, ClusterID, NodeID, PeerNodeID, Incarnation string
	Epoch                                                 uint64
	Role                                                  Role
	Peer                                                  Peer
	MaxEntryBytes                                         int
	ReplicationTimeout                                    time.Duration
	// ControlOnly opens an exact stopped Authority copy just far enough to
	// observe and complete a durable migration hold. It requires the HashiCorp
	// engine, refuses every domain registration, treats durable native-domain
	// journal history as opaque (integrity-verified but not semantically
	// replayed), and refuses to start with an unapplied committed tail. It must
	// never serve application state; the process gate that sets it also refuses
	// every non-control method.
	ControlOnly bool
	// Engine and EngineVersion identify the consensus engine that owns the
	// directory. When Engine is empty, Weighted selects the legacy-compatible
	// default. Existing journals are never reopened by a different engine.
	Engine        EngineID
	EngineVersion uint32
	// Weighted selects a fixed-membership weighted Raft authority. It cannot
	// reopen a journal created by the legacy paired protocol (or vice versa).
	Weighted bool
	// Hashicorp configures the upstream HashiCorp Raft runtime. It is required
	// exactly when Engine is EngineHashiCorpRaft and forbidden for every other
	// engine, so a persisted marker can never claim an engine this build cannot
	// actually open.
	Hashicorp *HashicorpConfig
}

// HashicorpConfig is the static, identity-bound configuration of the upstream
// HashiCorp Raft runtime. Authority always owns the on-disk directory; callers
// cannot supply a path, identity, epoch, or member set that differs from the
// enclosing Config. The leader and election timers are part of the persisted
// deployment identity even though Raft itself does not store them.
type HashicorpConfig struct {
	GroupID      string
	Generation   uint64
	Bind         string
	Advertise    string
	Members      []hashicorpraft.Member
	Membership   *hashicorpraft.MembershipPlan
	JoinExisting bool
	Transport    *hashicorpraft.SecureTransport
	Timeout      time.Duration
	Heartbeat    time.Duration
	Election     time.Duration
	Commit       time.Duration
	LeaderLease  time.Duration

	MaxAppendEntries  int
	SnapshotThreshold uint64
	SnapshotInterval  time.Duration
	TrailingLogs      uint64
	RetainSnapshots   int
	MaxSnapshotBytes  int64
	Logger            hclog.Logger
}
type Status struct {
	Version       int               `json:"version"`
	ClusterID     string            `json:"cluster_id"`
	NodeID        string            `json:"node_id"`
	PeerNodeID    string            `json:"peer_node_id"`
	Incarnation   string            `json:"incarnation"`
	Epoch         uint64            `json:"epoch"`
	Role          Role              `json:"role"`
	Last          uint64            `json:"last"`
	Committed     uint64            `json:"committed"`
	Applied       uint64            `json:"applied"`
	HeadHash      string            `json:"head_hash"`
	Ready         bool              `json:"ready"`
	Active        bool              `json:"active"`
	Pending       bool              `json:"pending"`
	FenceID       string            `json:"fence_id,omitempty"`
	DomainApplied map[string]uint64 `json:"domain_applied,omitempty"`
	Consensus     string            `json:"consensus,omitempty"`
	Term          uint64            `json:"term,omitempty"`
	LeaderID      string            `json:"leader_id,omitempty"`
	Activation    uint64            `json:"activation,omitempty"`
	VotingReady   bool              `json:"voting_ready,omitempty"`
}
type Result struct {
	Sequence    uint64 `json:"sequence"`
	Epoch       uint64 `json:"epoch"`
	Incarnation string `json:"incarnation"`
}
type Entry struct {
	Sequence    uint64 `json:"sequence"`
	Epoch       uint64 `json:"epoch"`
	Incarnation string `json:"incarnation"`
	Domain      string `json:"domain"`
	Payload     []byte `json:"payload"`
	Previous    string `json:"previous"`
	Hash        string `json:"hash"`
	Decision    string `json:"decision,omitempty"`
}
type Request struct {
	Operation   string `json:"operation"`
	ClusterID   string `json:"cluster_id"`
	NodeID      string `json:"node_id"`
	Epoch       uint64 `json:"epoch"`
	Incarnation string `json:"incarnation"`
	Entry       *Entry `json:"entry,omitempty"`
	Sequence    uint64 `json:"sequence,omitempty"`
}
type Response struct {
	Status Status `json:"status"`
	Entry  *Entry `json:"entry,omitempty"`
}
