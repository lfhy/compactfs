package replica

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/meta"
)

const EventualRPCVersion = 1
const EventualRPCMessageBytes = 64 << 20

var (
	ErrEventualIdentity = errors.New("eventual replication identity mismatch")
	ErrEventualAck      = errors.New("invalid eventual replication acknowledgement")
	ErrEventualClosed   = errors.New("eventual replication closed")
)

// EventualHome pins a stream to one namespace and Home generation. A new
// generation requires explicit offline recovery; RPC never promotes a replica.
type EventualHome struct {
	Domain          string `json:"domain"`
	HomeIncarnation string `json:"home_incarnation"`
	HomeEpoch       string `json:"home_epoch"`
}

type EventualStatus struct {
	EventualHome
	Version   int    `json:"version"`
	ReplicaID string `json:"replica_id"`
	Sequence  uint64 `json:"sequence"`
}

type EventualAck struct {
	EventualStatus
	EventID string `json:"event_id"`
	Hash    string `json:"hash"`
}

func eventualHome(config meta.HomeConfig) EventualHome {
	return EventualHome{Domain: config.Domain, HomeIncarnation: config.HomeIncarnation, HomeEpoch: config.HomeEpoch}
}

func validEventualHome(home meta.HomeConfig) bool {
	if home.Domain == "" || home.HomeIncarnation == "" || home.HomeEpoch == "" {
		return false
	}
	_, err := meta.NewHomeMutationEvent(home.Domain, home.HomeIncarnation, home.HomeEpoch, 1, []byte(`{"version":6,"operations":[]}`))
	return err == nil
}

func validEventualID(id string) bool {
	return id != "" && len(id) <= 128 && !strings.ContainsAny(id, "\x00/\\\r\n")
}

type EventualReceiverConfig struct {
	Engine          meta.Engine
	ReplicaID       string
	Home            meta.HomeConfig
	SourcePrincipal string
	Snapshot        *EventualSnapshotReceiverConfig
}

// EventualReceiver applies one pinned stream to a borrowed native-only engine.
// The caller must not serve an existing Namespace RAM view over that engine:
// applying native transactions does not publish changes into a live Namespace.
// The caller owns the RPC server/listener and stops it before closing receiver,
// then closes the engine. Receiver.Close seals admission and joins admitted work.
type EventualReceiver struct {
	config            EventualReceiverConfig
	home              EventualHome
	gate              chan struct{}
	life              context.Context
	cancel            context.CancelFunc
	snapshotDirectory string
	snapshotFailure   error
	upload            *eventualSnapshotUpload
	closeOnce         sync.Once
	closeErr          error
}

func NewEventualReceiver(ctx context.Context, config EventualReceiverConfig) (*EventualReceiver, error) {
	if config.Engine == nil || !validEventualID(config.ReplicaID) || !validEventualID(config.SourcePrincipal) || !validEventualHome(config.Home) {
		return nil, ErrEventualIdentity
	}
	if _, ok := config.Engine.(meta.Syncer); !ok {
		return nil, errors.New("eventual receiver requires durable metadata Syncer")
	}
	if err := meta.InitMutationReplica(ctx, config.Engine, config.Home); err != nil {
		return nil, err
	}
	life, cancel := context.WithCancel(context.Background())
	r := &EventualReceiver{config: config, home: eventualHome(config.Home), gate: make(chan struct{}, 1), life: life, cancel: cancel}
	if err := r.initSnapshots(); err != nil {
		cancel()
		return nil, err
	}
	r.gate <- struct{}{}
	return r, nil
}

func (r *EventualReceiver) HandleRPC(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
	if len(principal.Roles) != 1 || principal.Roles[0] != "meta" || principal.ID != r.config.SourcePrincipal || principal.NamespaceID != "" {
		return nil, cluster.Error(cluster.CodePermissionDenied, "pinned Meta replication identity required")
	}
	if method != "eventual.status" && method != "eventual.apply" && method != "eventual.snapshot.begin" && method != "eventual.snapshot.receipt" && method != "eventual.snapshot.chunk" && method != "eventual.snapshot.commit" {
		return nil, cluster.Error(cluster.CodeInvalidArgument, "unknown eventual replication method")
	}
	if r.life.Err() != nil {
		return nil, cluster.Error(cluster.CodeUnavailable, ErrEventualClosed.Error())
	}
	op, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.life, cancel)
	defer func() { stop(); cancel() }()
	select {
	case <-r.life.Done():
		return nil, cluster.Error(cluster.CodeUnavailable, ErrEventualClosed.Error())
	case <-op.Done():
		return nil, op.Err()
	case <-r.gate:
	}
	defer func() { r.gate <- struct{}{} }()
	if r.life.Err() != nil {
		return nil, cluster.Error(cluster.CodeUnavailable, ErrEventualClosed.Error())
	}
	if err := op.Err(); err != nil {
		return nil, err
	}
	if strings.HasPrefix(method, "eventual.snapshot.") {
		return r.handleSnapshot(op, method, raw)
	}
	if method == "eventual.apply" && r.upload != nil {
		return nil, cluster.Error(cluster.CodeUnavailable, "snapshot upload in progress")
	}
	if method == "eventual.status" {
		var home EventualHome
		if err := decodeEventualRequest(raw, &home); err != nil {
			return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
		}
		if home != r.home {
			return nil, cluster.Error(cluster.CodePermissionDenied, ErrEventualIdentity.Error())
		}
		// An earlier Apply may have committed before its Sync failed. Never
		// advertise that in-memory position until a durability barrier succeeds.
		if err := r.config.Engine.(meta.Syncer).Sync(op); err != nil {
			return nil, cluster.Error(cluster.CodeUnavailable, err.Error())
		}
		position, err := meta.ReadMutationPosition(op, r.config.Engine, r.home.Domain)
		if err != nil {
			return nil, cluster.Error(cluster.CodeUnavailable, err.Error())
		}
		if position.HomeIncarnation != r.home.HomeIncarnation || position.HomeEpoch != r.home.HomeEpoch {
			return nil, cluster.Error(cluster.CodeConflict, ErrEventualIdentity.Error())
		}
		return r.status(position.Sequence), nil
	}
	var event meta.MutationEvent
	if err := decodeEventualRequest(raw, &event); err != nil {
		return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
	}
	if (EventualHome{Domain: event.Domain, HomeIncarnation: event.HomeIncarnation, HomeEpoch: event.HomeEpoch}) != r.home {
		return nil, cluster.Error(cluster.CodePermissionDenied, ErrEventualIdentity.Error())
	}
	if err := event.Validate(); err != nil {
		return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
	}
	if err := meta.ApplyMutationEvent(op, r.config.Engine, event); err != nil {
		if errors.Is(err, meta.ErrMutationEvent) {
			return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
		}
		if errors.Is(err, meta.ErrHomeEpoch) || errors.Is(err, meta.ErrMutationEventOrder) || errors.Is(err, meta.ErrMutationEventConflict) {
			return nil, cluster.Error(cluster.CodeConflict, err.Error())
		}
		return nil, cluster.Error(cluster.CodeUnavailable, err.Error())
	}
	return EventualAck{EventualStatus: r.status(event.Sequence), EventID: event.ID, Hash: event.Hash}, nil
}

func (r *EventualReceiver) status(sequence uint64) EventualStatus {
	return EventualStatus{EventualHome: r.home, Version: EventualRPCVersion, ReplicaID: r.config.ReplicaID, Sequence: sequence}
}

func (r *EventualReceiver) Close() error {
	r.closeOnce.Do(func() {
		r.cancel()
		<-r.gate
		r.closeErr = errors.Join(r.clearUpload(), r.snapshotFailure)
		if r.snapshotDirectory != "" {
			r.closeErr = errors.Join(r.closeErr, os.Remove(r.snapshotDirectory))
		}
		r.gate <- struct{}{}
	})
	return r.closeErr
}

func decodeEventualRequest(raw json.RawMessage, value any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return errors.New("replication request must contain one JSON value")
	}
	return nil
}

type EventualSenderConfig struct {
	Outbox          *meta.Outbox
	Home            meta.HomeConfig
	ReplicaID       string
	Endpoint        string
	RPC             cluster.RPCClientConfig
	Timeout         time.Duration
	RetryInterval   time.Duration
	SnapshotTimeout time.Duration
	CaptureSnapshot func(context.Context) (*EventualSnapshot, error)
}

// EventualSender owns one peer's RPC connection and serializes delivery. It
// borrows Outbox and its engine. Construction starts no goroutines or network
// calls; callers explicitly run Run or CatchUp, then Close before the engine.
// At most one owned event and one RPC are in flight. Network work never runs
// inside a Home mutation or its local acknowledgement boundary.
type EventualSender struct {
	config    EventualSenderConfig
	home      EventualHome
	gate      chan struct{}
	life      context.Context
	cancel    context.CancelFunc
	rpc       *cluster.RPCClient
	transport *http.Transport
	closeOnce sync.Once
}

func NewEventualSender(config EventualSenderConfig) (*EventualSender, error) {
	if config.Outbox == nil || !validEventualID(config.ReplicaID) || !validEventualHome(config.Home) || config.RPC.ClusterID == "" || config.RPC.NodeID == "" || config.RPC.AccessKeyID == "" || len(config.RPC.SecretAccessKey) < 32 {
		return nil, ErrEventualIdentity
	}
	u, err := url.Parse(config.Endpoint)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https" && u.Scheme != "ws" && u.Scheme != "wss") {
		return nil, errors.New("eventual peer requires an http(s) or ws(s) base URL")
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/v1/control"
	config.Endpoint = u.String()
	if config.Timeout == 0 {
		config.Timeout = 10 * time.Second
	}
	if config.RetryInterval == 0 {
		config.RetryInterval = time.Second
	}
	if config.SnapshotTimeout == 0 {
		config.SnapshotTimeout = 10 * time.Minute
	}
	if config.Timeout <= 0 || config.RetryInterval <= 0 || config.SnapshotTimeout <= 0 {
		return nil, errors.New("eventual timeout and retry interval must be positive")
	}
	if config.RPC.HandshakeTimeout < 0 || config.RPC.WriteTimeout < 0 || config.RPC.PingInterval < 0 {
		return nil, errors.New("eventual RPC timeouts must not be negative")
	}
	config.RPC.MaxMessageBytes, config.RPC.MaxInflight, config.RPC.WriteQueue = EventualRPCMessageBytes, 1, 1
	life, cancel := context.WithCancel(context.Background())
	s := &EventualSender{config: config, home: eventualHome(config.Home), gate: make(chan struct{}, 1), life: life, cancel: cancel}
	if config.RPC.HTTPClient == nil {
		s.transport = http.DefaultTransport.(*http.Transport).Clone()
		s.transport.Proxy, s.transport.DisableCompression = nil, true
		s.config.RPC.HTTPClient = &http.Client{Transport: s.transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	s.gate <- struct{}{}
	return s, nil
}

// ReplicateOnce delivers one event or repairs a missing baseline. Exact pending
// snapshot receipts are reconciled before reading the old outbox cursor, since
// installed images intentionally contain no historical event deduplication keys.
func (s *EventualSender) ReplicateOnce(ctx context.Context) (bool, error) {
	if s.life.Err() != nil {
		return false, ErrEventualClosed
	}
	op, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(s.life, cancel)
	defer func() { stop(); cancel() }()
	select {
	case <-s.life.Done():
		return false, ErrEventualClosed
	case <-op.Done():
		return false, op.Err()
	case <-s.gate:
	}
	defer func() { s.gate <- struct{}{} }()
	if s.life.Err() != nil {
		return false, ErrEventualClosed
	}
	if err := op.Err(); err != nil {
		return false, err
	}
	cursor, err := s.config.Outbox.AckCursor(op, s.config.ReplicaID)
	if err != nil {
		return false, err
	}
	var status EventualStatus
	if err := s.call(op, "eventual.status", s.home, &status); err != nil {
		return false, err
	}
	if !s.matches(status) {
		s.reset()
		return false, ErrEventualIdentity
	}
	state, err := s.config.Outbox.State(op)
	if err != nil {
		return false, err
	}
	if status.Sequence > state.Head || cursor > state.Head {
		s.reset()
		return false, meta.ErrMutationEventConflict
	}
	pending, found, err := s.config.Outbox.PendingSnapshot(op, s.config.ReplicaID)
	if err != nil {
		return false, err
	}
	if found {
		confirmed, err := s.confirmSnapshot(op, pending)
		if err != nil {
			return false, err
		}
		if confirmed {
			return true, nil
		}
		return s.sendSnapshot(op)
	}
	if status.Sequence < cursor {
		return s.sendSnapshot(op)
	}
	events, err := s.config.Outbox.Read(op, cursor, 1)
	if errors.Is(err, meta.ErrMutationSnapshot) {
		return s.sendSnapshot(op)
	}
	if err != nil {
		return false, err
	}
	if len(events) == 0 {
		return false, nil
	}
	event := events[0]
	if (EventualHome{Domain: event.Domain, HomeIncarnation: event.HomeIncarnation, HomeEpoch: event.HomeEpoch}) != s.home {
		return false, ErrEventualIdentity
	}
	var ack EventualAck
	if err := s.call(op, "eventual.apply", event, &ack); err != nil {
		return false, err
	}
	if !s.matches(ack.EventualStatus) || ack.Sequence != event.Sequence || ack.EventID != event.ID || ack.Hash != event.Hash {
		s.reset()
		return false, ErrEventualAck
	}
	if err := s.config.Outbox.Ack(op, s.config.ReplicaID, event.Sequence, event.Hash); err != nil {
		return false, err
	}
	return true, nil
}

func (s *EventualSender) matches(status EventualStatus) bool {
	return status.Version == EventualRPCVersion && status.ReplicaID == s.config.ReplicaID && status.EventualHome == s.home
}

func (s *EventualSender) reset() {
	if s.rpc != nil {
		_ = s.rpc.Close()
		s.rpc = nil
	}
}

// CatchUp drains the currently available backlog, returning the first error.
// It does not wait for future Home mutations or retry an unavailable peer.
func (s *EventualSender) CatchUp(ctx context.Context) error {
	for {
		progress, err := s.ReplicateOnce(ctx)
		if err != nil || !progress {
			return err
		}
	}
}

// Run drains events and retries transient transport/storage failures until
// cancelled. Configuration, identity, ordering and acknowledgement failures
// stop the loop so the owner can explicitly repair the stream.
func (s *EventualSender) Run(ctx context.Context) error {
	for {
		progress, err := s.ReplicateOnce(ctx)
		if err != nil && permanentEventualError(err) {
			return err
		}
		if err == nil && progress {
			continue
		}
		timer := time.NewTimer(s.config.RetryInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-s.life.Done():
			timer.Stop()
			return ErrEventualClosed
		case <-timer.C:
		}
	}
}

func permanentEventualError(err error) bool {
	if errors.Is(err, ErrEventualIdentity) || errors.Is(err, ErrEventualAck) || errors.Is(err, ErrEventualClosed) || errors.Is(err, meta.ErrMutationSnapshot) || errors.Is(err, meta.ErrMutationEvent) || errors.Is(err, meta.ErrMutationEventOrder) || errors.Is(err, meta.ErrMutationEventConflict) || errors.Is(err, meta.ErrHomeEpoch) {
		return true
	}
	var rpcError *cluster.RPCError
	if errors.As(err, &rpcError) {
		switch rpcError.Code {
		case cluster.CodePermissionDenied, cluster.CodeUnauthenticated, cluster.CodeInvalidArgument, cluster.CodeConflict, cluster.CodeResourceExhausted:
			return true
		}
	}
	return false
}

func (s *EventualSender) Close() error {
	s.closeOnce.Do(func() {
		s.cancel()
		<-s.gate
		s.reset()
		if s.transport != nil {
			s.transport.CloseIdleConnections()
		}
		s.gate <- struct{}{}
	})
	return nil
}

var _ cluster.RPCHandler = (*EventualReceiver)(nil).HandleRPC
