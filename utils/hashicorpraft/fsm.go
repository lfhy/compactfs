package hashicorpraft

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"github.com/hashicorp/raft"
)

const (
	snapshotPayloadVersion       uint32 = 2
	legacySnapshotPayloadVersion uint32 = 1
	maxSnapshotHeaderBytes       int    = 64 << 10
	// snapshotWriteSlack permits the fixed prefix, JSON header, and small
	// encoding overhead above MaxSnapshotBytes while keeping writes bounded.
	snapshotWriteSlack int64 = 4096
)

var (
	// ErrSnapshotIdentity means a snapshot has an unknown engine, format, or
	// payload version; a different cluster; or no producer node identifier.
	// Remote producer node IDs are provenance and may differ from the receiver.
	ErrSnapshotIdentity = errors.New("hashicorpraft: snapshot identity mismatch")

	// ErrSnapshotIntegrity means the snapshot is truncated, has trailing data,
	// fails its declared length/checksum, or has an invalid envelope.
	ErrSnapshotIntegrity = errors.New("hashicorpraft: snapshot integrity failure")

	// ErrSnapshotRegression means the snapshot's explicit applied frontier
	// does not match raft metadata or is older than an already accepted image.
	ErrSnapshotRegression = errors.New("hashicorpraft: snapshot regression")

	// ErrSnapshotTooLarge means the configured bounded snapshot size was
	// exceeded.
	ErrSnapshotTooLarge = errors.New("hashicorpraft: snapshot exceeds size limit")
)

// SnapshotMeta is explicit metadata carried inside every adapter snapshot.
// NodeID identifies the producer and may differ from the receiver when a
// follower installs a snapshot. PeerNodeID belongs to that producer: an
// explicitly configured producer map binds the pair, otherwise the legacy
// shared PeerNodeID must match the receiver. All group/configuration fields
// must match exactly. These provenance fields are not a signature; transport
// authentication belongs to SecureTransport. The payload itself is opaque.
type SnapshotMeta struct {
	Engine              string
	FormatVersion       uint32
	ClusterID           string
	NodeID              string
	PeerNodeID          string
	Incarnation         string
	Epoch               uint64
	GroupID             string
	Generation          uint64
	ConfigurationSHA256 string
	AppliedIndex        uint64
	AppliedTerm         uint64
	CapturedUnix        int64
}

type snapshotEnvelope struct {
	Engine              string `json:"engine"`
	FormatVersion       uint32 `json:"format_version"`
	PayloadVersion      uint32 `json:"payload_version"`
	ClusterID           string `json:"cluster_id"`
	NodeID              string `json:"node_id"`
	PeerNodeID          string `json:"peer_node_id"`
	Incarnation         string `json:"incarnation"`
	Epoch               uint64 `json:"epoch"`
	GroupID             string `json:"group_id"`
	Generation          uint64 `json:"generation"`
	ConfigurationSHA256 string `json:"configuration_sha256"`
	AppliedIndex        uint64 `json:"applied_index"`
	AppliedTerm         uint64 `json:"applied_term"`
	CapturedUnix        int64  `json:"captured_unix"`
	PayloadLength       uint64 `json:"payload_length"`
	PayloadSHA256       string `json:"payload_sha256"`
}

type callbackFSM struct {
	identity            Identity
	hooks               Hooks
	ctx                 context.Context
	maxSnapshotBytes    int64
	snapshotPeerMu      sync.RWMutex
	snapshotPeerNodeIDs map[string]string
	// membership is the exact operator-staged plan whose history authorizes
	// every durable Raft configuration. A live plan-widened cluster legitimately
	// owns configurations larger than the immutable bootstrap identity digest;
	// snapshot publication/install must validate against the plan instead of
	// demanding the bootstrap digest. It is updated atomically because plans can
	// be installed on a running node.
	membership atomic.Pointer[MembershipPlan]

	mu             sync.Mutex
	restoredMax    uint64
	completedIndex uint64
	completedTerm  uint64
	poisonErr      error
}

type applyResult struct {
	value any
	err   error
	index uint64
	term  uint64
}

func newCallbackFSM(identity Identity, hooks Hooks, ctx context.Context, maxSnapshotBytes int64) *callbackFSM {
	return &callbackFSM{
		identity:         identity,
		hooks:            hooks,
		ctx:              ctx,
		maxSnapshotBytes: maxSnapshotBytes,
	}
}

func (f *callbackFSM) Apply(log *raft.Log) any {
	if log == nil {
		return applyResult{err: errors.New("hashicorpraft: nil raft log")}
	}
	if err := f.poisonError(); err != nil {
		return applyResult{err: fmt.Errorf("%w: apply rejected: %w", ErrFSMPoisoned, err), index: log.Index, term: log.Term}
	}
	value := f.hooks.Apply(f.ctx, log)
	result := applyResult{value: value, index: log.Index, term: log.Term}
	if err, ok := value.(error); ok && err != nil {
		result.err = err
		return result
	}
	f.mu.Lock()
	if log.Index >= f.completedIndex {
		f.completedIndex, f.completedTerm = log.Index, log.Term
	}
	f.mu.Unlock()
	return result
}

func (f *callbackFSM) Snapshot() (raft.FSMSnapshot, error) {
	if err := f.poisonError(); err != nil {
		return nil, fmt.Errorf("%w: snapshot rejected: %w", ErrFSMPoisoned, err)
	}
	f.mu.Lock()
	index, term := f.completedIndex, f.completedTerm
	f.mu.Unlock()
	ctx, revoke := capturePositionContext(f.ctx, index, term)
	defer revoke()
	payload, err := f.hooks.Capture(ctx)
	revoke()
	if err != nil {
		return nil, err
	}
	if int64(len(payload)) > f.maxSnapshotBytes {
		return nil, fmt.Errorf("%w: payload %d > %d", ErrSnapshotTooLarge, len(payload), f.maxSnapshotBytes)
	}
	return &callbackSnapshot{payload: append([]byte(nil), payload...)}, nil
}

func (f *callbackFSM) Restore(reader io.ReadCloser) error {
	defer func() { _ = reader.Close() }()
	if err := f.poisonError(); err != nil {
		return fmt.Errorf("%w: restore rejected: %w", ErrFSMPoisoned, err)
	}
	meta, payload, err := decodeSnapshot(reader, f.maxSnapshotBytes)
	if err != nil {
		return err
	}
	if err := f.validateSnapshot(meta); err != nil {
		return err
	}
	f.mu.Lock()
	if meta.AppliedIndex < f.restoredMax {
		restoredMax := f.restoredMax
		f.mu.Unlock()
		return fmt.Errorf("%w: image index %d < restored high water %d",
			ErrSnapshotRegression, meta.AppliedIndex, restoredMax)
	}
	f.mu.Unlock()
	if err := f.hooks.Restore(f.ctx, meta, payload); err != nil {
		// Decode, envelope, and regression failures occur before the callback
		// and leave application state untouched, so an older snapshot may
		// still be tried. A callback error can leave a partially replaced
		// application image, so the FSM can no longer be trusted.
		f.poison(err)
		return fmt.Errorf("%w: %w", ErrFSMPoisoned, err)
	}
	f.mu.Lock()
	if meta.AppliedIndex > f.restoredMax {
		f.restoredMax = meta.AppliedIndex
	}
	f.completedIndex, f.completedTerm = meta.AppliedIndex, meta.AppliedTerm
	f.mu.Unlock()
	return nil
}

func (f *callbackFSM) poisonError() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.poisonErr
}

// poison is called only after a Restore callback may have changed state.
func (f *callbackFSM) poison(err error) {
	if err == nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.poisonErr == nil {
		f.poisonErr = err
	}
}

func (f *callbackFSM) setSnapshotPeerNodeIDs(peers map[string]string) {
	var copyMap map[string]string
	if peers != nil {
		copyMap = make(map[string]string, len(peers))
		for node, peer := range peers {
			copyMap[node] = peer
		}
	}
	f.snapshotPeerMu.Lock()
	f.snapshotPeerNodeIDs = copyMap
	f.snapshotPeerMu.Unlock()
}

// setMembershipPlan binds the exact staged plan that authorizes configurations
// beyond the static bootstrap set. The plan is copied so later caller mutation
// cannot change the set a snapshot was validated against.
func (f *callbackFSM) setMembershipPlan(plan *MembershipPlan) {
	if plan == nil {
		f.membership.Store(nil)
		return
	}
	copyPlan := plan.clone()
	f.membership.Store(&copyPlan)
}

func (f *callbackFSM) membershipPlan() *MembershipPlan {
	plan := f.membership.Load()
	if plan == nil {
		return nil
	}
	copyPlan := plan.clone()
	return &copyPlan
}

func (f *callbackFSM) validateSnapshot(meta SnapshotMeta) error {
	if meta.Engine != EngineName || meta.FormatVersion != FormatVersion {
		return fmt.Errorf("%w: engine=%q format=%d", ErrSnapshotIdentity,
			meta.Engine, meta.FormatVersion)
	}
	expectedPeer := f.identity.PeerNodeID
	f.snapshotPeerMu.RLock()
	peerBindings := f.snapshotPeerNodeIDs
	f.snapshotPeerMu.RUnlock()
	if peerBindings != nil {
		var known bool
		expectedPeer, known = peerBindings[meta.NodeID]
		if !known || expectedPeer == "" {
			return fmt.Errorf("%w: snapshot producer %q is not a bound static member", ErrSnapshotIdentity, meta.NodeID)
		}
	}
	if meta.PeerNodeID != expectedPeer {
		return fmt.Errorf("%w: snapshot producer %q peer %q differs from bound peer %q", ErrSnapshotIdentity, meta.NodeID, meta.PeerNodeID, expectedPeer)
	}
	if meta.ClusterID != f.identity.ClusterID ||
		meta.Incarnation != f.identity.Incarnation || meta.Epoch != f.identity.Epoch ||
		meta.GroupID != f.identity.GroupID || meta.Generation != f.identity.Generation ||
		!sameDigest(meta.ConfigurationSHA256, f.identity.ConfigurationSHA256) {
		return fmt.Errorf("%w: snapshot static identity group=%q generation=%d cluster=%q peer=%q incarnation=%q epoch=%d config=%q does not match local group=%q generation=%d cluster=%q peer=%q incarnation=%q epoch=%d config=%q",
			ErrSnapshotIdentity,
			meta.GroupID, meta.Generation, meta.ClusterID, meta.PeerNodeID,
			meta.Incarnation, meta.Epoch, meta.ConfigurationSHA256,
			f.identity.GroupID, f.identity.Generation, f.identity.ClusterID, f.identity.PeerNodeID,
			f.identity.Incarnation, f.identity.Epoch, f.identity.ConfigurationSHA256)
	}
	if meta.NodeID == "" {
		return fmt.Errorf("%w: snapshot has no producer node id", ErrSnapshotIdentity)
	}
	if meta.AppliedIndex == 0 || meta.AppliedTerm == 0 {
		return fmt.Errorf("%w: missing applied index/term", ErrSnapshotIntegrity)
	}
	return nil
}

type callbackSnapshot struct {
	payload []byte
}

func (s *callbackSnapshot) Persist(sink raft.SnapshotSink) error {
	captureSink, ok := sink.(interface {
		writeCapturedPayload([]byte) (int, error)
	})
	if !ok {
		_ = sink.Cancel()
		return errors.New("hashicorpraft: snapshot sink cannot receive captured payload")
	}
	if _, err := captureSink.writeCapturedPayload(s.payload); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *callbackSnapshot) Release() {
	s.payload = nil
}

func encodeSnapshot(meta SnapshotMeta, payload []byte) ([]byte, error) {
	sum := sha256.Sum256(payload)
	envelope := snapshotEnvelope{
		Engine:              meta.Engine,
		FormatVersion:       meta.FormatVersion,
		PayloadVersion:      snapshotPayloadVersion,
		ClusterID:           meta.ClusterID,
		NodeID:              meta.NodeID,
		PeerNodeID:          meta.PeerNodeID,
		Incarnation:         meta.Incarnation,
		Epoch:               meta.Epoch,
		GroupID:             meta.GroupID,
		Generation:          meta.Generation,
		ConfigurationSHA256: meta.ConfigurationSHA256,
		AppliedIndex:        meta.AppliedIndex,
		AppliedTerm:         meta.AppliedTerm,
		CapturedUnix:        meta.CapturedUnix,
		PayloadLength:       uint64(len(payload)),
		PayloadSHA256:       hex.EncodeToString(sum[:]),
	}
	header, err := json.Marshal(envelope)
	if err != nil {
		return nil, fmt.Errorf("%w: encode envelope: %v", ErrSnapshotIntegrity, err)
	}
	if len(header) > maxSnapshotHeaderBytes {
		return nil, fmt.Errorf("%w: envelope header %d > %d", ErrSnapshotTooLarge, len(header), maxSnapshotHeaderBytes)
	}
	out := make([]byte, 8+len(header)+len(payload))
	binary.BigEndian.PutUint64(out[:8], uint64(len(header)))
	copy(out[8:], header)
	copy(out[8+len(header):], payload)
	return out, nil
}

func decodeSnapshot(reader io.Reader, maxPayload int64) (SnapshotMeta, []byte, error) {
	var zero SnapshotMeta
	if maxPayload < 0 {
		return zero, nil, fmt.Errorf("%w: negative payload limit", ErrSnapshotTooLarge)
	}
	var prefix [8]byte
	if _, err := io.ReadFull(reader, prefix[:]); err != nil {
		return zero, nil, fmt.Errorf("%w: read header length: %v", ErrSnapshotIntegrity, err)
	}
	headerLength := binary.BigEndian.Uint64(prefix[:])
	if headerLength == 0 || headerLength > uint64(maxSnapshotHeaderBytes) {
		return zero, nil, fmt.Errorf("%w: invalid header length %d", ErrSnapshotIntegrity, headerLength)
	}
	header := make([]byte, int(headerLength))
	if _, err := io.ReadFull(reader, header); err != nil {
		return zero, nil, fmt.Errorf("%w: read header: %v", ErrSnapshotIntegrity, err)
	}
	var envelope snapshotEnvelope
	decoder := json.NewDecoder(bytes.NewReader(header))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&envelope); err != nil {
		return zero, nil, fmt.Errorf("%w: decode header: %v", ErrSnapshotIntegrity, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("multiple JSON values")
		}
		return zero, nil, fmt.Errorf("%w: trailing header data: %v", ErrSnapshotIntegrity, err)
	}
	if envelope.PayloadVersion == legacySnapshotPayloadVersion {
		return zero, nil, fmt.Errorf("%w: legacy payload version 1 does not bind group/configuration identity", ErrSnapshotIdentity)
	}
	if envelope.PayloadVersion != snapshotPayloadVersion {
		return zero, nil, fmt.Errorf("%w: payload version %d", ErrSnapshotIdentity, envelope.PayloadVersion)
	}
	if envelope.PayloadLength > uint64(maxPayload) {
		return zero, nil, fmt.Errorf("%w: payload %d > %d", ErrSnapshotTooLarge, envelope.PayloadLength, maxPayload)
	}
	if envelope.PayloadLength > uint64(^uint(0)>>1) {
		return zero, nil, fmt.Errorf("%w: payload length does not fit address space", ErrSnapshotTooLarge)
	}
	payload := make([]byte, int(envelope.PayloadLength))
	if _, err := io.ReadFull(reader, payload); err != nil {
		return zero, nil, fmt.Errorf("%w: read payload: %v", ErrSnapshotIntegrity, err)
	}
	var extra [1]byte
	if n, err := reader.Read(extra[:]); n != 0 || (err != nil && !errors.Is(err, io.EOF)) {
		return zero, nil, fmt.Errorf("%w: trailing payload data", ErrSnapshotIntegrity)
	}
	sum := sha256.Sum256(payload)
	if envelope.PayloadSHA256 != hex.EncodeToString(sum[:]) {
		return zero, nil, fmt.Errorf("%w: payload checksum", ErrSnapshotIntegrity)
	}
	meta := SnapshotMeta{
		Engine:              envelope.Engine,
		FormatVersion:       envelope.FormatVersion,
		ClusterID:           envelope.ClusterID,
		NodeID:              envelope.NodeID,
		PeerNodeID:          envelope.PeerNodeID,
		Incarnation:         envelope.Incarnation,
		Epoch:               envelope.Epoch,
		GroupID:             envelope.GroupID,
		Generation:          envelope.Generation,
		ConfigurationSHA256: envelope.ConfigurationSHA256,
		AppliedIndex:        envelope.AppliedIndex,
		AppliedTerm:         envelope.AppliedTerm,
		CapturedUnix:        envelope.CapturedUnix,
	}
	return meta, payload, nil
}
