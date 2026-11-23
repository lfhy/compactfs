package hashicorpraft

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/hashicorp/raft"
)

// callbackSnapshotStore validates durable HashiCorp snapshot files in addition
// to the FSM's in-memory Restore checks. It keeps the upstream file store as
// the sole publisher: only bytes with a valid envelope and matching raft
// index/term are written through to it.
type callbackSnapshotStore struct {
	delegate *raft.FileSnapshotStore
	fsm      *callbackFSM
}

func newCallbackSnapshotStore(delegate *raft.FileSnapshotStore, fsm *callbackFSM) *callbackSnapshotStore {
	return &callbackSnapshotStore{delegate: delegate, fsm: fsm}
}

func (s *callbackSnapshotStore) Create(version raft.SnapshotVersion, index, term uint64,
	configuration raft.Configuration, configurationIndex uint64,
	trans raft.Transport) (raft.SnapshotSink, error) {
	if configurationIndex == 0 {
		return nil, fmt.Errorf("%w: snapshot configuration index is zero", ErrConfiguration)
	}
	if err := validateConfigurationIdentity(configuration, s.fsm.identity); err != nil {
		return nil, fmt.Errorf("%w: reject snapshot configuration before publication", err)
	}
	sink, err := s.delegate.Create(version, index, term, configuration, configurationIndex, trans)
	if err != nil {
		return nil, err
	}
	return &validatingSink{sink: sink, fsm: s.fsm, index: index, term: term}, nil
}

func (s *callbackSnapshotStore) List() ([]*raft.SnapshotMeta, error) {
	return s.delegate.List()
}

func (s *callbackSnapshotStore) Open(id string) (*raft.SnapshotMeta, io.ReadCloser, error) {
	meta, reader, err := s.delegate.Open(id)
	if err != nil {
		return nil, nil, err
	}
	if meta.ConfigurationIndex == 0 {
		_ = reader.Close()
		return nil, nil, fmt.Errorf("%w: durable snapshot has no configuration index", ErrConfiguration)
	}
	if err := validateConfigurationIdentity(meta.Configuration, s.fsm.identity); err != nil {
		_ = reader.Close()
		return nil, nil, fmt.Errorf("%w: durable snapshot configuration", err)
	}
	limit := s.fsm.maxSnapshotBytes + int64(maxSnapshotHeaderBytes) + snapshotWriteSlack
	if meta.Size < 0 || meta.Size > limit {
		_ = reader.Close()
		return nil, nil, fmt.Errorf("%w: durable snapshot size %d", ErrSnapshotTooLarge, meta.Size)
	}
	raw, err := io.ReadAll(io.LimitReader(reader, limit+1))
	closeErr := reader.Close()
	if err != nil {
		return nil, nil, fmt.Errorf("%w: read durable snapshot: %v", ErrSnapshotIntegrity, err)
	}
	if closeErr != nil {
		return nil, nil, fmt.Errorf("%w: close durable snapshot: %v", ErrSnapshotIntegrity, closeErr)
	}
	if int64(len(raw)) > limit {
		return nil, nil, fmt.Errorf("%w: durable snapshot exceeds limit", ErrSnapshotTooLarge)
	}
	if meta.Size != int64(len(raw)) {
		return nil, nil, fmt.Errorf("%w: raft metadata size %d, file bytes %d",
			ErrSnapshotIntegrity, meta.Size, len(raw))
	}
	envelopeMeta, _, err := decodeSnapshot(bytes.NewReader(raw), s.fsm.maxSnapshotBytes)
	if err != nil {
		return nil, nil, err
	}
	if envelopeMeta.AppliedIndex != meta.Index || envelopeMeta.AppliedTerm != meta.Term {
		return nil, nil, fmt.Errorf("%w: raft meta index/term %d/%d, envelope %d/%d",
			ErrSnapshotRegression, meta.Index, meta.Term,
			envelopeMeta.AppliedIndex, envelopeMeta.AppliedTerm)
	}
	if err := s.fsm.validateSnapshot(envelopeMeta); err != nil {
		return nil, nil, err
	}
	return meta, io.NopCloser(bytes.NewReader(raw)), nil
}

type validatingSink struct {
	sink       raft.SnapshotSink
	fsm        *callbackFSM
	index      uint64
	term       uint64
	buf        bytes.Buffer
	closed     bool
	rawCapture bool
}

func (s *validatingSink) Write(p []byte) (int, error) {
	if s.closed {
		return 0, errors.New("hashicorpraft: snapshot sink is closed")
	}
	if int64(s.buf.Len())+int64(len(p)) > s.fsm.maxSnapshotBytes+int64(maxSnapshotHeaderBytes)+snapshotWriteSlack {
		return 0, fmt.Errorf("%w: snapshot write exceeds limit", ErrSnapshotTooLarge)
	}
	return s.buf.Write(p)
}

func (s *validatingSink) writeCapturedPayload(p []byte) (int, error) {
	if s.rawCapture {
		return 0, errors.New("hashicorpraft: duplicate captured snapshot payload")
	}
	if s.buf.Len() != 0 {
		return 0, errors.New("hashicorpraft: captured payload must be the only write")
	}
	s.rawCapture = true
	return s.Write(p)
}

func (s *validatingSink) ID() string { return s.sink.ID() }

func (s *validatingSink) Cancel() error {
	if s.closed {
		return nil
	}
	s.closed = true
	return s.sink.Cancel()
}

func (s *validatingSink) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	limit := s.fsm.maxSnapshotBytes
	if !s.rawCapture {
		limit += int64(maxSnapshotHeaderBytes) + snapshotWriteSlack
	}
	if int64(s.buf.Len()) > limit {
		_ = s.sink.Cancel()
		return fmt.Errorf("%w: payload %d > %d", ErrSnapshotTooLarge, s.buf.Len(), limit)
	}
	if s.index == 0 || s.term == 0 {
		_ = s.sink.Cancel()
		return fmt.Errorf("%w: raft snapshot index/term %d/%d",
			ErrSnapshotRegression, s.index, s.term)
	}
	encoded := s.buf.Bytes()
	if s.rawCapture {
		var err error
		meta := SnapshotMeta{
			Engine:              EngineName,
			FormatVersion:       FormatVersion,
			ClusterID:           s.fsm.identity.ClusterID,
			NodeID:              s.fsm.identity.NodeID,
			PeerNodeID:          s.fsm.identity.PeerNodeID,
			Incarnation:         s.fsm.identity.Incarnation,
			Epoch:               s.fsm.identity.Epoch,
			GroupID:             s.fsm.identity.GroupID,
			Generation:          s.fsm.identity.Generation,
			ConfigurationSHA256: s.fsm.identity.ConfigurationSHA256,
			AppliedIndex:        s.index,
			AppliedTerm:         s.term,
			CapturedUnix:        time.Now().Unix(),
		}
		if err := s.fsm.validateSnapshot(meta); err != nil {
			_ = s.sink.Cancel()
			return err
		}
		encoded, err = encodeSnapshot(meta, encoded)
		if err != nil {
			_ = s.sink.Cancel()
			return err
		}
	} else {
		meta, _, err := decodeSnapshot(bytes.NewReader(encoded), s.fsm.maxSnapshotBytes)
		if err != nil {
			_ = s.sink.Cancel()
			return err
		}
		if meta.AppliedIndex != s.index || meta.AppliedTerm != s.term {
			_ = s.sink.Cancel()
			return fmt.Errorf("%w: raft snapshot index/term %d/%d, envelope %d/%d",
				ErrSnapshotRegression, s.index, s.term, meta.AppliedIndex, meta.AppliedTerm)
		}
		if err := s.fsm.validateSnapshot(meta); err != nil {
			_ = s.sink.Cancel()
			return err
		}
	}
	if _, err := s.sink.Write(encoded); err != nil {
		_ = s.sink.Cancel()
		return err
	}
	return s.sink.Close()
}
