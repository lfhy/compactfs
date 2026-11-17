package replica

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/meta"
)

// EventualSnapshot owns one complete immutable stream. The sender closes Reader
// on every exit; Close must unblock Read. Capture must release namespace/Home
// locks before returning it, and its callback must honor cancellation.
type EventualSnapshot struct {
	Info   meta.MutationSnapshotInfo
	Reader io.ReadCloser
}

// EventualSnapshotReceiverConfig enables bounded online installation into the
// same stable ReplicaStore passed as Engine. Directory owns no preexisting files;
// each receiver creates and removes its own private upload directory underneath.
type EventualSnapshotReceiverConfig struct {
	Store     *ReplicaStore
	Directory string
	MaxBytes  uint64
}

const EventualSnapshotChunkBytes = 1 << 20

type EventualSnapshotAck struct {
	EventualStatus
	Info meta.MutationSnapshotInfo `json:"info"`
}

type eventualSnapshotRequest struct {
	EventualHome
	Info meta.MutationSnapshotInfo `json:"info"`
}

type eventualSnapshotReady struct {
	EventualSnapshotAck
	Token     string `json:"token,omitempty"`
	Installed bool   `json:"installed"`
}

type eventualSnapshotPart struct {
	EventualHome
	Token  string `json:"token"`
	Offset uint64 `json:"offset"`
	Data   []byte `json:"data,omitempty"`
}

type eventualSnapshotOffset struct {
	EventualHome
	ReplicaID string `json:"replica_id"`
	Token     string `json:"token"`
	Offset    uint64 `json:"offset"`
}

type eventualSnapshotUpload struct {
	info   meta.MutationSnapshotInfo
	token  string
	file   *os.File
	offset uint64
}

func (r *EventualReceiver) initSnapshots() error {
	cfg := r.config.Snapshot
	if cfg == nil {
		return nil
	}
	if cfg.Store == nil || r.config.Engine != cfg.Store || cfg.Directory == "" {
		return errors.New("snapshot receiver requires its own stable ReplicaStore and spool directory")
	}
	copyConfig := *cfg
	if copyConfig.MaxBytes == 0 {
		copyConfig.MaxBytes = 1 << 30
	}
	if copyConfig.MaxBytes > 1<<40 {
		return errors.New("snapshot spool limit exceeds 1 TiB")
	}
	r.config.Snapshot = &copyConfig
	var err error
	r.snapshotDirectory, err = os.MkdirTemp(filepath.Clean(cfg.Directory), ".cpfs-replica-upload-")
	return err
}

// Called only while holding receiver.gate, including during Close.
func (r *EventualReceiver) clearUpload() error {
	if r.upload == nil {
		return nil
	}
	upload := r.upload
	r.upload = nil
	err := errors.Join(upload.file.Close(), os.Remove(upload.file.Name()))
	if err != nil {
		r.snapshotFailure = errors.Join(r.snapshotFailure, err)
	}
	return err
}

func (r *EventualReceiver) snapshotReceipt(ctx context.Context, info meta.MutationSnapshotInfo) (EventualSnapshotAck, bool, error) {
	if err := r.config.Engine.(meta.Syncer).Sync(ctx); err != nil {
		return EventualSnapshotAck{}, false, err
	}
	receipt, found, err := meta.ReadMutationSnapshotReceipt(ctx, r.config.Engine, r.home.Domain)
	if err != nil || !found || receipt != info {
		return EventualSnapshotAck{}, false, err
	}
	position, err := meta.ReadMutationPosition(ctx, r.config.Engine, r.home.Domain)
	if err != nil {
		return EventualSnapshotAck{}, false, err
	}
	if position.HomeIncarnation != r.home.HomeIncarnation || position.HomeEpoch != r.home.HomeEpoch || position.Sequence < info.Sequence {
		return EventualSnapshotAck{}, false, ErrEventualIdentity
	}
	return EventualSnapshotAck{EventualStatus: r.status(position.Sequence), Info: receipt}, true, nil
}

func (r *EventualReceiver) handleSnapshot(ctx context.Context, method string, raw json.RawMessage) (any, error) {
	if r.config.Snapshot == nil {
		return nil, cluster.Error(cluster.CodeUnavailable, "online snapshot installation disabled")
	}
	if method == "eventual.snapshot.begin" || method == "eventual.snapshot.receipt" {
		var request eventualSnapshotRequest
		if err := decodeEventualRequest(raw, &request); err != nil {
			return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
		}
		if request.EventualHome != r.home || (EventualHome{Domain: request.Info.Domain, HomeIncarnation: request.Info.HomeIncarnation, HomeEpoch: request.Info.HomeEpoch}) != r.home {
			return nil, cluster.Error(cluster.CodePermissionDenied, ErrEventualIdentity.Error())
		}
		if err := request.Info.Validate(); err != nil {
			return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
		}
		ack, installed, err := r.snapshotReceipt(ctx, request.Info)
		if err != nil {
			return nil, cluster.Error(cluster.CodeUnavailable, err.Error())
		}
		if method == "eventual.snapshot.receipt" {
			if !installed {
				return nil, cluster.Error(cluster.CodeNotFound, "exact durable snapshot receipt absent")
			}
			return ack, nil
		}
		if installed {
			if err := r.clearUpload(); err != nil {
				return nil, cluster.Error(cluster.CodeUnavailable, err.Error())
			}
			return eventualSnapshotReady{EventualSnapshotAck: ack, Installed: true}, nil
		}
		if r.snapshotFailure != nil {
			return nil, cluster.Error(cluster.CodeUnavailable, r.snapshotFailure.Error())
		}
		if request.Info.Bytes > r.config.Snapshot.MaxBytes {
			return nil, cluster.Error(cluster.CodeResourceExhausted, "snapshot exceeds spool limit")
		}
		position, err := meta.ReadMutationPosition(ctx, r.config.Engine, r.home.Domain)
		if err != nil {
			return nil, cluster.Error(cluster.CodeUnavailable, err.Error())
		}
		if position.Sequence > request.Info.Sequence {
			return nil, cluster.Error(cluster.CodeConflict, "snapshot would regress replica")
		}
		if err := r.clearUpload(); err != nil {
			return nil, cluster.Error(cluster.CodeUnavailable, err.Error())
		}
		file, err := os.CreateTemp(r.snapshotDirectory, "upload-")
		if err != nil {
			return nil, cluster.Error(cluster.CodeUnavailable, err.Error())
		}
		var nonce [16]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			_ = file.Close()
			_ = os.Remove(file.Name())
			return nil, cluster.Error(cluster.CodeUnavailable, err.Error())
		}
		r.upload = &eventualSnapshotUpload{info: request.Info, token: hex.EncodeToString(nonce[:]), file: file}
		return eventualSnapshotReady{EventualSnapshotAck: EventualSnapshotAck{EventualStatus: r.status(position.Sequence), Info: request.Info}, Token: r.upload.token}, nil
	}
	var part eventualSnapshotPart
	if err := decodeEventualRequest(raw, &part); err != nil {
		return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
	}
	if part.EventualHome != r.home {
		return nil, cluster.Error(cluster.CodePermissionDenied, ErrEventualIdentity.Error())
	}
	if r.upload == nil || part.Token != r.upload.token {
		return nil, cluster.Error(cluster.CodeNotFound, "snapshot upload absent")
	}
	upload := r.upload
	if part.Offset != upload.offset {
		return nil, cluster.Error(cluster.CodeConflict, "snapshot offset mismatch")
	}
	if method == "eventual.snapshot.chunk" {
		if len(part.Data) == 0 || len(part.Data) > EventualSnapshotChunkBytes || uint64(len(part.Data)) > upload.info.Bytes-upload.offset {
			return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid snapshot chunk size")
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n, err := upload.file.Write(part.Data)
		if err == nil && n != len(part.Data) {
			err = io.ErrShortWrite
		}
		if err != nil {
			_ = r.clearUpload()
			return nil, cluster.Error(cluster.CodeUnavailable, err.Error())
		}
		upload.offset += uint64(n)
		return eventualSnapshotOffset{EventualHome: r.home, ReplicaID: r.config.ReplicaID, Token: upload.token, Offset: upload.offset}, nil
	}
	if len(part.Data) != 0 || upload.offset != upload.info.Bytes {
		return nil, cluster.Error(cluster.CodeInvalidArgument, "incomplete snapshot commit")
	}
	// The private spool is not a published baseline. Only Store.Install's complete
	// checksum/validation, durable exchange and reopen authorize the receipt ACK.
	defer r.clearUpload()
	if err := upload.file.Sync(); err != nil {
		return nil, cluster.Error(cluster.CodeUnavailable, err.Error())
	}
	if _, err := upload.file.Seek(0, io.SeekStart); err != nil {
		return nil, cluster.Error(cluster.CodeUnavailable, err.Error())
	}
	result, err := r.config.Snapshot.Store.Install(ctx, upload.file, upload.info)
	if err != nil {
		return nil, cluster.Error(cluster.CodeUnavailable, err.Error())
	}
	if !result.Durable || !result.Ready {
		return nil, cluster.Error(cluster.CodeUnavailable, "snapshot install not ready and durable")
	}
	ack, installed, err := r.snapshotReceipt(ctx, upload.info)
	if err != nil {
		return nil, cluster.Error(cluster.CodeUnavailable, err.Error())
	}
	if !installed {
		return nil, cluster.Error(cluster.CodeConflict, "installed receipt mismatch")
	}
	return ack, nil
}

func (s *EventualSender) call(ctx context.Context, method string, request, reply any) error {
	return s.callWithTimeout(ctx, s.config.Timeout, method, request, reply)
}

func (s *EventualSender) callWithTimeout(ctx context.Context, timeout time.Duration, method string, request, reply any) error {
	call, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if s.rpc == nil {
		var err error
		s.rpc, err = cluster.DialRPC(call, s.config.Endpoint, s.config.RPC)
		if err != nil {
			return err
		}
	}
	if err := s.rpc.Call(call, method, request, reply); err != nil {
		// A closed client's Call can return a typed unavailable RPCError too.
		// Recreate it on the next attempt, including idle-peer restart recovery.
		s.reset()
		return err
	}
	return nil
}

func (s *EventualSender) validSnapshotAck(ack EventualSnapshotAck, info meta.MutationSnapshotInfo) bool {
	return s.matches(ack.EventualStatus) && ack.Info == info && ack.Sequence >= info.Sequence
}

func (s *EventualSender) ackSnapshot(ctx context.Context, ack EventualSnapshotAck, info meta.MutationSnapshotInfo) error {
	if !s.validSnapshotAck(ack, info) {
		s.reset()
		return ErrEventualAck
	}
	state, err := s.config.Outbox.State(ctx)
	if err != nil {
		return err
	}
	if ack.Sequence > state.Head {
		s.reset()
		return ErrEventualAck
	}
	return s.config.Outbox.AckSnapshot(ctx, s.config.ReplicaID, info)
}

func (s *EventualSender) confirmSnapshot(ctx context.Context, info meta.MutationSnapshotInfo) (bool, error) {
	var ack EventualSnapshotAck
	err := s.call(ctx, "eventual.snapshot.receipt", eventualSnapshotRequest{EventualHome: s.home, Info: info}, &ack)
	if err != nil {
		var remote *cluster.RPCError
		if errors.As(err, &remote) && remote.Code == cluster.CodeNotFound {
			return false, nil
		}
		return false, err
	}
	if err := s.ackSnapshot(ctx, ack, info); err != nil {
		return false, err
	}
	return true, nil
}

func (s *EventualSender) sendSnapshot(ctx context.Context) (bool, error) {
	if s.config.CaptureSnapshot == nil {
		return false, meta.ErrMutationSnapshot
	}
	ctx, cancel := context.WithTimeout(ctx, s.config.SnapshotTimeout)
	defer cancel()
	capture, err := s.config.CaptureSnapshot(ctx)
	if err != nil {
		if capture != nil && capture.Reader != nil {
			_ = capture.Reader.Close()
		}
		return false, err
	}
	if capture == nil || capture.Reader == nil {
		return false, fmt.Errorf("%w: capture returned no stream", meta.ErrMutationSnapshot)
	}
	reader := &eventualSnapshotReader{ReadCloser: capture.Reader}
	// Closing an owned reader is the cancellation mechanism for a blocked Read.
	// Close is once-only even if cancellation races normal cleanup.
	stopRead := context.AfterFunc(ctx, func() { _ = reader.Close() })
	defer func() { stopRead(); _ = reader.Close() }()
	info := capture.Info
	if info.Validate() != nil || (EventualHome{Domain: info.Domain, HomeIncarnation: info.HomeIncarnation, HomeEpoch: info.HomeEpoch}) != s.home {
		return false, ErrEventualIdentity
	}
	if err := s.config.Outbox.IssueSnapshot(ctx, s.config.ReplicaID, info); err != nil {
		return false, err
	}
	var ready eventualSnapshotReady
	if err := s.call(ctx, "eventual.snapshot.begin", eventualSnapshotRequest{EventualHome: s.home, Info: info}, &ready); err != nil {
		return false, err
	}
	if !s.matches(ready.EventualStatus) || ready.Info != info {
		return false, ErrEventualAck
	}
	if ready.Installed {
		if !s.validSnapshotAck(ready.EventualSnapshotAck, info) || ready.Token != "" {
			return false, ErrEventualAck
		}
		if err := s.ackSnapshot(ctx, ready.EventualSnapshotAck, info); err != nil {
			return false, err
		}
		return true, nil
	}
	if ready.Sequence > info.Sequence || len(ready.Token) != 32 {
		return false, ErrEventualAck
	}
	var offset uint64
	buffer := make([]byte, EventualSnapshotChunkBytes)
	for offset < info.Bytes {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		length := min(uint64(len(buffer)), info.Bytes-offset)
		n, err := io.ReadFull(reader, buffer[:int(length)])
		if err != nil {
			return false, err
		}
		part := eventualSnapshotPart{EventualHome: s.home, Token: ready.Token, Offset: offset, Data: buffer[:n]}
		var reply eventualSnapshotOffset
		if err := s.call(ctx, "eventual.snapshot.chunk", part, &reply); err != nil {
			return false, err
		}
		offset += uint64(n)
		if reply.EventualHome != s.home || reply.ReplicaID != s.config.ReplicaID || reply.Token != ready.Token || reply.Offset != offset {
			return false, ErrEventualAck
		}
	}
	var extra [1]byte
	if n, err := reader.Read(extra[:]); n != 0 || !errors.Is(err, io.EOF) {
		return false, errors.New("snapshot stream exceeds declared size or lacks EOF")
	}
	var ack EventualSnapshotAck
	if err := s.callWithTimeout(ctx, s.config.SnapshotTimeout, "eventual.snapshot.commit", eventualSnapshotPart{EventualHome: s.home, Token: ready.Token, Offset: offset}, &ack); err != nil {
		return false, err
	}
	if err := s.ackSnapshot(ctx, ack, info); err != nil {
		return false, err
	}
	return true, nil
}

// ReadCloser.Close must unblock Read. sync.Once also joins a concurrent Close,
// so a lease is fully released before sendSnapshot returns to its owner.
type eventualSnapshotReader struct {
	io.ReadCloser
	once sync.Once
	err  error
}

func (r *eventualSnapshotReader) Close() error {
	r.once.Do(func() { r.err = r.ReadCloser.Close() })
	return r.err
}
