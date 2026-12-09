package authority

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/lfhy/compactfs/fs/cluster"
)

const MethodSnapshotCreate = "authority.snapshot.create"

// SnapshotCreateRequest is deliberately empty. The applied cut and native
// participant images are selected by the running Authority rather than by an
// operator-provided path or generation.
type SnapshotCreateRequest struct{}

// SnapshotCreateResult describes the snapshot that was durably installed at
// the local Raft snapshot path. Payload bytes are intentionally omitted from
// the control response. Bytes and SHA256 cover the opaque CPFSAUS1 payload.
type SnapshotCreateResult struct {
	Generation        uint64 `json:"generation"`
	LastIncludedIndex uint64 `json:"last_included_index"`
	LastIncludedTerm  uint64 `json:"last_included_term"`
	Commit            uint64 `json:"commit"`
	Applied           uint64 `json:"applied"`
	Bytes             int64  `json:"bytes"`
	SHA256            string `json:"sha256"`
}

// AdminSnapshotHandler exposes durable applied-snapshot creation to an
// authenticated operator. CreateLocalSnapshot performs its own current-term
// quorum read barrier and requires an active leader with every registered
// native participant. This handler never installs a remote snapshot, trims WAL
// history or claims that followers have already received the generation.
func AdminSnapshotHandler(a *Authority) cluster.RPCHandler {
	return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if !hasPrincipalRole(p, "admin") {
			return nil, cluster.Error(cluster.CodePermissionDenied, "applied snapshot creation requires admin role")
		}
		if method != MethodSnapshotCreate {
			return nil, cluster.Error(cluster.CodeNotFound, "unknown authority snapshot method")
		}
		if a == nil {
			return nil, cluster.Error(cluster.CodeUnavailable, "authority snapshot service is unavailable")
		}
		var request SnapshotCreateRequest
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&request); err != nil {
			return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid applied snapshot request")
		}
		if err := requireRawEOF(decoder); err != nil {
			return nil, cluster.Error(cluster.CodeInvalidArgument, "exactly one applied snapshot request required")
		}
		if a.cfg.Engine == EngineHashiCorpRaft {
			info, err := a.CreateHashiCorpSnapshotInfo(ctx)
			if err != nil {
				return nil, snapshotRPCError(err)
			}
			return SnapshotCreateResult{
				Generation:        info.Generation,
				LastIncludedIndex: info.LastIncludedIndex,
				LastIncludedTerm:  info.LastIncludedTerm,
				Commit:            info.Commit,
				Applied:           info.Applied,
				Bytes:             info.Bytes,
				SHA256:            info.SHA256,
			}, nil
		}
		snapshot, err := a.CreateLocalSnapshot(ctx)
		if err != nil {
			return nil, snapshotRPCError(err)
		}
		digest := sha256.Sum256(snapshot.Payload)
		return SnapshotCreateResult{
			Generation:        snapshot.Generation,
			LastIncludedIndex: snapshot.LastIncludedIndex,
			LastIncludedTerm:  snapshot.LastIncludedTerm,
			Commit:            snapshot.Commit,
			Applied:           snapshot.Applied,
			Bytes:             int64(len(snapshot.Payload)),
			SHA256:            hex.EncodeToString(digest[:]),
		}, nil
	}
}

func hasPrincipalRole(p cluster.Principal, role string) bool {
	for _, current := range p.Roles {
		if current == role {
			return true
		}
	}
	return false
}

// snapshotRPCError preserves authentication, cancellation and typed admission
// errors instead of exposing every snapshot failure as an internal error.
func snapshotRPCError(err error) error {
	if err == nil {
		return nil
	}
	var remote *cluster.RPCError
	if errors.As(err, &remote) {
		return remote
	}
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	case errors.Is(err, ErrNotLeader), errors.Is(err, ErrNotReady),
		errors.Is(err, ErrIndeterminate), errors.Is(err, ErrClosed):
		return cluster.Error(cluster.CodeUnavailable, err.Error())
	default:
		return cluster.Error(cluster.CodeInternal, fmt.Sprintf("create applied snapshot: %v", err))
	}
}

// requireRawEOF rejects a second JSON value while accepting the exact single
// object consumed by the request decoder.
func requireRawEOF(decoder *json.Decoder) error {
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("trailing JSON value")
		}
		return err
	}
	return nil
}
