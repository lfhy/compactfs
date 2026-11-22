package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/raft"
)

const MethodRaftWALCompaction = "authority.raft.compact-wal"

// RaftWALCompactionRequest is deliberately empty. The Authority's active
// verified snapshot is the only cut source; an operator cannot provide a Raft
// index, generation or logical boundary.
type RaftWALCompactionRequest struct{}

// AdminRaftWALCompactionHandler exposes the existing manual WAL compaction
// gate only when the server operator explicitly enabled it. Disabled means the
// control method is absent (not_found), not an idle or automatic compactor.
// The handler neither creates a snapshot nor changes its boundary.
func AdminRaftWALCompactionHandler(a *Authority, enabled bool) cluster.RPCHandler {
	return adminRaftWALCompactionHandler(enabled, func(ctx context.Context) (RaftWALCompaction, error) {
		if a == nil {
			return RaftWALCompaction{}, cluster.Error(cluster.CodeUnavailable, "Raft WAL compaction service is unavailable")
		}
		return a.CompactRaftWAL(ctx)
	})
}

// adminRaftWALCompactionHandler keeps the disabled path independently testable
// without a live Authority. The compact callback is never invoked unless the
// method is enabled, the caller is an admin and the body is exactly one empty
// JSON object.
func adminRaftWALCompactionHandler(enabled bool, compact func(context.Context) (RaftWALCompaction, error)) cluster.RPCHandler {
	return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if !enabled {
			return nil, cluster.Error(cluster.CodeNotFound, "authority.raft.compact-wal is disabled")
		}
		if !hasPrincipalRole(p, "admin") {
			return nil, cluster.Error(cluster.CodePermissionDenied, "Raft WAL compaction requires admin role")
		}
		if method != MethodRaftWALCompaction {
			return nil, cluster.Error(cluster.CodeNotFound, "unknown authority Raft administration method")
		}
		if err := requireEmptyObject(raw); err != nil {
			return nil, cluster.Error(cluster.CodeInvalidArgument, "exactly one empty Raft WAL compaction request required")
		}
		if compact == nil {
			return nil, cluster.Error(cluster.CodeUnavailable, "Raft WAL compaction service is unavailable")
		}
		result, err := compact(ctx)
		if err != nil {
			return nil, raftWALCompactionRPCError(err)
		}
		return result, nil
	}
}

func requireEmptyObject(raw json.RawMessage) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
		return errors.New("empty JSON object required")
	}
	var fields map[string]json.RawMessage
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&fields); err != nil {
		return err
	}
	if fields == nil || len(fields) != 0 {
		return errors.New("JSON object must be empty")
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("trailing JSON value")
		}
		return err
	}
	return nil
}

func raftWALCompactionRPCError(err error) error {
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
		errors.Is(err, ErrIndeterminate), errors.Is(err, ErrClosed),
		errors.Is(err, raft.ErrSnapshotUnverified),
		errors.Is(err, ErrSnapshotRestartRequired):
		return cluster.Error(cluster.CodeUnavailable, err.Error())
	case errors.Is(err, ErrDiverged), errors.Is(err, ErrSequence):
		return cluster.Error(cluster.CodeConflict, err.Error())
	default:
		return cluster.Error(cluster.CodeInternal, fmt.Sprintf("compact Raft WAL: %v", err))
	}
}
