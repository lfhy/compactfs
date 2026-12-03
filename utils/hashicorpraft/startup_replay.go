package hashicorpraft

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

type startupReplayKey struct{}

// This local lifetime guard lends Start's already opened store only to its
// synchronous NewRaft restore callbacks. It is not a consensus/commit proof.
type startupReplayScope struct {
	mu    sync.RWMutex
	store *raftstore.Store
}

func startupReplayContext(ctx context.Context, store *raftstore.Store) (context.Context, func()) {
	scope := &startupReplayScope{store: store}
	return context.WithValue(ctx, startupReplayKey{}, scope), func() {
		scope.mu.Lock()
		scope.store = nil
		scope.mu.Unlock()
	}
}

// StartupReplayLogs reads an exact bounded retained-log range through Start's
// owned handle, only during the synchronous startup restore callback. It never
// acquires Node's startMu, calls back into Raft, opens another database handle,
// or infers commit from presence. The caller must independently bind these logs
// to its durable applied frontier and validated snapshot. Returned records are
// owned. Outside that callback window it returns (nil,false,nil).
func StartupReplayLogs(ctx context.Context, first, last uint64, limits raftstore.ObservationLimits) ([]raft.Log, bool, error) {
	if ctx == nil {
		return nil, false, errors.New("hashicorpraft: nil startup replay context")
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	scope, ok := ctx.Value(startupReplayKey{}).(*startupReplayScope)
	if !ok {
		return nil, false, nil
	}
	scope.mu.RLock()
	defer scope.mu.RUnlock()
	if scope.store == nil {
		return nil, false, nil
	}
	out, err := scope.store.RangeLogs(ctx, first, last, limits)
	if err != nil {
		return nil, true, fmt.Errorf("hashicorpraft: startup replay logs: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, true, err
	}
	return out, true, nil
}
