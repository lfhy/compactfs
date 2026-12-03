package hashicorpraft

import (
	"context"
	"errors"
	"sync"
)

type capturePositionKey struct{}

type capturePositionScope struct {
	mu          sync.RWMutex
	index, term uint64
	active      bool
}

func capturePositionContext(ctx context.Context, index, term uint64) (context.Context, func()) {
	scope := &capturePositionScope{index: index, term: term, active: true}
	return context.WithValue(ctx, capturePositionKey{}, scope), func() {
		scope.mu.Lock()
		scope.active = false
		scope.mu.Unlock()
	}
}

// CapturedFSMPosition reports the last successful Apply or Restore completed
// by this callback FSM before its current synchronous Capture call. It grants
// no leadership, commit or serving authority. Noop/barrier entries not delivered
// to the FSM may put Raft's index ahead of this position. Initially it is 0/0.
//
// Only a Capture callback receives this private context scope; it is revoked
// before Capture returns to the adapter, including error paths. Plain/expired
// contexts return (0,0,false,nil), and errors return zero values. The position
// is an immutable local observation, not the dispatch-based Node status index.
func CapturedFSMPosition(ctx context.Context) (index, term uint64, present bool, err error) {
	if ctx == nil {
		return 0, 0, false, errors.New("hashicorpraft: nil capture context")
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, false, err
	}
	scope, ok := ctx.Value(capturePositionKey{}).(*capturePositionScope)
	if !ok {
		return 0, 0, false, nil
	}
	scope.mu.RLock()
	defer scope.mu.RUnlock()
	if !scope.active {
		return 0, 0, false, nil
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, false, err
	}
	return scope.index, scope.term, true, nil
}
