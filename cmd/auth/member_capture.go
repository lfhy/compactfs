package auth

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func authMemberStateCaptureHandler(a *cm.Authority, native *clusterauth.Server, life context.Context) cluster.RPCHandler {
	observer := authMemberStateObserver(native, life)
	return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		handler := cm.AdminHashiCorpMemberStateCaptureHandler(a, "auth", observer)
		if method == cm.MethodMigrationCaptureMemberInitTransition {
			handler = cm.AdminHashiCorpMemberInitializationTransitionHandler(a, "auth", observer)
		}
		return handler(ctx, p, method, raw)
	}
}

// The actual immutable native Auth snapshot is present on followers before
// any leader activation. Read and reauthenticate only; never enter Gate,
// Quiesce or Authority from inside the local verification window.
func authMemberStateObserver(native *clusterauth.Server, life context.Context) cm.MemberStateAdminObserver {
	return func(ctx context.Context, p cluster.Principal, window cm.HashiCorpMemberStateWindow) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if native == nil || life == nil {
			return cm.ErrNotReady
		}
		if err := life.Err(); err != nil {
			return err
		}
		state, err := native.ReadInitializationCaptureState(ctx, p)
		if err != nil {
			return err
		}
		applied, ok := window.Application.DomainApplied["auth"]
		if !ok || state.ClusterID != window.Application.ClusterID || state.Epoch != window.Application.Epoch || state.Incarnation != window.Application.Incarnation || state.Sequence != applied {
			return fmt.Errorf("%w: Auth member native snapshot differs from local application", cm.ErrDiverged)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		return life.Err()
	}
}
