package server

import (
	"context"
	"encoding/json"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// The Meta Run lifetime is available on every voter, independently of the
// leader-only Files initialization owner. Existing RPC principal callbacks and
// the exact admin handler retain authentication and cached revocation checks.
func newMetaMemberStateCaptureHandler(a *cm.Authority, life context.Context) cluster.RPCHandler {
	observer := func(ctx context.Context, _ cluster.Principal, _ cm.HashiCorpMemberStateWindow) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if life == nil {
			return cm.ErrNotReady
		}
		return life.Err()
	}
	return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		handler := cm.AdminHashiCorpMemberStateCaptureHandler(a, "meta", observer)
		if method == cm.MethodMigrationCaptureMemberInitTransition {
			handler = cm.AdminHashiCorpMemberInitializationTransitionHandler(a, "meta", observer)
		}
		return handler(ctx, p, method, raw)
	}
}
