package server

import (
	"context"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// The Meta Run lifetime is available on every voter, independently of the
// leader-only Files initialization owner. Existing RPC principal callbacks and
// the exact admin handler retain authentication and cached revocation checks.
func newMetaMemberStateCaptureHandler(a *cm.Authority, life context.Context) cluster.RPCHandler {
	return cm.AdminHashiCorpMemberStateCaptureHandler(a, "meta", func(ctx context.Context, _ cluster.Principal, _ cm.HashiCorpMemberStateWindow) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if life == nil {
			return cm.ErrNotReady
		}
		return life.Err()
	})
}
