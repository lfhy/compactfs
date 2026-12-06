package auth

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func isAuthMigrationAdminMethod(method string) bool {
	switch method {
	case cm.MethodMigrationFence, cm.MethodMigrationClear, cm.MethodMigrationStatus, cm.MethodMigrationOperationBegin, cm.MethodMigrationOperationEnd, cm.MethodMigrationCaptureSource, cm.MethodHashiCorpTargetStop:
		return true
	default:
		return false
	}
}

// authMigrationAdmin binds the authenticated Authority fence to the local
// Auth catalog mutation barrier. The barrier is process-local evidence only;
// the Authority handler still performs the quorum barrier and native
// watermark validation before persisting the migration fence.
func authMigrationAdmin(authority *cm.Authority, server func() *clusterauth.Server, targetStop ...cluster.RPCHandler) cluster.RPCHandler {
	quiesce := func(ctx context.Context, callback func() error) (json.RawMessage, error) {
		if server == nil {
			return nil, errors.New("Auth quiesce service is unavailable")
		}
		auth := server()
		if auth == nil {
			return nil, errors.New("Auth quiesce service is unavailable")
		}
		var proof clusterauth.QuiesceProof
		control := context.WithValue(ctx, authMigrationServingContextKey{}, true)
		if err := auth.QuiesceForAuthorityMigration(control, func() error {
			var err error
			proof, err = auth.QuiesceProof()
			if err != nil {
				return err
			}
			return callback()
		}); err != nil {
			return nil, err
		}
		return json.Marshal(proof)
	}
	legacy := cm.AdminMigrationHandlerWithQuiesce(authority, quiesce)
	capture := cm.AdminMigrationSourceCaptureHandler(authority, "auth", quiesce)
	return func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if method == cm.MethodHashiCorpTargetStop {
			if len(targetStop) == 0 || targetStop[0] == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "Auth target stop supervisor is unavailable")
			}
			return targetStop[0](ctx, principal, method, raw)
		}
		if method == cm.MethodMigrationCaptureSource {
			return capture(ctx, principal, method, raw)
		}
		return legacy(ctx, principal, method, raw)
	}
}
