package server

import (
	"context"
	"encoding/json"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

// isMigrationAdminMethod identifies the authenticated migration control
// methods that must bypass the ordinary client admission check. Fence and
// clear remain Authority-owned operations; the Meta assembly supplies the
// local Files.Quiesce barrier for the fence path.
func isMigrationAdminMethod(method string) bool {
	switch method {
	case cm.MethodMigrationFence, cm.MethodMigrationClear, cm.MethodMigrationStatus, cm.MethodMigrationOperationBegin, cm.MethodMigrationOperationEnd, cm.MethodMigrationCaptureSource, cm.MethodMigrationCaptureInit, cm.MethodMigrationCaptureInitEffects, cm.MethodMigrationCaptureMember, cm.MethodMigrationCaptureInitTransition, cm.MethodMigrationCaptureMemberInitTransition, cm.MethodHashiCorpTargetStop:
		return true
	default:
		return false
	}
}

// newMetaMigrationAdminHandler binds the Authority fence to the currently
// published Meta file service. The local proof is captured while Quiesce still
// owns every namespace barrier and returned as opaque JSON so the authority
// package does not depend on the files package.
func newMetaMigrationAdminHandler(authority *cm.Authority, files func() *clusterfs.Server, targetStop ...cluster.RPCHandler) cluster.RPCHandler {
	quiesce := func(ctx context.Context, install func() error) (json.RawMessage, error) {
		if files == nil {
			return nil, cluster.Error(cluster.CodeUnavailable, "Meta filesystem service is unavailable")
		}
		service := files()
		if service == nil {
			return nil, cluster.Error(cluster.CodeUnavailable, "Meta filesystem service is not active")
		}
		var evidence json.RawMessage
		err := service.Quiesce(ctx, func() error {
			proof, err := service.QuiesceProof()
			if err != nil {
				return cluster.Error(cluster.CodeUnavailable, "Meta filesystem quiesce proof is unavailable")
			}
			evidence, err = json.Marshal(proof)
			if err != nil {
				return err
			}
			return install()
		})
		return evidence, err
	}
	legacy := cm.AdminMigrationHandlerWithQuiesce(authority, quiesce)
	capture := cm.AdminMigrationSourceCaptureHandler(authority, "meta", quiesce)
	return func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if method == cm.MethodHashiCorpTargetStop {
			if len(targetStop) == 0 || targetStop[0] == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "Meta target stop supervisor is unavailable")
			}
			return targetStop[0](ctx, principal, method, raw)
		}
		if method == cm.MethodMigrationCaptureSource {
			return capture(ctx, principal, method, raw)
		}
		return legacy(ctx, principal, method, raw)
	}
}
