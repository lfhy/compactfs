package auth

import (
	"context"
	"encoding/json"
	"errors"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func isAuthMigrationAdminMethod(method string) bool {
	switch method {
	case cm.MethodMigrationFence, cm.MethodMigrationFenceBegin, cm.MethodMigrationClear, cm.MethodMigrationStatus, cm.MethodMigrationOperationBegin, cm.MethodMigrationOperationEnd, cm.MethodMigrationOperationProof, cm.MethodMigrationCaptureSource, cm.MethodHashiCorpTargetStop:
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
	return authMigrationAdminWithOwnerDrain(authority, server, nil, targetStop...)
}

// authMigrationAdminWithOwnerDrain keeps the authenticated operation begin
// and end pair inside one Auth owner barrier when ownerDrain is supplied.
// The getter is late-bound because AuthServer.Run constructs its RPC handler
// before the native Auth service and its life-scoped session are published.
// Nil keeps the existing direct Authority operation path for paired and test
// assemblies that do not own a long-lived session.
func authMigrationAdminWithOwnerDrain(authority *cm.Authority, server func() *clusterauth.Server, ownerDrain func() *clusterruntime.MigrationOwnerDrainSession, targetStop ...cluster.RPCHandler) cluster.RPCHandler {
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
	var legacy cluster.RPCHandler
	if ownerDrain == nil {
		legacy = cm.AdminMigrationHandlerWithQuiesce(authority, quiesce)
	} else {
		operations := cm.MigrationOperationHandlers{
			Begin: func(ctx context.Context, migrationID, token string) (cm.MigrationAdminResult, error) {
				session := ownerDrain()
				if session == nil {
					return cm.MigrationAdminResult{}, cluster.Error(cluster.CodeUnavailable, "Auth owner drain session is unavailable")
				}
				return session.Begin(ctx, migrationID, token)
			},
			FenceBegin: func(ctx context.Context, fence cm.MigrationFence, token string) (cm.MigrationAdminResult, error) {
				session := ownerDrain()
				if session == nil {
					return cm.MigrationAdminResult{}, cluster.Error(cluster.CodeUnavailable, "Auth owner drain session is unavailable")
				}
				return session.BeginFence(ctx, fence.MigrationID, token, fence)
			},
			End: func(ctx context.Context, operation cm.MigrationOperation) (cm.MigrationAdminResult, error) {
				session := ownerDrain()
				if session == nil {
					return cm.MigrationAdminResult{}, cluster.Error(cluster.CodeUnavailable, "Auth owner drain session is unavailable")
				}
				return session.End(ctx, operation)
			},
			Proof: func(ctx context.Context, operation cm.MigrationOperation) (cm.MigrationAdminResult, error) {
				session := ownerDrain()
				if session == nil {
					return cm.MigrationAdminResult{}, cluster.Error(cluster.CodeUnavailable, "Auth owner drain session is unavailable")
				}
				evidence, err := session.Proof(ctx, operation)
				if err != nil {
					return cm.MigrationAdminResult{}, err
				}
				result := authMigrationAdminResult(authority, &operation)
				result.Quiesced = true
				result.ProofVersion = cm.MigrationProofVersion
				result.QuiesceEvidence = evidence
				return result, nil
			},
		}
		legacy = cm.AdminMigrationHandlerWithQuiesceAndOperations(authority, quiesce, operations)
	}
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
