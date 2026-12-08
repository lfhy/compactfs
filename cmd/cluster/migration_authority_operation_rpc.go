package clusterruntime

import (
	"context"
	"fmt"
	"strings"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// MigrationAuthorityOperationRPC is a short-lived authenticated client for
// the Authority migration-operation endpoints. Each method dials and closes
// its own RPC connection so a lost response cannot leave a stale client
// connection being reused for a different operation.
//
// This adapter binds Begin/End/Proof responses to the caller's exact
// operation and fence digest. Proof is accepted only with callback-scoped
// evidence; target stop/readback, quarantine and lease lifecycle remain
// caller-owned.
type MigrationAuthorityOperationRPC struct {
	Endpoint string
	RPC      cluster.RPCClientConfig
}

// OwnerDrainCallback adapts the remote Authority operation hold to the
// StartedRollbackExecutor OwnerDrain boundary. It first reads live status. If
// the exact operation is still active, it replays Begin so a restarted
// Meta/Auth process can re-enter its local owner barrier before proof or target
// work runs. An absent operation is left to the executor's first Begin (or its
// ended-operation recovery path). This adapter owns no local lock, does not
// synthesize a lease, and never hides a failed End for a retry.
func (c MigrationAuthorityOperationRPC) OwnerDrainCallback(operation cm.MigrationOperation) func(context.Context, cm.MigrationOperation, func(context.Context) error) error {
	return func(ctx context.Context, got cm.MigrationOperation, run func(context.Context) error) error {
		if ctx == nil {
			return fmt.Errorf("%w: remote owner drain context is nil", ErrMigrationRolloutState)
		}
		if err := validateMigrationOwnerDrainOperation(operation); err != nil {
			return err
		}
		if got != operation {
			return fmt.Errorf("%w: remote owner drain operation differs from bound operation", ErrMigrationRolloutProof)
		}
		if run == nil {
			return fmt.Errorf("%w: remote owner drain run callback is required", ErrMigrationRolloutState)
		}
		if strings.TrimSpace(c.Endpoint) == "" {
			return fmt.Errorf("%w: remote owner drain Authority endpoint is empty", ErrMigrationRolloutState)
		}
		status, err := c.Status(ctx)
		if err != nil {
			return fmt.Errorf("%w: read remote owner drain status: %v", ErrMigrationRollout, err)
		}
		if status.Operation != nil {
			if err := cm.ValidateMigrationOperationBeginResult(status, operation); err != nil {
				return fmt.Errorf("%w: remote owner drain status differs from operation: %v", ErrMigrationRolloutProof, err)
			}
			if _, err := c.Begin(ctx, operation); err != nil {
				return fmt.Errorf("%w: re-enter remote owner drain: %v", ErrMigrationRollout, err)
			}
		} else if status.Fence != nil && status.Fence.OperationToken != "" {
			return fmt.Errorf("%w: remote owner drain status has a token without an operation", ErrMigrationRolloutProof)
		}
		return run(ctx)
	}
}

func (c MigrationAuthorityOperationRPC) call(ctx context.Context, method string, args any) (cm.MigrationAdminResult, error) {
	var result cm.MigrationAdminResult
	if ctx == nil {
		return result, fmt.Errorf("%w: Authority operation RPC context is nil", ErrMigrationRolloutState)
	}
	if strings.TrimSpace(c.Endpoint) == "" {
		return result, fmt.Errorf("%w: Authority operation RPC endpoint is empty", ErrMigrationRolloutState)
	}
	client, err := cluster.DialRPC(ctx, c.Endpoint, c.RPC)
	if err != nil {
		return result, fmt.Errorf("%w: dial Authority operation RPC: %v", ErrMigrationRollout, err)
	}
	defer client.Close()
	if err := client.Call(ctx, method, args, &result); err != nil {
		return result, err
	}
	return result, nil
}

// Begin starts one durable Authority operation and validates the authenticated
// response against the exact caller-owned operation. A successful response is
// the only value suitable for StartedRollbackExecutor.Begin.
func (c MigrationAuthorityOperationRPC) Begin(ctx context.Context, operation cm.MigrationOperation) (cm.MigrationAdminResult, error) {
	result, err := c.call(ctx, cm.MethodMigrationOperationBegin, cm.MigrationOperationBeginRequest{MigrationID: operation.MigrationID, Token: operation.Token})
	if err != nil {
		return result, err
	}
	if err := cm.ValidateMigrationOperationBeginResult(result, operation); err != nil {
		return result, fmt.Errorf("%w: validate Authority operation begin response: %v", ErrMigrationRolloutProof, err)
	}
	return result, nil
}

// BeginWithFence installs the target-owned fence identity at the serving
// Authority's post-drain cut and begins the exact token inside the same owner
// barrier. The response must carry the fence actually installed plus the exact
// operation; the source cut is server-sampled and is never trusted from the
// caller.
func (c MigrationAuthorityOperationRPC) BeginWithFence(ctx context.Context, fence cm.MigrationFence, token string) (cm.MigrationAdminResult, error) {
	result, err := c.call(ctx, cm.MethodMigrationFenceBegin, cm.MigrationFenceBeginRequest{
		MigrationID: fence.MigrationID, AuthorityMigrationID: fence.AuthorityMigrationID,
		NativeMigrationID: fence.NativeMigrationID, Destination: fence.Destination, Token: token,
	})
	if err != nil {
		return result, err
	}
	if result.Fence == nil || result.Operation == nil {
		return result, fmt.Errorf("%w: Authority fence begin response lacks fence or operation", ErrMigrationRolloutProof)
	}
	if !cm.MigrationFenceIdentityEqual(*result.Fence, fence) {
		return result, fmt.Errorf("%w: Authority fence begin response changed the fence identity", ErrMigrationRolloutProof)
	}
	operation := *result.Operation
	if operation.MigrationID != fence.MigrationID || operation.Token != token {
		return result, fmt.Errorf("%w: Authority fence begin response differs from the requested operation", ErrMigrationRolloutProof)
	}
	if result.Fence.Source.Engine == "" || result.Fence.Source.Incarnation == "" {
		return result, fmt.Errorf("%w: Authority fence begin response lacks a source cut", ErrMigrationRolloutProof)
	}
	if err := cm.ValidateMigrationOperationBeginResult(result, operation); err != nil {
		return result, fmt.Errorf("%w: validate Authority fence begin response: %v", ErrMigrationRolloutProof, err)
	}
	return result, nil
}

// Status reads the authenticated Authority operation status. The executor
// validates whether the returned fence is active or ended for its stage.
func (c MigrationAuthorityOperationRPC) Status(ctx context.Context) (cm.MigrationAdminResult, error) {
	return c.call(ctx, cm.MethodMigrationStatus, struct{}{})
}

// End removes exactly the caller-owned durable operation token and validates
// the token-absent response against the same immutable fence digest.
func (c MigrationAuthorityOperationRPC) End(ctx context.Context, operation cm.MigrationOperation) (cm.MigrationAdminResult, error) {
	result, err := c.call(ctx, cm.MethodMigrationOperationEnd, cm.MigrationOperationEndRequest{Operation: operation})
	if err != nil {
		return result, err
	}
	if err := cm.ValidateMigrationOperationEndResult(result, operation); err != nil {
		return result, fmt.Errorf("%w: validate Authority operation end response: %v", ErrMigrationRolloutProof, err)
	}
	return result, nil
}

// Proof requests callback-scoped owner evidence for the exact active
// operation. The remote service must still hold its local owner barrier; an
// Authority status response without evidence is rejected.
func (c MigrationAuthorityOperationRPC) Proof(ctx context.Context, operation cm.MigrationOperation) (cm.MigrationAdminResult, error) {
	result, err := c.call(ctx, cm.MethodMigrationOperationProof, cm.MigrationOperationProofRequest{Operation: operation})
	if err != nil {
		return result, err
	}
	if err := cm.ValidateMigrationOperationProofResult(result, operation); err != nil {
		return result, fmt.Errorf("%w: validate Authority operation proof response: %v", ErrMigrationRolloutProof, err)
	}
	return result, nil
}

// ProofCallback adapts the exact operation to StartedRollbackExecutor's
// owner-proof producer. Conversion to the rollout proof envelope remains
// caller-owned because only that layer knows destination/identity bindings.
func (c MigrationAuthorityOperationRPC) ProofCallback(operation cm.MigrationOperation) func(context.Context) (cm.MigrationAdminResult, error) {
	return func(ctx context.Context) (cm.MigrationAdminResult, error) { return c.Proof(ctx, operation) }
}

// BeginCallback adapts the exact operation to StartedRollbackExecutor.Begin.
func (c MigrationAuthorityOperationRPC) BeginCallback(operation cm.MigrationOperation) func(context.Context) (cm.MigrationAdminResult, error) {
	return func(ctx context.Context) (cm.MigrationAdminResult, error) { return c.Begin(ctx, operation) }
}

// LiveStatusCallback adapts Status to StartedRollbackExecutor.LiveStatus.
func (c MigrationAuthorityOperationRPC) LiveStatusCallback() func(context.Context) (cm.MigrationAdminResult, error) {
	return c.Status
}

// EndCallback adapts the exact operation to StartedRollbackExecutor.End.
func (c MigrationAuthorityOperationRPC) EndCallback() func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
	return c.End
}

// EndStatusCallback adapts Status to StartedRollbackExecutor.EndStatus.
func (c MigrationAuthorityOperationRPC) EndStatusCallback() func(context.Context) (cm.MigrationAdminResult, error) {
	return c.Status
}
