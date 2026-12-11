package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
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
	case cm.MethodMigrationFence, cm.MethodMigrationFenceBegin, cm.MethodMigrationClear, cm.MethodMigrationStatus, cm.MethodDeletionFenceStatus, cm.MethodDeletionFenceEnd, cm.MethodMigrationOperationBegin, cm.MethodMigrationOperationEnd, cm.MethodMigrationOperationProof, cm.MethodMigrationCaptureSource, cm.MethodMigrationCaptureInit, cm.MethodMigrationCaptureInitEffects, cm.MethodMigrationCaptureMember, cm.MethodMigrationCaptureInitTransition, cm.MethodMigrationCaptureMemberInitTransition, cm.MethodHashiCorpTargetStop, cm.MethodServingDrainBegin, cm.MethodServingDrainBeginUnderMigration, cm.MethodServingDrainStatus, cm.MethodServingDrainStatusQuorum, cm.MethodServingDrainEnd, cm.MethodServingDrainEndUnderMigration, methodServingDrainForward:
		return true
	default:
		return false
	}
}

func isServingDrainAdminMethod(method string) bool {
	switch method {
	case cm.MethodServingDrainBegin, cm.MethodServingDrainBeginUnderMigration, cm.MethodServingDrainStatus, cm.MethodServingDrainStatusQuorum, cm.MethodServingDrainEnd, cm.MethodServingDrainEndUnderMigration:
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
	return newMetaMigrationAdminHandlerWithOwnerDrain(authority, files, nil, targetStop...)
}

func metaMigrationAdminResult(authority *cm.Authority, operation *cm.MigrationOperation) cm.MigrationAdminResult {
	result := cm.MigrationAdminResult{Status: authority.Status()}
	if fence, ok := authority.MigrationFence(); ok {
		result.Fence = &fence
	}
	if operation != nil {
		result.Operation = operation
	}
	return result
}

// metaDurableOperationEnd covers the restart boundary after a fenced serving
// generation has retired. The in-memory owner-drain registry loses its exact
// operation binding with the old process, but the Authority fence/hold is
// durable. A direct End is allowed only while no Files service is published
// and the Authority itself is inactive; it still uses the exact caller token
// and the Authority's own consensus validation.
func metaDurableOperationEnd(ctx context.Context, authority *cm.Authority, operation cm.MigrationOperation, files func() *clusterfs.Server) (cm.MigrationAdminResult, error) {
	if authority == nil {
		return cm.MigrationAdminResult{}, cluster.Error(cluster.CodeUnavailable, "authority migration service is unavailable")
	}
	if files != nil && files() != nil {
		return cm.MigrationAdminResult{}, cluster.Error(cluster.CodeUnavailable, "Meta filesystem service is published; owner drain End requires its generation")
	}
	if authority.Status().Active {
		return cm.MigrationAdminResult{}, cluster.Error(cluster.CodeUnavailable, "Authority is active; owner drain End requires its serving generation")
	}
	if err := authority.EndMigrationOperation(ctx, operation); err != nil {
		return cm.MigrationAdminResult{}, metaOwnerDrainRPCError(err)
	}
	return metaMigrationAdminResult(authority, nil), nil
}

// newMetaMigrationAdminHandlerWithOwnerDrain keeps the legacy fence/capture
// barrier route while routing durable operation Begin/End through the
// generation registry when supplied. The registry owns old-generation
// sessions after Files retirement; the fence route still samples the current
// published Files service directly.
func newMetaMigrationAdminHandlerWithOwnerDrain(authority *cm.Authority, files func() *clusterfs.Server, ownerDrain func() *clusterruntime.MigrationOwnerDrainRegistry, targetStop ...cluster.RPCHandler) cluster.RPCHandler {
	preview := metaNativePreview(authority)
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
			evidence, err = canonicalJSONObject(evidence)
			if err != nil {
				return err
			}
			return install()
		})
		return evidence, err
	}
	var legacy cluster.RPCHandler
	if ownerDrain == nil {
		legacy = cm.AdminMigrationHandlerWithQuiesceAndNativePreview(authority, quiesce, preview)
	} else {
		operations := cm.MigrationOperationHandlers{
			Begin: func(ctx context.Context, migrationID, token string) (cm.MigrationAdminResult, error) {
				registry := ownerDrain()
				if registry == nil {
					return cm.MigrationAdminResult{}, cluster.Error(cluster.CodeUnavailable, "Meta owner drain registry is unavailable")
				}
				result, err := registry.Begin(ctx, migrationID, token)
				if errors.Is(err, clusterruntime.ErrMigrationOwnerDrainGenerationNotFound) {
					// The exact fence+hold is immutable in the Authority
					// journal, while the serving generation that sampled it
					// has already retired. Re-entering the same operation is
					// therefore a durable-record read, not a new drain.
					result, err = metaDurableOperationBegin(authority, migrationID, token)
				}
				return result, metaOwnerDrainRPCError(err)
			},
			FenceBegin: func(ctx context.Context, fence cm.MigrationFence, token string) (cm.MigrationAdminResult, error) {
				registry := ownerDrain()
				if registry == nil {
					return cm.MigrationAdminResult{}, cluster.Error(cluster.CodeUnavailable, "Meta owner drain registry is unavailable")
				}
				result, err := registry.BeginWithFence(ctx, fence.MigrationID, token, fence)
				if errors.Is(err, clusterruntime.ErrMigrationOwnerDrainGenerationNotFound) {
					// The serving generation retires itself through the fence. Once
					// the atomic fence/hold is durable, an exact retry must resume
					// from that record rather than re-sampling a dead generation.
					result, err = metaDurableFenceBegin(authority, fence, token)
				}
				return result, metaOwnerDrainRPCError(err)
			},
			End: func(ctx context.Context, operation cm.MigrationOperation) (cm.MigrationAdminResult, error) {
				registry := ownerDrain()
				if registry == nil {
					return metaDurableOperationEnd(ctx, authority, operation, files)
				}
				result, err := registry.End(ctx, operation)
				if errors.Is(err, clusterruntime.ErrMigrationOwnerDrainOperationNotFound) {
					return metaDurableOperationEnd(ctx, authority, operation, files)
				}
				return result, metaOwnerDrainRPCError(err)
			},
			Proof: func(ctx context.Context, operation cm.MigrationOperation) (cm.MigrationAdminResult, error) {
				registry := ownerDrain()
				if registry == nil {
					return cm.MigrationAdminResult{}, cluster.Error(cluster.CodeUnavailable, "Meta owner drain registry is unavailable")
				}
				result, err := registry.Proof(ctx, operation)
				return result, metaOwnerDrainRPCError(err)
			},
		}
		legacy = cm.AdminMigrationHandlerWithQuiesceAndOperationsAndNativePreview(authority, quiesce, operations, preview)
	}
	capture := cm.AdminMigrationSourceCaptureHandler(authority, "meta", quiesce)
	servingDrain := cm.AdminServingDrainHandler(authority, func(ctx context.Context) (cm.ServingDrain, error) {
		return beginMetaServingDrain(ctx, authority, files)
	})
	return func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if method == cm.MethodHashiCorpTargetStop {
			if len(targetStop) == 0 || targetStop[0] == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "Meta target stop supervisor is unavailable")
			}
			return targetStop[0](ctx, principal, method, raw)
		}
		if method == methodServingDrainForward {
			return handleServingDrainForward(ctx, principal, raw, authority, servingDrain)
		}
		if isServingDrainAdminMethod(method) {
			return servingDrain(ctx, principal, method, raw)
		}
		if method == cm.MethodMigrationCaptureSource {
			return capture(ctx, principal, method, raw)
		}
		return legacy(ctx, principal, method, raw)
	}
}

// metaNativePreview hashes the operator-supplied native files while the
// current Files.Quiesce barrier is still held. The resulting manifest identity
// is installed into the fence; the later stopped-source plan must reproduce
// it. A fenced, inactive generation may still replay the preview only when the
// durable fence already names the exact requested source cut.
func metaNativePreview(authority *cm.Authority) cm.MigrationNativePreviewFunc {
	return func(ctx context.Context, request cm.MigrationNativePreviewRequest) (cm.MigrationNativePreviewResult, error) {
		var zero cm.MigrationNativePreviewResult
		if authority == nil {
			return zero, cluster.Error(cluster.CodeUnavailable, "Meta authority is unavailable")
		}
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		status := authority.Status()
		if fence, fenced := authority.MigrationFence(); fenced {
			if fence.Source != request.Source {
				return zero, fmt.Errorf("%w: native preview source differs from the installed fence", cm.ErrMigrationMismatch)
			}
		} else {
			if status.Role != cm.Leader || !status.Active || status.Pending || status.Last != status.Committed || status.Committed != status.Applied {
				return zero, fmt.Errorf("%w: native preview requires an active stable Authority cut", cm.ErrNotReady)
			}
			if status.Consensus != string(request.Source.Engine) || request.Source.EngineVersion != cm.EngineVersionV1 ||
				status.ClusterID != request.Source.ClusterID || status.NodeID != request.Source.NodeID ||
				status.Incarnation != request.Source.Incarnation || status.Epoch != request.Source.Epoch ||
				status.Last != request.Source.Last || status.Committed != request.Source.Committed ||
				status.Applied != request.Source.Applied || status.HeadHash != request.Source.HeadHash {
				return zero, fmt.Errorf("%w: native preview source cut differs from the live Authority", cm.ErrMigrationMismatch)
			}
		}
		specs := make([]clusterruntime.NativeMigrationDomainSpec, 0, len(request.Domains))
		for _, domain := range request.Domains {
			applied, ok := status.DomainApplied[domain.Name]
			if !ok || applied != domain.Applied {
				return zero, fmt.Errorf("%w: native preview domain %q watermark differs from the live cut", cm.ErrMigrationMismatch, domain.Name)
			}
			specs = append(specs, clusterruntime.NativeMigrationDomainSpec{
				Name: domain.Name, SourcePath: domain.SourcePath, Target: domain.Target, Applied: domain.Applied,
			})
		}
		cut := clusterruntime.NativeMigrationCut{
			ClusterID: request.Source.ClusterID, NodeID: request.Source.NodeID,
			Incarnation: request.Source.Incarnation, Epoch: request.Source.Epoch,
			Last: request.Source.Last, Committed: request.Source.Committed, Applied: request.Source.Applied,
			HeadHash: request.Source.HeadHash, AuthorityDigest: request.AuthorityDigest,
		}
		manifest, raw, err := clusterruntime.PreviewNativeMigration(cut, specs, time.Now().UTC().Truncate(time.Second))
		if err != nil {
			return zero, err
		}
		sum := sha256.Sum256(raw)
		return cm.MigrationNativePreviewResult{
			ManifestID: manifest.MigrationID, ManifestSHA256: hex.EncodeToString(sum[:]),
			Manifest: append(json.RawMessage(nil), raw...),
		}, nil
	}
}

func metaOwnerDrainRPCError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, clusterruntime.ErrMigrationOwnerDrainRegistryClosed) ||
		errors.Is(err, clusterruntime.ErrMigrationOwnerDrainGenerationNotFound) ||
		errors.Is(err, clusterruntime.ErrMigrationOwnerDrainOperationNotFound) {
		return cluster.Error(cluster.CodeUnavailable, err.Error())
	}
	return err
}

// metaDurableOperationBegin resumes the exact consumed owner-drain operation
// after its serving generation retired. The request has only migration id and
// token, so the durable fence/operation/evidence record is the sole proof: a
// mismatch fails closed and no new operation or quiesce evidence is created.
func metaDurableOperationBegin(authority *cm.Authority, migrationID, token string) (cm.MigrationAdminResult, error) {
	if authority == nil {
		return cm.MigrationAdminResult{}, cluster.Error(cluster.CodeUnavailable, "Meta authority is unavailable")
	}
	current, operation, evidence, err := authority.MigrationFencedOperation(migrationID, token)
	if err != nil {
		return cm.MigrationAdminResult{}, metaOwnerDrainRPCError(err)
	}
	if operation.MigrationID != migrationID || operation.Token != token || current.OperationToken != token {
		return cm.MigrationAdminResult{}, cluster.Error(cluster.CodeConflict, "durable operation differs from the owner-drain Begin request")
	}
	return cm.MigrationAdminResult{
		Status: authority.Status(), Fence: &current, Operation: &operation,
		Quiesced: true, ProofVersion: cm.MigrationProofVersion, QuiesceEvidence: evidence,
	}, nil
}

// metaDurableFenceBegin resumes an exact fence+hold whose serving generation
// has already retired. The durable consensus entry is immutable for this
// migration and token, so a local record read cannot manufacture a proof: it
// either carries the canonical evidence captured in the original drain barrier
// or the call fails closed with ErrMigrationEvidenceUnavailable.
func metaDurableFenceBegin(authority *cm.Authority, fence cm.MigrationFence, token string) (cm.MigrationAdminResult, error) {
	if err := cm.ValidateMigrationFenceTemplate(fence); err != nil {
		return cm.MigrationAdminResult{}, err
	}
	if authority == nil {
		return cm.MigrationAdminResult{}, cluster.Error(cluster.CodeUnavailable, "Meta authority is unavailable")
	}
	current, operation, evidence, err := authority.MigrationFencedOperation(fence.MigrationID, token)
	if err != nil {
		return cm.MigrationAdminResult{}, err
	}
	if !cm.MigrationFenceIdentityEqual(current, fence) {
		return cm.MigrationAdminResult{}, fmt.Errorf("%w: durable fence identity differs from the request", cm.ErrMigrationMismatch)
	}
	return cm.MigrationAdminResult{
		Status: authority.Status(), Fence: &current, Operation: &operation,
		Quiesced: true, ProofVersion: cm.MigrationProofVersion, QuiesceEvidence: evidence,
	}, nil
}
