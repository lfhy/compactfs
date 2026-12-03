package authority

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/raftstore"
)

const MethodMigrationCaptureInitEffects = "authority.migration.capture_init_effects"

// AdminProductInitializationEffectsHandler exposes only this exact admin
// operation. It reuses the unchanged v1 request, principal-aware pure observer
// and original durable verification. Classification does not grant serving or
// validate a migration transition; products keep their normal authentication.
func AdminProductInitializationEffectsHandler(a *Authority, service string, observer ProductInitializationAdminObserver) cluster.RPCHandler {
	return func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if !hasPrincipalRole(principal, "admin") {
			return ProductInitializationEffectsCapture{}, cluster.Error(cluster.CodePermissionDenied, "product initialization effects capture requires admin role")
		}
		if method != MethodMigrationCaptureInitEffects {
			return ProductInitializationEffectsCapture{}, cluster.Error(cluster.CodeNotFound, "unknown product initialization effects capture method")
		}
		request, err := DecodeProductInitializationCaptureRequest(raw)
		if err != nil {
			return ProductInitializationEffectsCapture{}, cluster.Error(cluster.CodeInvalidArgument, "invalid bounded product initialization effects capture request")
		}
		if !validFirstStartAuthorityService(service) || request.AuthorityService != service {
			return ProductInitializationEffectsCapture{}, cluster.Error(cluster.CodeInvalidArgument, "product initialization effects capture service differs")
		}
		if a == nil || observer == nil {
			return ProductInitializationEffectsCapture{}, cluster.Error(cluster.CodeUnavailable, "product initialization effects capture owner unavailable")
		}
		result, err := a.CaptureHashiCorpProductInitializationEffects(ctx, request, func(call context.Context, window ProductInitializationWindow) (ProductInitializationOwner, error) {
			return observer(call, principal, window)
		})
		if err != nil {
			if errors.Is(err, raftstore.ErrObservationLimit) || errors.Is(err, ErrSnapshotImageDigestMismatch) {
				return ProductInitializationEffectsCapture{}, cluster.Error(cluster.CodeInvalidArgument, "product initialization effects capture exceeds bounds or image differs")
			}
			return ProductInitializationEffectsCapture{}, migrationRPCError(err)
		}
		return result, nil
	}
}
