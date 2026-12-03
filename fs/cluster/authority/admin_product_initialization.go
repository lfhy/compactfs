package authority

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/raftstore"
)

const MethodMigrationCaptureInit = "authority.migration.capture_init"

// ProductInitializationAdminObserver additionally receives the authenticated
// caller so Auth can reauthenticate its current immutable native snapshot
// after the actual quorum barrier. It has the same pure-read restrictions as
// ProductInitializationObserver, and is invoked twice for the same generation.
type ProductInitializationAdminObserver func(context.Context, cluster.Principal, ProductInitializationWindow) (ProductInitializationOwner, error)

// AdminProductInitializationCaptureHandler handles this exact authenticated
// admin operation. Products route it before ordinary serving gates but retain
// their normal authentication and any required current-snapshot reauth. No
// other authority.* method is implicitly enabled by this handler.
func AdminProductInitializationCaptureHandler(a *Authority, service string, observer ProductInitializationAdminObserver) cluster.RPCHandler {
	return func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if !hasPrincipalRole(principal, "admin") {
			return ProductInitializationCapture{}, cluster.Error(cluster.CodePermissionDenied, "product initialization capture requires admin role")
		}
		if method != MethodMigrationCaptureInit {
			return ProductInitializationCapture{}, cluster.Error(cluster.CodeNotFound, "unknown product initialization capture method")
		}
		request, err := DecodeProductInitializationCaptureRequest(raw)
		if err != nil {
			return ProductInitializationCapture{}, cluster.Error(cluster.CodeInvalidArgument, "invalid bounded product initialization capture request")
		}
		if !validFirstStartAuthorityService(service) || request.AuthorityService != service {
			return ProductInitializationCapture{}, cluster.Error(cluster.CodeInvalidArgument, "product initialization capture service differs")
		}
		if a == nil || observer == nil {
			return ProductInitializationCapture{}, cluster.Error(cluster.CodeUnavailable, "product initialization capture owner unavailable")
		}
		result, err := a.CaptureHashiCorpProductInitialization(ctx, request, func(call context.Context, window ProductInitializationWindow) (ProductInitializationOwner, error) {
			return observer(call, principal, window)
		})
		if err != nil {
			if errors.Is(err, raftstore.ErrObservationLimit) || errors.Is(err, ErrSnapshotImageDigestMismatch) {
				return ProductInitializationCapture{}, cluster.Error(cluster.CodeInvalidArgument, "product initialization capture exceeds bounds or image differs")
			}
			return ProductInitializationCapture{}, migrationRPCError(err)
		}
		return result, nil
	}
}
