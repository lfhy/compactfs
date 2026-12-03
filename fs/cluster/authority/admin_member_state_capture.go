package authority

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/raftstore"
)

const MethodMigrationCaptureMember = "authority.migration.capture_member"

// MemberStateAdminObserver reauthenticates the exact RPC caller in the local
// native/Apply window. It grants no quorum or product-owner capability and
// follows HashiCorpMemberStateObserver's pure-read/no-reentry restrictions.
type MemberStateAdminObserver func(context.Context, cluster.Principal, HashiCorpMemberStateWindow) error

// AdminHashiCorpMemberStateCaptureHandler accepts only this exact admin method.
// Each product supplies its actual native authentication/lifetime observation;
// a follower is never made Active or given a product initialization owner.
func AdminHashiCorpMemberStateCaptureHandler(a *Authority, service string, observer MemberStateAdminObserver) cluster.RPCHandler {
	return func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		var zero HashiCorpMemberStateCapture
		if !hasPrincipalRole(principal, "admin") {
			return zero, cluster.Error(cluster.CodePermissionDenied, "member state capture requires admin role")
		}
		if method != MethodMigrationCaptureMember {
			return zero, cluster.Error(cluster.CodeNotFound, "unknown member state capture method")
		}
		request, err := DecodeHashiCorpMemberStateCaptureRequest(raw)
		if err != nil {
			return zero, cluster.Error(cluster.CodeInvalidArgument, "invalid bounded member state capture request")
		}
		if !validFirstStartAuthorityService(service) || request.Base.AuthorityService != service {
			return zero, cluster.Error(cluster.CodeInvalidArgument, "member state capture service differs")
		}
		if a == nil || observer == nil {
			return zero, cluster.Error(cluster.CodeUnavailable, "member state capture owner unavailable")
		}
		result, err := a.CaptureHashiCorpMemberState(ctx, request, func(call context.Context, window HashiCorpMemberStateWindow) error {
			return observer(call, principal, window)
		})
		if err != nil {
			if errors.Is(err, raftstore.ErrObservationLimit) || errors.Is(err, ErrSnapshotImageDigestMismatch) || errors.Is(err, ErrEngineIdentity) {
				return zero, cluster.Error(cluster.CodeInvalidArgument, "member state capture exceeds bounds or source/member identity differs")
			}
			return zero, migrationRPCError(err)
		}
		return result, nil
	}
}
