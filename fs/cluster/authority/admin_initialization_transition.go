package authority

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/raftstore"
)

const (
	MethodMigrationCaptureInitTransition       = "authority.migration.capture_init_transition"
	MethodMigrationCaptureMemberInitTransition = "authority.migration.capture_member_init_transition"
)

// AdminProductInitializationTransitionHandler exposes only this exact admin
// operation. Products keep the existing actual owner and current native caller
// authentication. The unchanged request carries bounded source bytes, never a
// server-side path. This handler creates evidence, not a serving authorization.
func AdminProductInitializationTransitionHandler(a *Authority, service string, observer ProductInitializationAdminObserver) cluster.RPCHandler {
	return func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		var zero ProductInitializationTransitionCapture
		if !hasPrincipalRole(principal, "admin") {
			return zero, cluster.Error(cluster.CodePermissionDenied, "product initialization transition capture requires admin role")
		}
		if method != MethodMigrationCaptureInitTransition {
			return zero, cluster.Error(cluster.CodeNotFound, "unknown product initialization transition capture method")
		}
		request, err := DecodeProductInitializationCaptureRequest(raw)
		if err != nil {
			return zero, cluster.Error(cluster.CodeInvalidArgument, "invalid bounded product initialization transition capture request")
		}
		if !validFirstStartAuthorityService(service) || request.AuthorityService != service {
			return zero, cluster.Error(cluster.CodeInvalidArgument, "product initialization transition capture service differs")
		}
		if a == nil || observer == nil {
			return zero, cluster.Error(cluster.CodeUnavailable, "product initialization transition capture owner unavailable")
		}
		result, err := a.CaptureHashiCorpProductInitializationTransition(ctx, request, func(call context.Context, window ProductInitializationWindow) (ProductInitializationOwner, error) {
			return observer(call, principal, window)
		})
		if err != nil {
			if errors.Is(err, raftstore.ErrObservationLimit) || errors.Is(err, ErrSnapshotImageDigestMismatch) || errors.Is(err, ErrEngineIdentity) {
				return zero, cluster.Error(cluster.CodeInvalidArgument, "product initialization transition capture exceeds bounds or source identity differs")
			}
			return zero, migrationRPCError(err)
		}
		return result, nil
	}
}

// AdminHashiCorpMemberInitializationTransitionHandler retains member-local
// semantics and per-request pure native reauthentication. It supplies neither
// a leader barrier nor an Active/product owner or local Complete to a follower.
func AdminHashiCorpMemberInitializationTransitionHandler(a *Authority, service string, observer MemberStateAdminObserver) cluster.RPCHandler {
	return func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		var zero HashiCorpMemberInitializationTransitionCapture
		if !hasPrincipalRole(principal, "admin") {
			return zero, cluster.Error(cluster.CodePermissionDenied, "member initialization transition capture requires admin role")
		}
		if method != MethodMigrationCaptureMemberInitTransition {
			return zero, cluster.Error(cluster.CodeNotFound, "unknown member initialization transition capture method")
		}
		request, err := DecodeHashiCorpMemberStateCaptureRequest(raw)
		if err != nil {
			return zero, cluster.Error(cluster.CodeInvalidArgument, "invalid bounded member initialization transition capture request")
		}
		if !validFirstStartAuthorityService(service) || request.Base.AuthorityService != service {
			return zero, cluster.Error(cluster.CodeInvalidArgument, "member initialization transition capture service differs")
		}
		if a == nil || observer == nil {
			return zero, cluster.Error(cluster.CodeUnavailable, "member initialization transition capture owner unavailable")
		}
		result, err := a.CaptureHashiCorpMemberInitializationTransition(ctx, request, func(call context.Context, window HashiCorpMemberStateWindow) error {
			return observer(call, principal, window)
		})
		if err != nil {
			if errors.Is(err, raftstore.ErrObservationLimit) || errors.Is(err, ErrSnapshotImageDigestMismatch) || errors.Is(err, ErrEngineIdentity) {
				return zero, cluster.Error(cluster.CodeInvalidArgument, "member initialization transition capture exceeds bounds or source/member identity differs")
			}
			return zero, migrationRPCError(err)
		}
		return result, nil
	}
}
