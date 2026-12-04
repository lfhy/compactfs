package authority

import (
	"context"
	"encoding/json"

	"github.com/lfhy/compactfs/fs/cluster"
)

const MethodMigrationCaptureSource = "authority.migration.capture_source"

// AdminMigrationSourceCaptureHandler exposes only this exact authenticated
// source-capture operation. Products supply their actual service quiesce
// adapter and route this method before ordinary mutation admission. A valid
// response still confers no stop, fence, conversion or serving permission.
func AdminMigrationSourceCaptureHandler(a *Authority, service string, quiesce MigrationQuiesceFunc) cluster.RPCHandler {
	return func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		var zero MigrationSourceCapture
		if !hasPrincipalRole(principal, "admin") {
			return zero, cluster.Error(cluster.CodePermissionDenied, "source capture requires admin role")
		}
		if method != MethodMigrationCaptureSource {
			return zero, cluster.Error(cluster.CodeNotFound, "unknown source capture method")
		}
		request, err := DecodeMigrationSourceCaptureRequest(raw)
		if err != nil {
			return zero, cluster.Error(cluster.CodeInvalidArgument, "invalid bounded canonical source capture request")
		}
		if !validFirstStartAuthorityService(service) || request.AuthorityService != service {
			return zero, cluster.Error(cluster.CodeInvalidArgument, "source capture service differs")
		}
		if a == nil || quiesce == nil {
			return zero, cluster.Error(cluster.CodeUnavailable, "source capture owner/quiesce unavailable")
		}
		result, err := a.CaptureMigrationSource(ctx, request, quiesce)
		if err != nil {
			return zero, migrationRPCError(err)
		}
		return result, nil
	}
}
