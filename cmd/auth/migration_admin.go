package auth

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// authMigrationAdmin binds the authenticated Authority fence to the local
// Auth catalog mutation barrier. The barrier is process-local evidence only;
// the Authority handler still performs the quorum barrier and native
// watermark validation before persisting the migration fence.
func authMigrationAdmin(authority *cm.Authority, server func() *clusterauth.Server) cluster.RPCHandler {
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
	return cm.AdminMigrationHandlerWithQuiesce(authority, quiesce)
}
