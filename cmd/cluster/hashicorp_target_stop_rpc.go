package clusterruntime

import (
	"context"
	"fmt"
	"strings"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// HashiCorpTargetStopRPC is an authenticated client for the target-side stop
// acceptance protocol. A successful response only confirms that the target
// validated the durable intent; a parent supervisor still owns cancel/Wait and
// post-stop inventory collection.
type HashiCorpTargetStopRPC struct {
	Endpoint string
	RPC      cluster.RPCClientConfig
}

func (c HashiCorpTargetStopRPC) Request(ctx context.Context, request cm.HashiCorpTargetStopRequest) (cm.HashiCorpTargetStopAccepted, error) {
	var accepted cm.HashiCorpTargetStopAccepted
	if ctx == nil {
		return accepted, fmt.Errorf("%w: target stop RPC context is nil", ErrMigrationRolloutState)
	}
	if err := cm.ValidateHashiCorpTargetStopRequest(request); err != nil {
		return accepted, fmt.Errorf("%w: validate target stop request: %v", ErrMigrationRolloutProof, err)
	}
	if strings.TrimSpace(c.Endpoint) == "" {
		return accepted, fmt.Errorf("%w: target stop RPC endpoint is empty", ErrMigrationRolloutState)
	}
	client, err := cluster.DialRPC(ctx, c.Endpoint, c.RPC)
	if err != nil {
		return accepted, fmt.Errorf("%w: dial target stop RPC: %v", ErrMigrationRollout, err)
	}
	defer client.Close()
	if err := client.Call(ctx, cm.MethodHashiCorpTargetStop, request, &accepted); err != nil {
		return accepted, err
	}
	if err := cm.ValidateHashiCorpTargetStopAccepted(accepted, request); err != nil {
		return accepted, fmt.Errorf("%w: validate target stop acceptance: %v", ErrMigrationRolloutProof, err)
	}
	return accepted, nil
}
