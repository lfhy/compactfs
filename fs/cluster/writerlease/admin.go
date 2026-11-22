package writerlease

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/authority"
)

const (
	MethodRevoke = "writerlease.revoke"
	MethodFence  = "writerlease.fence"
	MethodList   = "writerlease.list"
)

// ListRequest is the authenticated diagnostic query shared by the RPC handler
// and command-line client. Limit is a one-page cap, not a pagination cursor.
type ListRequest struct {
	Selector Selector `json:"selector,omitempty"`
	Limit    int      `json:"limit,omitempty"`
}

// AdminHandler exposes the authenticated product control surface. The caller
// must hold the admin role; the filesystem router only forwards the prefix and
// does not grant volume-client authority to these methods.
func AdminHandler(manager *Manager) cluster.RPCHandler {
	return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if !hasRole(p, "admin") {
			return nil, cluster.Error(cluster.CodePermissionDenied, "writer lease administration requires admin")
		}
		if manager == nil {
			return nil, cluster.Error(cluster.CodeUnavailable, "durable writer leases are unavailable")
		}
		switch method {
		case MethodRevoke:
			var request RevokeRequest
			if err := json.Unmarshal(raw, &request); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid writer lease revoke request")
			}
			if request.ID != "" && (request.Epoch == 0 || request.Fence == 0) {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "exact writer lease revoke requires ID, epoch and fence")
			}
			reason, err := actorReason(p, request.Reason)
			if err != nil {
				return nil, leaseRPCError(err)
			}
			request.Reason = reason
			result, err := manager.RevokeSelection(ctx, request)
			return result, leaseRPCError(err)
		case MethodFence:
			var request FenceRequest
			if err := json.Unmarshal(raw, &request); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid writer lease fence request")
			}
			if request.ExpectedFence == 0 {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "writer lease fence requires the observed generation")
			}
			reason, err := actorReason(p, request.Reason)
			if err != nil {
				return nil, leaseRPCError(err)
			}
			result, err := manager.FenceExpected(ctx, request.ExpectedFence, reason)
			return result, leaseRPCError(err)
		case MethodList:
			var request ListRequest
			if err := json.Unmarshal(raw, &request); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid writer lease list request")
			}
			result, err := manager.List(ctx, request.Selector, request.Limit)
			return result, leaseRPCError(err)
		default:
			return nil, cluster.Error(cluster.CodeNotFound, "unknown writer lease method")
		}
	}
}

func hasRole(p cluster.Principal, role string) bool {
	for _, current := range p.Roles {
		if current == role {
			return true
		}
	}
	return false
}

func actorReason(p cluster.Principal, reason string) (string, error) {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return "", fmt.Errorf("%w: reason required", ErrInvalid)
	}
	prefix := "admin " + p.ID + ": "
	if len(prefix)+len(reason) > MaxReasonBytes {
		return "", fmt.Errorf("%w: actor and reason exceed %d bytes", ErrInvalid, MaxReasonBytes)
	}
	return prefix + reason, nil
}

func leaseRPCError(err error) error {
	if err == nil {
		return nil
	}
	var remote *cluster.RPCError
	if errors.As(err, &remote) {
		return remote
	}
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	case errors.Is(err, ErrInvalid):
		return cluster.Error(cluster.CodeInvalidArgument, err.Error())
	case errors.Is(err, ErrStale):
		return cluster.Error(cluster.CodeConflict, err.Error())
	case errors.Is(err, ErrConflict):
		return cluster.Error(cluster.CodeConflict, err.Error())
	case errors.Is(err, ErrCapacity):
		return cluster.Error(cluster.CodeResourceExhausted, err.Error())
	case errors.Is(err, authority.ErrNotLeader), errors.Is(err, authority.ErrNotReady), errors.Is(err, authority.ErrIndeterminate), errors.Is(err, authority.ErrClosed):
		return cluster.Error(cluster.CodeUnavailable, err.Error())
	default:
		return cluster.Error(cluster.CodeInternal, err.Error())
	}
}
