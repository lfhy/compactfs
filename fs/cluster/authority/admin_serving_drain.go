package authority

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/lfhy/compactfs/fs/cluster"
)

const (
	// MethodServingDrainBegin records the contacted member's current serving
	// generation as drained. The product assembly supplies the owner barrier;
	// Authority alone never invents quiesce evidence.
	MethodServingDrainBegin = "authority.serving_drain.begin"
	// MethodServingDrainStatus reads the local applied active-drain set. It is
	// a diagnostic view on the contacted process, not a linearized quorum read.
	MethodServingDrainStatus = "authority.serving_drain.status"
	// MethodServingDrainEnd clears exactly one named member/id/epoch pair.
	MethodServingDrainEnd = "authority.serving_drain.end"
)

// ServingDrainAdminResult is a diagnostic acknowledgement. Begin returns the
// exact applied record; status returns every active record; end returns the
// remaining set plus the member identity that was cleared when known.
type ServingDrainAdminResult struct {
	Status Status         `json:"status"`
	Drain  *ServingDrain  `json:"drain,omitempty"`
	Drains []ServingDrain `json:"drains,omitempty"`
}

// ServingDrainEndRequest names exactly the record an operator inspected. There
// is no "end whatever is active" form.
type ServingDrainEndRequest struct {
	NodeID string `json:"node_id"`
	ID     string `json:"id"`
	Epoch  uint64 `json:"epoch"`
}

// AdminServingDrainHandler exposes the authenticated per-member drain control
// plane. Begin is injected because only the product process owns the local
// Files barrier and backend drain; Status and End use the applied Authority
// state directly. A nil begin callback keeps inspection and clearing available
// on a control-only process after the serving owner retired.
func AdminServingDrainHandler(a *Authority, begin func(context.Context) (ServingDrain, error)) cluster.RPCHandler {
	return func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if !hasPrincipalRole(principal, "admin") {
			return nil, cluster.Error(cluster.CodePermissionDenied, "serving drain administration requires admin role")
		}
		switch method {
		case MethodServingDrainBegin:
			if err := requireEmptyObject(raw); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "exactly one empty serving drain begin request required")
			}
			if begin == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "serving drain owner barrier is unavailable")
			}
			drain, err := begin(ctx)
			result := ServingDrainAdminResult{}
			if a != nil {
				result.Status = a.Status()
				result.Drains = activeServingDrainList(a.ServingDrains())
			}
			if err == nil {
				copy := drain
				result.Drain = &copy
			}
			return result, servingDrainAdminError(err)
		case MethodServingDrainStatus:
			if a == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "authority serving drain service is unavailable")
			}
			if err := requireEmptyObject(raw); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "exactly one empty serving drain status request required")
			}
			return ServingDrainAdminResult{
				Status: a.Status(),
				Drains: activeServingDrainList(a.ServingDrains()),
			}, nil
		case MethodServingDrainEnd:
			if a == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "authority serving drain service is unavailable")
			}
			var request ServingDrainEndRequest
			if err := decodeMigrationObject(raw, &request); err != nil || request.NodeID == "" || request.ID == "" || request.Epoch == 0 {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid serving drain end request")
			}
			err := a.EndServingDrain(ctx, request.NodeID, request.ID, request.Epoch)
			return ServingDrainAdminResult{
				Status: a.Status(),
				Drains: activeServingDrainList(a.ServingDrains()),
			}, servingDrainAdminError(err)
		default:
			return nil, cluster.Error(cluster.CodeNotFound, "unknown serving drain method")
		}
	}
}

func activeServingDrainList(drains map[string]ServingDrain) []ServingDrain {
	if len(drains) == 0 {
		return nil
	}
	nodes := make([]string, 0, len(drains))
	for node := range drains {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)
	out := make([]ServingDrain, 0, len(nodes))
	for _, node := range nodes {
		out = append(out, drains[node])
	}
	return out
}

func servingDrainAdminError(err error) error {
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
	case errors.Is(err, ErrServingDrained),
		errors.Is(err, ErrServingDrainNotFound),
		errors.Is(err, ErrServingDrainMismatch):
		return cluster.Error(cluster.CodeConflict, err.Error())
	case errors.Is(err, ErrNotLeader),
		errors.Is(err, ErrNotReady),
		errors.Is(err, ErrUnstableCut),
		errors.Is(err, ErrIndeterminate),
		errors.Is(err, ErrClosed):
		return cluster.Error(cluster.CodeUnavailable, err.Error())
	default:
		return cluster.Error(cluster.CodeInternal, fmt.Sprintf("authority serving drain: %v", err))
	}
}
