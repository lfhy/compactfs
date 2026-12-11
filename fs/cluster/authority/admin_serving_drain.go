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
	// MethodServingDrainBeginMember records a pre-serving exclusion for a
	// healthy follower. It is reached only through the authenticated Meta-to-Meta
	// forwarding path and binds the target's exact applied status before the
	// leader proposes the per-member record.
	MethodServingDrainBeginMember = "authority.serving_drain.begin_member"
	// MethodServingDrainBeginMemberUnderMigration records a pre-serving
	// exclusion for a healthy follower after an operator-held migration fence
	// has retired serving. It is an internal Meta-to-Meta method: the contacted
	// follower proves it applied the exact hold before forwarding its status.
	MethodServingDrainBeginMemberUnderMigration = "authority.serving_drain.begin_member_under_migration"
	// MethodServingDrainBeginUnderMigration records a drain for a member whose
	// serving generation was already retired by an operator-held migration
	// fence. The request names the exact applied hold; the contacted leader
	// resolves the fence and operation from its applied state.
	MethodServingDrainBeginUnderMigration = "authority.serving_drain.begin_under_migration"
	// MethodServingDrainStatus reads the local applied active-drain set. It is
	// a diagnostic view on the contacted process, not a linearized quorum read.
	MethodServingDrainStatus = "authority.serving_drain.status"
	// MethodServingDrainStatusQuorum runs the same read through
	// Authority.ViewBarrier. The callback therefore observes a fresh quorum
	// barrier and one stable applied cut from the contacted leader; this method
	// remains read-only with respect to serving/migration state.
	MethodServingDrainStatusQuorum = "authority.serving_drain.status_quorum"
	// MethodServingDrainEnd clears exactly one named member/id/epoch pair.
	MethodServingDrainEnd = "authority.serving_drain.end"
	// MethodServingDrainEndUnderMigration clears exactly one named
	// member/id/epoch pair while the stable leader is retired by the exact
	// applied migration hold. It never clears the hold or reactivates serving.
	MethodServingDrainEndUnderMigration = "authority.serving_drain.end_under_migration"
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

// ServingDrainEndUnderMigrationRequest binds the exact held migration to the
// exact active drain record. The server resolves the fence digest from its own
// applied state; callers cannot supply or override it.
type ServingDrainEndUnderMigrationRequest struct {
	MigrationID string `json:"migration_id"`
	Token       string `json:"token"`
	NodeID      string `json:"node_id"`
	ID          string `json:"id"`
	Epoch       uint64 `json:"epoch"`
}

// ServingDrainBeginRequest distinguishes a direct leader-self drain from a
// follower pre-serving exclusion. The zero value is the legacy empty request.
type ServingDrainBeginRequest struct {
	Follower bool `json:"follower,omitempty"`
}

// ServingDrainBeginUnderMigrationRequest names the applied migration hold that
// retired the contacted member's serving generation. The server resolves the
// immutable fence and operation from its applied state; it never accepts a
// caller-supplied fence digest or status snapshot.
type ServingDrainBeginUnderMigrationRequest struct {
	MigrationID string `json:"migration_id"`
	Token       string `json:"token"`
	// Follower requests the drain of the contacted healthy follower rather
	// than the serving leader. The follower must have applied the exact hold;
	// it forwards its immutable status to the leader, which revalidates both.
	Follower bool `json:"follower,omitempty"`
}

// ServingDrainBeginMemberRequest is the internal leader-side request used by
// the follower forwarding path. It carries the target's applied status; the
// Authority revalidates the exact leader term, cluster/engine/epoch, applied
// prefix and current voter membership before proposing a record.
type ServingDrainBeginMemberRequest struct {
	Target Status `json:"target"`
}

// ServingDrainBeginMemberUnderMigrationRequest is the internal leader-side
// request for a follower exclusion under an exact applied migration hold. The
// migration id/token are re-read from the leader's applied fence; the target
// status is the snapshot that the follower verified against its own hold.
type ServingDrainBeginMemberUnderMigrationRequest struct {
	MigrationID string `json:"migration_id"`
	Token       string `json:"token"`
	Target      Status `json:"target"`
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
			var request ServingDrainBeginRequest
			if err := decodeMigrationObject(raw, &request); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid serving drain begin request")
			}
			if request.Follower {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "follower serving drain begin must be sent to the target follower")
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
		case MethodServingDrainBeginMember:
			if a == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "authority serving drain service is unavailable")
			}
			var request ServingDrainBeginMemberRequest
			if err := decodeMigrationObject(raw, &request); err != nil || request.Target.NodeID == "" {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid follower serving drain begin request")
			}
			drain, err := a.BeginServingDrainForMember(ctx, request.Target)
			result := ServingDrainAdminResult{Status: a.Status(), Drains: activeServingDrainList(a.ServingDrains())}
			if err == nil {
				copy := drain
				result.Drain = &copy
			}
			return result, servingDrainAdminError(err)
		case MethodServingDrainBeginMemberUnderMigration:
			if a == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "authority serving drain service is unavailable")
			}
			var request ServingDrainBeginMemberUnderMigrationRequest
			if err := decodeMigrationObject(raw, &request); err != nil || request.MigrationID == "" || request.Token == "" || request.Target.NodeID == "" {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid follower serving drain begin-under-migration request")
			}
			_, operation, _, err := a.MigrationFencedOperation(request.MigrationID, request.Token)
			result := ServingDrainAdminResult{Status: a.Status(), Drains: activeServingDrainList(a.ServingDrains())}
			if err != nil {
				return result, servingDrainAdminError(err)
			}
			drain, err := a.BeginServingDrainForMemberUnderMigration(ctx, operation, request.Target)
			result.Status = a.Status()
			result.Drains = activeServingDrainList(a.ServingDrains())
			if err == nil {
				copy := drain
				result.Drain = &copy
			}
			return result, servingDrainAdminError(err)
		case MethodServingDrainBeginUnderMigration:
			if a == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "authority serving drain service is unavailable")
			}
			var request ServingDrainBeginUnderMigrationRequest
			if err := decodeMigrationObject(raw, &request); err != nil || request.MigrationID == "" || request.Token == "" {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid serving drain begin-under-migration request")
			}
			if request.Follower {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "follower serving drain under migration must be sent to the target follower")
			}
			_, operation, evidence, err := a.MigrationFencedOperation(request.MigrationID, request.Token)
			result := ServingDrainAdminResult{Status: a.Status(), Drains: activeServingDrainList(a.ServingDrains())}
			if err != nil {
				return result, servingDrainAdminError(err)
			}
			drain, err := a.BeginServingDrainUnderMigration(ctx, operation, evidence)
			result.Status = a.Status()
			result.Drains = activeServingDrainList(a.ServingDrains())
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
		case MethodServingDrainStatusQuorum:
			if a == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "authority serving drain service is unavailable")
			}
			if err := requireEmptyObject(raw); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "exactly one empty quorum serving drain status request required")
			}
			var result ServingDrainAdminResult
			err := a.ViewBarrier(ctx, func(status Status) error {
				// ViewBarrier serializes this callback with FSM apply and retains
				// the fresh quorum read. The drain set is read in that same window.
				result.Status = status
				result.Drains = activeServingDrainList(a.ServingDrains())
				return nil
			})
			return result, servingDrainAdminError(err)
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
		case MethodServingDrainEndUnderMigration:
			if a == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "authority serving drain service is unavailable")
			}
			var request ServingDrainEndUnderMigrationRequest
			if err := decodeMigrationObject(raw, &request); err != nil || request.MigrationID == "" || request.Token == "" || request.NodeID == "" || request.ID == "" || request.Epoch == 0 {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid serving drain end-under-migration request")
			}
			_, operation, _, err := a.MigrationFencedOperation(request.MigrationID, request.Token)
			result := ServingDrainAdminResult{Status: a.Status(), Drains: activeServingDrainList(a.ServingDrains())}
			if err != nil {
				return result, servingDrainAdminError(err)
			}
			err = a.EndServingDrainUnderMigration(ctx, operation, request.NodeID, request.ID, request.Epoch)
			result.Status = a.Status()
			result.Drains = activeServingDrainList(a.ServingDrains())
			return result, servingDrainAdminError(err)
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
		errors.Is(err, ErrServingDrainMismatch),
		errors.Is(err, ErrMigrationOperationNotFound),
		errors.Is(err, ErrMigrationOperationHeld),
		errors.Is(err, ErrMigrationMismatch),
		errors.Is(err, ErrMigrationEvidenceUnavailable):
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
