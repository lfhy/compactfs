package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// methodServingDrainForward is an internal Meta-to-Meta method. A follower
// cannot sample the leader's Files owner barrier or propose a drain mutation,
// so it forwards the exact operator request once to the leader named by its
// applied Authority view. The leader revalidates the exact term and node ID
// before dispatching the ordinary admin methods. This is deliberately not a
// client-visible operation: the receiver requires the "meta" service role, and
// the forwarded request still names the original caller for audit context.
const methodServingDrainForward = "authority.serving_drain.forward"

type servingDrainForwardRequest struct {
	Method   string          `json:"method"`
	Payload  json.RawMessage `json:"payload"`
	CallerID string          `json:"caller_id,omitempty"`
	LeaderID string          `json:"leader_id"`
	Term     uint64          `json:"term"`
	Target   *cm.Status      `json:"target,omitempty"`
}

func servingDrainMutationMethod(method string) bool {
	switch method {
	case cm.MethodServingDrainBegin, cm.MethodServingDrainBeginUnderMigration, cm.MethodServingDrainEnd:
		return true
	default:
		return false
	}
}

// newMetaServingDrainForwarder wraps a Meta control handler. Serving-drain
// mutations received by a follower are sent exactly once to the leader
// endpoint from the static consensus member table. Status remains the
// contacted process's applied view; non-drain methods pass through unchanged.
// A transport failure is returned to the caller without replay, so an operator
// must query status before deciding whether the mutation applied.
func newMetaServingDrainForwarder(cfg cluster.Config, status func() cm.Status, next cluster.RPCHandler) cluster.RPCHandler {
	endpoints := make(map[string]string)
	if cfg.Consensus != nil {
		for _, member := range cfg.Consensus.Members {
			if member.ID == "" || member.Endpoint == "" {
				continue
			}
			endpoint, err := clusterruntime.ControlEndpoint(member.Endpoint)
			if err != nil {
				continue
			}
			endpoints[member.ID] = endpoint
		}
	}
	return func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if !servingDrainMutationMethod(method) || status == nil {
			return next(ctx, principal, method, raw)
		}
		current := status()
		if current.Role == cm.Leader {
			return next(ctx, principal, method, raw)
		}
		if current.LeaderID == "" || current.Term == 0 {
			return nil, cluster.Error(cluster.CodeUnavailable, "serving drain forward requires a known leader term")
		}
		endpoint, ok := endpoints[current.LeaderID]
		if !ok {
			return nil, cluster.Error(cluster.CodeUnavailable, fmt.Sprintf("serving drain forward has no configured endpoint for leader %q", current.LeaderID))
		}
		var target *cm.Status
		if method == cm.MethodServingDrainBegin {
			var begin cm.ServingDrainBeginRequest
			if err := decodeServingDrainForward(raw, &begin); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid serving drain begin request")
			}
			if begin.Follower {
				if current.Role != cm.Follower || !current.Ready || current.Active || current.NodeID == "" || !current.VotingReady || current.Pending ||
					current.Term == 0 || current.LeaderID == "" || current.Last < current.Committed || current.Committed < current.Applied {
					return nil, cluster.Error(cluster.CodeUnavailable, "follower serving drain requires a healthy applied follower")
				}
				copy := current
				target = &copy
			}
		}
		request := servingDrainForwardRequest{
			Method: method, Payload: append(json.RawMessage(nil), raw...), CallerID: principal.ID,
			LeaderID: current.LeaderID, Term: current.Term, Target: target,
		}
		// The RPC server identity is the deployment's MetaNodeID, which is not
		// necessarily the Authority member ID. The endpoint is selected from
		// the static consensus table and the receiver validates the exact
		// LeaderID/Term against its applied status, so the transport handshake
		// does not impose a second, potentially different identity field.
		rpc, err := cluster.DialRPC(ctx, endpoint, cluster.RPCClientConfig{
			ClusterID:   cfg.ClusterID,
			AccessKeyID: cfg.ReplicaAccessKeyID, SecretAccessKey: cfg.ReplicaSecretAccessKey,
			MaxMessageBytes: 64 << 20,
		})
		if err != nil {
			return nil, cluster.Error(cluster.CodeUnavailable, fmt.Sprintf("serving drain forward to leader %q: %v", current.LeaderID, err))
		}
		defer rpc.Close()
		var result cm.ServingDrainAdminResult
		if err := rpc.Call(ctx, methodServingDrainForward, request, &result); err != nil {
			return nil, err
		}
		return result, nil
	}
}

// handleServingDrainForward is installed on the leader-side migration admin
// router. The request is accepted only from a "meta" service identity and only
// after its named leader ID and term equal the local applied Authority status.
// The synthetic admin principal carries the original caller for audit context;
// the underlying Authority still checks its exact applied drain identity.
func handleServingDrainForward(ctx context.Context, principal cluster.Principal, raw json.RawMessage, authority *cm.Authority, servingDrain cluster.RPCHandler) (any, error) {
	if !principalHasRole(principal, "meta") {
		return nil, cluster.Error(cluster.CodePermissionDenied, "serving drain forward requires the meta service role")
	}
	if authority == nil {
		return nil, cluster.Error(cluster.CodeUnavailable, "Authority serving drain service is unavailable")
	}
	var request servingDrainForwardRequest
	if err := decodeServingDrainForward(raw, &request); err != nil || !servingDrainMutationMethod(request.Method) || request.LeaderID == "" || request.Term == 0 {
		return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid serving drain forward request")
	}
	current := authority.Status()
	if current.Role != cm.Leader || current.NodeID == "" || request.LeaderID != current.NodeID || request.Term != current.Term {
		return nil, cluster.Error(cluster.CodeUnavailable, "serving drain forward target is not the exact leader term")
	}
	forwarded := cluster.Principal{ID: "forwarded:" + request.CallerID, Roles: []string{"admin"}}
	if request.Target != nil {
		if request.Method != cm.MethodServingDrainBegin {
			return nil, cluster.Error(cluster.CodeInvalidArgument, "serving drain target is only valid for begin")
		}
		var begin cm.ServingDrainBeginRequest
		if err := decodeServingDrainForward(request.Payload, &begin); err != nil || !begin.Follower {
			return nil, cluster.Error(cluster.CodeInvalidArgument, "follower serving drain forward requires the follower begin flag")
		}
		payload, err := json.Marshal(cm.ServingDrainBeginMemberRequest{Target: *request.Target})
		if err != nil {
			return nil, err
		}
		return servingDrain(ctx, forwarded, cm.MethodServingDrainBeginMember, payload)
	}
	return servingDrain(ctx, forwarded, request.Method, request.Payload)
}

func principalHasRole(principal cluster.Principal, role string) bool {
	for _, current := range principal.Roles {
		if current == role {
			return true
		}
	}
	return false
}

func decodeServingDrainForward(raw json.RawMessage, value any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return errors.New("serving drain forward request must contain exactly one JSON value")
	}
	return nil
}
