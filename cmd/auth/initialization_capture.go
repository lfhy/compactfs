package auth

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// Each record belongs to this Run's native owner and one successful activation
// callback. Only Authority publishes the following activation serial; recording
// callback success alone cannot establish Active or authorize serving.
type authInitializationGeneration struct {
	owner    *clusterauth.Server
	expected cm.Status
}

type authInitializationOwner struct {
	server *clusterauth.Server
	life   context.Context
	ready  atomic.Pointer[authInitializationGeneration]
}

func (o *authInitializationOwner) publish(incoming cm.Status) error {
	if err := o.life.Err(); err != nil {
		return err
	}
	if o.server == nil || incoming.Term == 0 || incoming.Activation == ^uint64(0) {
		return fmt.Errorf("%w: Auth bootstrap generation unavailable", cm.ErrNotReady)
	}
	incoming.Activation++
	incoming.DomainApplied = nil // immutable identity/generation only
	o.ready.Store(&authInitializationGeneration{owner: o.server, expected: incoming})
	return nil
}

func (o *authInitializationOwner) revoke() { o.ready.Store(nil) }

func (o *authInitializationOwner) observe(ctx context.Context, p cluster.Principal, window cm.ProductInitializationWindow, record *authInitializationGeneration) (cm.ProductInitializationOwner, error) {
	var zero cm.ProductInitializationOwner
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := o.life.Err(); err != nil {
		return zero, err
	}
	if record == nil || record.owner != o.server || o.ready.Load() != record {
		return zero, cm.ErrNotReady
	}
	want, live := record.expected, window.Live
	if !live.Ready || !live.Active || live.Pending || live.FenceID != "" || live.Role != cm.Leader ||
		live.ClusterID != want.ClusterID || live.NodeID != want.NodeID || live.PeerNodeID != want.PeerNodeID ||
		live.Incarnation != want.Incarnation || live.Epoch != want.Epoch || live.Term != want.Term || live.Activation != want.Activation {
		return zero, fmt.Errorf("%w: Auth bootstrap activation changed", cm.ErrNotReady)
	}
	native, err := o.server.ReadInitializationCaptureState(ctx, p)
	if err != nil {
		return zero, err
	}
	applied, registered := live.DomainApplied["auth"]
	if !registered || native.ClusterID != live.ClusterID || native.Epoch != live.Epoch || native.Incarnation != live.Incarnation || native.Sequence != applied {
		return zero, fmt.Errorf("%w: Auth initialization native cut differs", cm.ErrDiverged)
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := o.life.Err(); err != nil {
		return zero, err
	}
	if o.ready.Load() != record {
		return zero, cm.ErrNotReady
	}
	return cm.ProductInitializationOwner{Version: cm.ProductInitializationCaptureVersion, AuthorityService: "auth", ClusterID: live.ClusterID, NodeID: live.NodeID,
		Incarnation: live.Incarnation, Epoch: live.Epoch, Term: live.Term, Activation: live.Activation, AuthBootstrapped: true}, nil
}

// Bind the exact immutable record once per RPC, so both Authority-window
// observations reject retirement/replacement even when another record has the
// same fields. The shared handler owns strict decoding and admin admission.
func authInitializationCaptureHandler(a *cm.Authority, owner *authInitializationOwner) cluster.RPCHandler {
	return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		record := owner.ready.Load()
		observer := func(ctx context.Context, p cluster.Principal, window cm.ProductInitializationWindow) (cm.ProductInitializationOwner, error) {
			return owner.observe(ctx, p, window, record)
		}
		handler := cm.AdminProductInitializationCaptureHandler(a, "auth", observer)
		if method == cm.MethodMigrationCaptureInitEffects {
			handler = cm.AdminProductInitializationEffectsHandler(a, "auth", observer)
		} else if method == cm.MethodMigrationCaptureInitTransition {
			handler = cm.AdminProductInitializationTransitionHandler(a, "auth", observer)
		}
		return handler(ctx, p, method, raw)
	}
}
