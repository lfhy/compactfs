package server

import (
	"context"
	"encoding/json"
	"sync/atomic"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// metaProductInitialization is immutable and published with the actual Files
// owner only after FenceAll, BindAuthorityIdentity and openNamespaceServices
// succeed. It cannot be reconstructed from Authority Active or historical
// Complete. Retirement revokes the containing pointer before draining owners.
type metaProductInitialization struct {
	generation    metaServiceGeneration
	life, service context.Context
}

// capture reads only this owner and the live generation supplied inside the
// existing Authority verification window. It must never enter a Gate, sample
// Authority.Status, take a service lock, or perform network/file operations.
func (p *metaPublishedFiles) captureInitialization(ctx context.Context, active *atomic.Pointer[metaPublishedFiles], window cm.ProductInitializationWindow) (cm.ProductInitializationOwner, error) {
	unavailable := func() (cm.ProductInitializationOwner, error) {
		return cm.ProductInitializationOwner{}, cluster.Error(cluster.CodeUnavailable, "Meta product initialization owner unavailable or changed")
	}
	if err := ctx.Err(); err != nil {
		return cm.ProductInitializationOwner{}, err
	}
	if p == nil || active == nil || active.Load() != p || p.files == nil || p.initialization == nil {
		return unavailable()
	}
	record := p.initialization
	if record.life == nil || record.service == nil || record.life.Err() != nil || record.service.Err() != nil {
		return unavailable()
	}
	if err := record.generation.check(window.Live); err != nil {
		return unavailable()
	}
	expected := record.generation.expected
	owner := cm.ProductInitializationOwner{
		Version: cm.ProductInitializationCaptureVersion, AuthorityService: "meta",
		ClusterID: expected.ClusterID, NodeID: expected.NodeID, Incarnation: expected.Incarnation,
		Epoch: expected.Epoch, Term: expected.Term, Activation: expected.Activation,
		MetaFenceAll: true, MetaAuthorityBound: true, MetaServicesOpened: true,
	}
	if err := ctx.Err(); err != nil {
		return cm.ProductInitializationOwner{}, err
	}
	if active.Load() != p || record.life.Err() != nil || record.service.Err() != nil {
		return unavailable()
	}
	return owner, nil
}

// The request owns one captured pointer across BOTH same-window observations.
// A replacement owner cannot satisfy this request even in the same generation.
func newMetaProductInitializationHandler(authority *cm.Authority, active *atomic.Pointer[metaPublishedFiles]) cluster.RPCHandler {
	return func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		var published *metaPublishedFiles
		if active != nil {
			published = active.Load()
		}
		observer := func(call context.Context, _ cluster.Principal, window cm.ProductInitializationWindow) (cm.ProductInitializationOwner, error) {
			return published.captureInitialization(call, active, window)
		}
		handler := cm.AdminProductInitializationCaptureHandler(authority, "meta", observer)
		if method == cm.MethodMigrationCaptureInitEffects {
			handler = cm.AdminProductInitializationEffectsHandler(authority, "meta", observer)
		} else if method == cm.MethodMigrationCaptureInitTransition {
			handler = cm.AdminProductInitializationTransitionHandler(authority, "meta", observer)
		}
		return handler(ctx, principal, method, raw)
	}
}
