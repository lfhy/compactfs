package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
)

type accountCache struct {
	operations     sync.RWMutex
	pendingWriters atomic.Int64
	reconcile      func(context.Context) error
	mu             sync.RWMutex
	refresh        sync.Mutex
	client         *clusterauth.Client
	cfg            cluster.Config
	sequence       uint64
	revisions      map[string]cluster.CredentialRevocation
	policies       map[string]clusterauth.NamespacePolicy
	http           *http.Client
	transport      *http.Transport
}

// Begin holds user admission through the final metadata mutation. A confirmed
// revocation waits for this ownership to drain before acknowledging its barrier.
func (a *accountCache) Begin(ctx context.Context, p cluster.Principal) (func(), error) {
	user := false
	for _, role := range p.Roles {
		user = user || role == "client" || role == "reader"
	}
	if !user {
		return func() {}, nil
	}
	for a.pendingWriters.Load() > 0 || !a.operations.TryRLock() {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	if err := a.Authorize(ctx, p); err != nil {
		a.operations.RUnlock()
		return nil, err
	}
	return a.operations.RUnlock, nil
}

func (a *accountCache) exclusive(ctx context.Context) (func(), error) {
	a.pendingWriters.Add(1)
	for !a.operations.TryLock() {
		select {
		case <-ctx.Done():
			a.pendingWriters.Add(-1)
			return nil, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	return func() { a.operations.Unlock(); a.pendingWriters.Add(-1) }, nil
}

func (c *Command) accountClient(cfg cluster.Config) (*clusterauth.Client, error) {
	endpoint := c.authServer
	if endpoint == "" {
		endpoint = clusterruntime.GatewayDefault(c.gatewayOptions)
	}
	return clusterauth.NewClient(clusterauth.ClientConfig{Endpoint: endpoint, RPC: cluster.RPCClientConfig{ClusterID: cfg.ClusterID, AccessKeyID: cfg.ReplicaAccessKeyID, SecretAccessKey: cfg.ReplicaSecretAccessKey}, Epoch: cfg.AuthEpoch, Incarnation: cfg.Incarnation})
}

func (c *Command) openAccounts(ctx context.Context, cfg cluster.Config) (*accountCache, error) {
	if !c.externalAuth {
		return nil, nil
	}
	client, err := c.accountClient(cfg)
	if err != nil {
		return nil, err
	}
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	a := &accountCache{client: client, cfg: cfg, revisions: map[string]cluster.CredentialRevocation{}, policies: map[string]clusterauth.NamespacePolicy{}, transport: t, http: &http.Client{Transport: t, Timeout: 5 * time.Second}}
	if err = a.Refresh(ctx); err != nil {
		a.Close()
		return nil, err
	}
	return a, nil
}

func (a *accountCache) Close() error { a.transport.CloseIdleConnections(); return a.client.Close() }

func (a *accountCache) Refresh(ctx context.Context) error {
	a.refresh.Lock()
	defer a.refresh.Unlock()
	policies, err := a.client.Catalog(ctx)
	if err != nil {
		return err
	}
	for {
		a.mu.RLock()
		since := a.sequence
		a.mu.RUnlock()
		page, err := a.client.Revocations(ctx, since)
		if err != nil {
			return err
		}
		if len(page) == 0 {
			break
		}
		a.mu.Lock()
		for _, e := range page {
			if e.Sequence <= a.sequence {
				a.mu.Unlock()
				return errors.New("Auth revocation feed moved backwards")
			}
			a.revisions[e.AK] = cluster.CredentialRevocation{Sequence: e.Sequence, AK: e.AK, Revision: e.Revision, Disabled: e.Disabled}
			a.sequence = e.Sequence
		}
		a.mu.Unlock()
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.policies = map[string]clusterauth.NamespacePolicy{}
	for _, p := range policies {
		a.policies[p.ID] = p
	}
	return nil
}

func (a *accountCache) Authorize(ctx context.Context, p cluster.Principal) error {
	user := false
	for _, r := range p.Roles {
		user = user || r == "client" || r == "reader"
	}
	a.mu.RLock()
	policy, known := a.policies[p.NamespaceID]
	r, revoked := a.revisions[p.AccessKeyID]
	a.mu.RUnlock()
	if user && !known {
		// A newly created account may be used before the periodic refresh tick.
		if err := a.Refresh(ctx); err != nil {
			return err
		}
		a.mu.RLock()
		policy, known = a.policies[p.NamespaceID]
		r, revoked = a.revisions[p.AccessKeyID]
		a.mu.RUnlock()
	}
	if revoked && (r.Disabled || p.Revision < r.Revision) {
		return cluster.Error(cluster.CodeUnauthenticated, "credential revoked")
	}
	if user && (!known || policy.Disabled) {
		return cluster.Error(cluster.CodePermissionDenied, "namespace disabled")
	}
	return nil
}

func (a *accountCache) Catalog() map[string]string {
	a.mu.RLock()
	defer a.mu.RUnlock()
	result := map[string]string{}
	for id, p := range a.policies {
		result[p.Name] = id
	}
	return result
}

func (a *accountCache) Policy(id string) (clusterauth.NamespacePolicy, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	p, ok := a.policies[id]
	return p, ok
}

func (a *accountCache) SyncNode(ctx context.Context, node cluster.NodeRegistration) error {
	entries, _ := a.revocationSnapshot()
	return a.syncNode(ctx, node, entries)
}

func (a *accountCache) revocationSnapshot() ([]cluster.CredentialRevocation, uint64) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	entries := make([]cluster.CredentialRevocation, 0, len(a.revisions))
	for _, r := range a.revisions {
		entries = append(entries, r)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Sequence < entries[j].Sequence })
	return entries, a.sequence
}

func (a *accountCache) syncNode(ctx context.Context, node cluster.NodeRegistration, entries []cluster.CredentialRevocation) error {
	keys, ok := a.cfg.NodeKeys[node.NodeID]
	if !ok || len(node.Endpoints) != 1 {
		return errors.New("registered node and own endpoint required")
	}
	state := cluster.AuthorityGateState{Version: cluster.ProtocolVersion, ClusterID: a.cfg.ClusterID, NodeID: node.NodeID, Epoch: a.cfg.AuthEpoch, Incarnation: a.cfg.Incarnation}
	if err := cluster.InstallAuthorityGate(ctx, a.http, node.Endpoints[0], keys, state); err != nil {
		return err
	}
	for start := 0; start < len(entries); start += 1000 {
		end := start + 1000
		if end > len(entries) {
			end = len(entries)
		}
		if err := cluster.InstallRevocations(ctx, a.http, node.Endpoints[0], keys, state, entries[start:end]); err != nil {
			return err
		}
	}
	// An empty feed still requires a protocol/generation acknowledgement.
	if len(entries) == 0 {
		return cluster.InstallRevocations(ctx, a.http, node.Endpoints[0], keys, state, nil)
	}
	return nil
}

func (a *accountCache) Handler(registry *cluster.Registry, next cluster.RPCHandler) cluster.RPCHandler {
	return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if method == "authority.revocations.sync" {
			admin := false
			for _, role := range p.Roles {
				admin = admin || role == "admin"
			}
			if !admin {
				return nil, cluster.Error(cluster.CodePermissionDenied, "admin required")
			}
			unlock, err := a.exclusive(ctx)
			if err != nil {
				return nil, err
			}
			defer unlock()
			if err := a.Refresh(ctx); err != nil {
				return nil, err
			}
			if a.reconcile != nil {
				if err := a.reconcile(ctx); err != nil {
					return nil, err
				}
			}
			entries, seq := a.revocationSnapshot()
			for _, id := range a.cfg.DataNodeIDs {
				n, ok := registry.Lookup(id)
				if !ok {
					return nil, fmt.Errorf("Data %s unavailable; revocation not fully acknowledged", id)
				}
				if err := a.syncNode(ctx, n, entries); err != nil {
					return nil, err
				}
			}
			for _, n := range registry.Nodes() {
				if err := a.syncNode(ctx, n, entries); err != nil {
					return nil, err
				}
			}
			return struct{ Sequence uint64 }{seq}, nil
		}
		if method == "node.register" || method == "node.heartbeat" {
			var n cluster.NodeRegistration
			nodeRole := false
			for _, r := range p.Roles {
				nodeRole = nodeRole || r == "node"
			}
			if json.Unmarshal(raw, &n) != nil || !nodeRole || n.NodeID != p.ID || len(n.Endpoints) != 1 {
				return nil, cluster.Error(cluster.CodePermissionDenied, "node identity required")
			}
			if _, err := conf.NormalizeBaseURL(n.Endpoints[0], false); err != nil {
				return nil, err
			}
			if err := a.SyncNode(ctx, n); err != nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "node revocation gate not acknowledged")
			}
		}
		return next(ctx, p, method, raw)
	}
}
