package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"
)

// NodeRegistration is an ephemeral lease, not a durable replica record. An
// expired node is excluded from placement; existing replica identities remain
// in the storage index until an explicit repair changes them.
type NodeRegistration struct {
	NodeID               string    `json:"node_id"`
	Region               string    `json:"region,omitempty"`
	StorageIncarnation   string    `json:"storage_incarnation"`
	Endpoints            []string  `json:"endpoints"`
	PublicEndpoints      []string  `json:"public_endpoints,omitempty"`
	Capabilities         []string  `json:"capabilities,omitempty"`
	CapacityBytes        uint64    `json:"capacity_bytes,omitempty"`
	UsedBytes            uint64    `json:"used_bytes,omitempty"`
	Weight               float64   `json:"weight,omitempty"`
	Draining             bool      `json:"draining,omitempty"`
	Expires              time.Time `json:"expires"`
	AuthorityEpoch       uint64    `json:"authority_epoch,omitempty"`
	AuthorityIncarnation string    `json:"authority_incarnation,omitempty"`
}

type Registry struct {
	mu      sync.Mutex
	ttl     time.Duration
	nodes   map[string]NodeRegistration
	changed chan struct{}
}

func NewRegistry(ttl time.Duration) (*Registry, error) {
	if ttl == 0 {
		ttl = 30 * time.Second
	}
	if ttl <= 0 {
		return nil, errors.New("registry lease must be positive")
	}
	return &Registry{ttl: ttl, nodes: make(map[string]NodeRegistration), changed: make(chan struct{})}, nil
}

func cloneNode(n NodeRegistration) NodeRegistration {
	n.Endpoints = append([]string(nil), n.Endpoints...)
	n.PublicEndpoints = append([]string(nil), n.PublicEndpoints...)
	n.Capabilities = append([]string(nil), n.Capabilities...)
	return n
}
func validEndpoint(endpoint string) bool {
	u, err := url.Parse(endpoint)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" && u.User == nil && u.RawQuery == "" && u.Fragment == "" && len(endpoint) <= 4096
}
func validateNode(n NodeRegistration) error {
	if len(n.Region) > 128 || strings.TrimSpace(n.Region) != n.Region {
		return Error(CodeInvalidArgument, "invalid node region")
	}
	if n.NodeID == "" || len(n.NodeID) > 128 || strings.ContainsAny(n.NodeID, "/\\") || n.StorageIncarnation == "" || len(n.StorageIncarnation) > 256 || len(n.Endpoints) != 1 || len(n.PublicEndpoints) > 1 || len(n.Capabilities) > 32 {
		return Error(CodeInvalidArgument, "invalid node registration")
	}
	for _, endpoint := range append(append([]string(nil), n.Endpoints...), n.PublicEndpoints...) {
		if !validEndpoint(endpoint) {
			return Error(CodeInvalidArgument, "invalid node endpoint")
		}
	}
	for _, capability := range n.Capabilities {
		if capability == "" || len(capability) > 128 {
			return Error(CodeInvalidArgument, "invalid node capability")
		}
	}
	return nil
}

// Handle accepts node RPCs only from the offline identity bound to that node.
// Clients receive approved endpoints in metadata plans instead of using this
// registration API as a source of authority.
func (r *Registry) Handle(_ context.Context, p Principal, method string, raw json.RawMessage) (any, error) {
	allowed := false
	for _, role := range p.Roles {
		if role == "node" {
			allowed = true
		}
	}
	if !allowed {
		return nil, Error(CodePermissionDenied, "node identity required")
	}
	switch method {
	case "node.register", "node.heartbeat":
		var n NodeRegistration
		if err := json.Unmarshal(raw, &n); err != nil {
			return nil, Error(CodeInvalidArgument, "invalid node registration")
		}
		if n.NodeID != p.ID {
			return nil, Error(CodePermissionDenied, "node identity mismatch")
		}
		if err := validateNode(n); err != nil {
			return nil, err
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		if _, exists := r.nodes[n.NodeID]; !exists && len(r.nodes) >= 1024 {
			return nil, Error(CodeResourceExhausted, "node registry full")
		}
		n.Expires = time.Now().Add(r.ttl)
		r.nodes[n.NodeID] = cloneNode(n)
		close(r.changed)
		r.changed = make(chan struct{})
		return n, nil
	case "node.list":
		return r.Nodes(), nil
	default:
		return nil, Error(CodeNotFound, "unknown node method")
	}
}

func (r *Registry) Nodes() []NodeRegistration {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	nodes := make([]NodeRegistration, 0, len(r.nodes))
	for _, n := range r.nodes {
		if now.Before(n.Expires) {
			nodes = append(nodes, cloneNode(n))
		}
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].NodeID < nodes[j].NodeID })
	return nodes
}
func (r *Registry) Lookup(nodeID string) (NodeRegistration, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n, ok := r.nodes[nodeID]
	return cloneNode(n), ok && time.Now().Before(n.Expires)
}
func (r *Registry) WaitNodes(ctx context.Context, count int) error {
	if count < 1 {
		return errors.New("node count must be positive")
	}
	for {
		r.mu.Lock()
		now := time.Now()
		active := 0
		for _, n := range r.nodes {
			if now.Before(n.Expires) {
				active++
			}
		}
		changed := r.changed
		r.mu.Unlock()
		if active >= count {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}
