// Package auth hosts offline identities and signs metadata-approved
// object grants without owning namespace, placement or a metadata write lease.
package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	bolt "go.etcd.io/bbolt"
)

const (
	NodeID      = "auth"
	ControlPath = "/v1/auth/control"
	// MaxIssueBatchGrants bounds signing work independently of each grant's
	// existing object, token size and lifetime limits.
	MaxIssueBatchGrants = 16
)

// Config requires a role-scoped Auth identity and a persistent state path.
// StatePath is a bbolt file held exclusively until Server.Close succeeds.
type Config struct {
	Identity  cluster.Config
	StatePath string
	Gate      func(context.Context) error
	Other     cluster.RPCHandler
	// ReplicaKeys authenticate only physical consensus peers. These fixed
	// bootstrap keys cannot call ordinary identity, signing or admin methods.
	ReplicaKeys map[string]cluster.Identity
}

type LookupRequest struct {
	AccessKeyID   string `json:"access_key_id"`
	SecurityToken string `json:"security_token,omitempty"`
}

// IssueRequest binds every issue call to the exact authority generation with
// which the requesting Meta was started. It cannot advance the Auth generation.
type IssueRequest struct {
	Principal   string        `json:"principal"`
	Grant       cluster.Grant `json:"grant"`
	Epoch       uint64        `json:"epoch"`
	Incarnation string        `json:"incarnation"`
}

// IssueBatchRequest preserves the order and exact scope of independently
// approved grants. All grants use one origin and authority generation.
type IssueBatchRequest struct {
	Principal   string          `json:"principal"`
	Grants      []cluster.Grant `json:"grants"`
	Epoch       uint64          `json:"epoch"`
	Incarnation string          `json:"incarnation"`
}

type persistedState struct {
	Version     int    `json:"version"`
	ClusterID   string `json:"cluster_id"`
	Epoch       uint64 `json:"epoch"`
	Incarnation string `json:"incarnation"`
}

// Server owns RPC connections and its exclusive authority-generation store.
// The caller owns the enclosing HTTP server and listener.
type Server struct {
	rpc         *cluster.RPCServer
	authority   *cluster.Authority
	state       persistedState
	db          *bolt.DB
	snapshot    snapshotPointer
	gate        func(context.Context) error
	other       cluster.RPCHandler
	replicaKeys map[string]cluster.Identity
	applyMu     sync.Mutex
	mutationMu  sync.Mutex
	quiescing   atomic.Bool
	commitMu    sync.RWMutex
	commit      CommitFunc
	closeOnce   sync.Once
	closeErr    error
	closed      atomic.Bool
}

func NewServer(cfg Config) (*Server, error) {
	identity := cfg.Identity
	if err := identity.Validate(); err != nil {
		return nil, err
	}
	if identity.Role != "auth" || identity.NodeID != NodeID || identity.ClusterID == "" || identity.Incarnation == "" || identity.AuthEpoch == 0 || identity.MetaNodeID == "" || cfg.StatePath == "" {
		return nil, errors.New("Auth role identity, exact authority generation and persistent state path required")
	}
	db, snapshot, err := openStore(cfg.StatePath, identity)
	if err != nil {
		return nil, err
	}
	authority, err := cluster.NewAuthority(cluster.AuthorityConfig{ClusterID: snapshot.header.Generation.ClusterID, Incarnation: snapshot.header.Generation.Incarnation, AuthEpoch: snapshot.header.Generation.Epoch, Nodes: snapshot.header.NodeKeys})
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	replicaKeys := make(map[string]cluster.Identity, len(cfg.ReplicaKeys))
	for ak, id := range cfg.ReplicaKeys {
		if ak == "" || id.Principal == "" || len(id.SecretAccessKey) < 32 || !hasRole(id.Roles, "meta") || id.NamespaceID != "" {
			_ = db.Close()
			return nil, errors.New("invalid physical Auth consensus identity")
		}
		id.Roles = append([]string(nil), id.Roles...)
		replicaKeys[ak] = id
	}
	s := &Server{db: db, state: snapshot.header.Generation, authority: authority, gate: cfg.Gate, other: cfg.Other, replicaKeys: replicaKeys}
	s.snapshot.Store(snapshot)
	s.rpc, err = cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: identity.ClusterID, NodeID: NodeID, Authenticate: s.authenticate, Handler: s.handle, MaxMessageBytes: 64 << 20})
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != ControlPath {
		http.NotFound(w, r)
		return
	}
	s.rpc.ServeHTTP(w, r)
}

func decodeRequest(raw json.RawMessage, dst any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return cluster.Error(cluster.CodeInvalidArgument, "invalid Auth request")
	}
	var extra any
	if decoder.Decode(&extra) != io.EOF {
		return cluster.Error(cluster.CodeInvalidArgument, "exactly one Auth request required")
	}
	return nil
}

func (s *Server) handle(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.HasPrefix(method, "authority.migration.") || method == "authority.hashicorp.target.stop" {
		if s.other == nil {
			return nil, cluster.Error(cluster.CodeUnavailable, "Auth migration authority is unavailable")
		}
		caller, err := s.authenticate(principal.AccessKeyID, "")
		if err != nil {
			return nil, err
		}
		if !hasRole(caller.Roles, "admin") {
			return nil, cluster.Error(cluster.CodePermissionDenied, "Auth migration administration requires admin role")
		}
		return s.other(ctx, principal, method, raw)
	}
	if strings.HasPrefix(method, "authority.") && s.other != nil {
		caller, err := s.authenticate(principal.AccessKeyID, "")
		if err != nil {
			return nil, err
		}
		if !hasRole(caller.Roles, "meta") {
			return nil, cluster.Error(cluster.CodePermissionDenied, "metadata service identity required")
		}
		return s.other(ctx, principal, method, raw)
	}
	if _, physical := s.replicaKeys[principal.AccessKeyID]; physical {
		return nil, cluster.Error(cluster.CodePermissionDenied, "physical Auth replica identity is transport-only")
	}
	if s.gate != nil {
		if err := s.gate(ctx); err != nil {
			return nil, err
		}
	}
	// A quorum read gate may catch this replica up past a caller revocation.
	// Authorize from the snapshot published after that barrier, not before it.
	snapshot := s.snapshot.Load()
	caller, err := s.lookupSnapshot(snapshot, principal.AccessKeyID, "")
	if err != nil {
		return nil, err
	}
	if strings.HasPrefix(method, "namespace.") || strings.HasPrefix(method, "key.") {
		if !hasRole(caller.Roles, "admin") {
			return nil, cluster.Error(cluster.CodePermissionDenied, "administrator identity required")
		}
		return s.manage(ctx, method, raw)
	}
	if method == "catalog.list" || method == "revocation.list" {
		if !hasRole(caller.Roles, "meta") && !hasRole(caller.Roles, "admin") {
			return nil, cluster.Error(cluster.CodePermissionDenied, "metadata or administrator identity required")
		}
		return s.manage(ctx, method, raw)
	}
	if !hasRole(caller.Roles, "meta") {
		return nil, cluster.Error(cluster.CodePermissionDenied, "metadata service identity required")
	}
	switch method {
	case "identity.lookup":
		var request LookupRequest
		if err := decodeRequest(raw, &request); err != nil {
			return nil, err
		}
		if request.SecurityToken != "" {
			return nil, cluster.Error(cluster.CodeUnauthenticated, "identity lookup accepts only offline identities")
		}
		return s.lookup(request.AccessKeyID, request.SecurityToken)
	case "token.issue":
		var request IssueRequest
		if err := decodeRequest(raw, &request); err != nil {
			return nil, err
		}
		if request.Epoch != s.state.Epoch || request.Incarnation != s.state.Incarnation {
			return nil, cluster.Error(cluster.CodePermissionDenied, "metadata authority generation does not match Auth")
		}
		// Meta authorizes namespace/placement before this call. Auth does not
		// accept arbitrary client grant requests or invent a metadata lease.
		return s.Issue(ctx, request.Principal, request.Grant)
	case "token.issue.batch":
		var request IssueBatchRequest
		if err := decodeRequest(raw, &request); err != nil {
			return nil, err
		}
		if request.Epoch != s.state.Epoch || request.Incarnation != s.state.Incarnation {
			return nil, cluster.Error(cluster.CodePermissionDenied, "metadata authority generation does not match Auth")
		}
		// The caller and all grant policies share the immutable snapshot from
		// this request's fresh gate. Calling public IssueBatch here would run
		// another barrier and authorize from a different snapshot.
		return s.issueBatchSnapshot(ctx, snapshot, request.Principal, request.Grants)
	default:
		return nil, cluster.Error(cluster.CodeNotFound, "unknown Auth method")
	}
}

func (s *Server) authenticate(accessKeyID, securityToken string) (cluster.Identity, error) {
	if s.closed.Load() {
		return cluster.Identity{}, cluster.Error(cluster.CodeUnavailable, "Auth closed")
	}
	if securityToken == "" {
		if identity, ok := s.replicaKeys[accessKeyID]; ok {
			return identity, nil
		}
	}
	return s.lookup(accessKeyID, securityToken)
}

// Drain cancels and joins the RPC layer while retaining database ownership.
// Consensus owners stop background Apply after Drain and before Close.
func (s *Server) Drain(ctx context.Context) error { return s.rpc.Close(ctx) }

// Close cancels and joins RPC calls before releasing the state file. A timed
// out RPC close keeps the database owned so callers may retry with a new ctx.
func (s *Server) Close(ctx context.Context) error {
	if err := s.rpc.Close(ctx); err != nil {
		return err
	}
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		s.mutationMu.Lock()
		defer s.mutationMu.Unlock()
		s.applyMu.Lock()
		defer s.applyMu.Unlock()
		s.closeErr = s.db.Close()
	})
	return s.closeErr
}

func hasRole(roles []string, role string) bool {
	for _, candidate := range roles {
		if candidate == role {
			return true
		}
	}
	return false
}
func (s *Server) lookup(accessKeyID, securityToken string) (cluster.Identity, error) {
	return s.lookupSnapshot(s.snapshot.Load(), accessKeyID, securityToken)
}

func (s *Server) lookupSnapshot(snapshot *stateSnapshot, accessKeyID, securityToken string) (cluster.Identity, error) {
	if s.closed.Load() {
		return cluster.Identity{}, cluster.Error(cluster.CodeUnavailable, "Auth closed")
	}
	if securityToken != "" {
		return cluster.Identity{}, cluster.Error(cluster.CodeUnauthenticated, "identity lookup accepts only offline identities")
	}
	if snapshot == nil {
		return cluster.Identity{}, cluster.Error(cluster.CodeUnavailable, "Auth unavailable")
	}
	record, ok := snapshot.credentials[accessKeyID]
	if !ok || !credentialActive(snapshot.namespaces, record, time.Now()) {
		return cluster.Identity{}, cluster.Error(cluster.CodeUnauthenticated, "unknown, disabled or expired identity")
	}
	return record.identity(), nil
}
func (s *Server) Lookup(accessKeyID, securityToken string) (cluster.Identity, error) {
	if s.gate != nil {
		if err := s.gate(context.Background()); err != nil {
			return cluster.Identity{}, err
		}
	}
	return s.lookup(accessKeyID, securityToken)
}
func (s *Server) Issue(ctx context.Context, origin string, grant cluster.Grant) (cluster.Credentials, error) {
	if err := ctx.Err(); err != nil {
		return cluster.Credentials{}, err
	}
	if s.gate != nil {
		if err := s.gate(ctx); err != nil {
			return cluster.Credentials{}, err
		}
	}
	return s.issueSnapshot(ctx, s.snapshot.Load(), origin, grant)
}

// IssueBatch signs at most MaxIssueBatchGrants exact grants after one fresh
// gate. Any failure discards all generated credentials; callers must never
// publish a partial batch or automatically replay an uncertain RPC result.
func (s *Server) IssueBatch(ctx context.Context, origin string, grants []cluster.Grant) ([]cluster.Credentials, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateIssueBatch(grants); err != nil {
		return nil, err
	}
	if s.gate != nil {
		if err := s.gate(ctx); err != nil {
			return nil, err
		}
	}
	return s.issueBatchSnapshot(ctx, s.snapshot.Load(), origin, grants)
}

func validateIssueBatch(grants []cluster.Grant) error {
	if len(grants) == 0 || len(grants) > MaxIssueBatchGrants {
		return cluster.Error(cluster.CodeInvalidArgument, "Auth issue batch requires between 1 and 16 grants")
	}
	return nil
}

func (s *Server) issueBatchSnapshot(ctx context.Context, snapshot *stateSnapshot, origin string, grants []cluster.Grant) ([]cluster.Credentials, error) {
	if err := validateIssueBatch(grants); err != nil {
		return nil, err
	}
	credentials := make([]cluster.Credentials, len(grants))
	for i, grant := range grants {
		var err error
		credentials[i], err = s.issueSnapshot(ctx, snapshot, origin, grant)
		if err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.closed.Load() {
		return nil, cluster.Error(cluster.CodeUnavailable, "Auth closed")
	}
	return credentials, nil
}

func (s *Server) issueSnapshot(ctx context.Context, snapshot *stateSnapshot, origin string, grant cluster.Grant) (cluster.Credentials, error) {
	if err := ctx.Err(); err != nil {
		return cluster.Credentials{}, err
	}
	if s.closed.Load() || snapshot == nil {
		return cluster.Credentials{}, cluster.Error(cluster.CodeUnavailable, "Auth closed")
	}
	if record, exists := snapshot.credentials[origin]; exists && !credentialActive(snapshot.namespaces, record, time.Now()) {
		return cluster.Credentials{}, cluster.Error(cluster.CodeUnauthenticated, "origin identity revoked or expired")
	}
	ns, ok := snapshot.namespaces[grant.NamespaceID]
	if !ok || ns.Disabled {
		return cluster.Credentials{}, cluster.Error(cluster.CodePermissionDenied, "namespace unavailable")
	}
	identity, err := snapshot.policy.AuthorizeGrant(origin, grant)
	if err != nil {
		return cluster.Credentials{}, err
	}
	if !identity.Expires.IsZero() && grant.Expires.After(identity.Expires) {
		grant.Expires = identity.Expires
	}
	grant.OriginAccessKeyID, grant.CredentialRevision = "", 0
	if !hasRole(identity.Roles, "meta") {
		record, found := snapshot.credentials[origin]
		if !found {
			for ak, candidate := range snapshot.credentials {
				if candidate.Info.Principal == identity.Principal && credentialActive(snapshot.namespaces, candidate, time.Now()) {
					origin = ak
					record = candidate
					break
				}
			}
		}
		grant.OriginAccessKeyID, grant.CredentialRevision = origin, record.Info.Revision
	}
	return s.authority.Issue(identity.Principal, grant)
}
