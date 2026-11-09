// Package clusterauth hosts offline identities and signs metadata-approved
// object grants without owning namespace, placement or a metadata write lease.
package clusterauth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"sync"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils"
	bolt "go.etcd.io/bbolt"
)

const (
	NodeID      = "auth"
	ControlPath = "/v1/auth/control"
)

// Config requires a role-scoped Auth identity and a persistent state path.
// StatePath is a bbolt file held exclusively until Server.Close succeeds.
type Config struct {
	Identity  cluster.Config
	StatePath string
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

type persistedState struct {
	Version     int    `json:"version"`
	ClusterID   string `json:"cluster_id"`
	Epoch       uint64 `json:"epoch"`
	Incarnation string `json:"incarnation"`
}

// Server owns RPC connections and its exclusive authority-generation store.
// The caller owns the enclosing HTTP server and listener.
type Server struct {
	rpc        *cluster.RPCServer
	authority  *cluster.Authority
	identities map[string]cluster.Identity
	policy     cluster.Config
	state      persistedState
	db         *bolt.DB
	closeOnce  sync.Once
	closeErr   error
}

func NewServer(cfg Config) (*Server, error) {
	identity := cfg.Identity
	if err := identity.Validate(); err != nil {
		return nil, err
	}
	if identity.Role != "auth" || identity.NodeID != NodeID || identity.ClusterID == "" || identity.Incarnation == "" || identity.AuthEpoch == 0 || identity.MetaNodeID == "" || cfg.StatePath == "" {
		return nil, errors.New("Auth role identity, exact authority generation and persistent state path required")
	}
	authority, err := identity.Authority()
	if err != nil {
		return nil, err
	}
	s := &Server{authority: authority, identities: make(map[string]cluster.Identity, len(identity.Identities)), state: persistedState{cluster.ProtocolVersion, identity.ClusterID, identity.AuthEpoch, identity.Incarnation}}
	for key, value := range identity.Identities {
		value.Roles = append([]string(nil), value.Roles...)
		s.identities[key] = value
	}
	s.policy = identity
	s.policy.Identities = s.identities
	s.policy.Namespaces = make(map[string]string, len(identity.Namespaces))
	for name, id := range identity.Namespaces {
		s.policy.Namespaces[name] = id
	}
	s.rpc, err = cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: identity.ClusterID, NodeID: NodeID, Keys: s.identities, Handler: s.handle})
	if err != nil {
		return nil, err
	}
	s.db, err = openGeneration(cfg.StatePath, s.state)
	if err != nil {
		_ = s.rpc.Close(context.Background())
		return nil, err
	}
	return s, nil
}

func openGeneration(path string, next persistedState) (*bolt.DB, error) {
	if err := utils.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: 100 * time.Millisecond})
	if err != nil {
		return nil, fmt.Errorf("open Auth generation store: %w", err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		existing := tx.Bucket([]byte("authority"))
		if name, _ := tx.Cursor().First(); name != nil && (existing == nil || existing.Get([]byte("generation")) == nil) {
			return errors.New("refusing an existing database without an Auth authority marker")
		}
		bucket, err := tx.CreateBucketIfNotExists([]byte("authority"))
		if err != nil {
			return err
		}
		if data := bucket.Get([]byte("generation")); data != nil {
			var previous persistedState
			if err := json.Unmarshal(data, &previous); err != nil {
				return fmt.Errorf("read Auth generation: %w", err)
			}
			if previous.Version != cluster.ProtocolVersion || previous.ClusterID != next.ClusterID || previous.Epoch == 0 || previous.Incarnation == "" {
				return errors.New("Auth generation store has an incompatible identity")
			}
			if next.Epoch < previous.Epoch || next.Epoch == previous.Epoch && next.Incarnation != previous.Incarnation {
				return errors.New("Auth configuration would roll back or fork the persisted authority generation")
			}
		}
		body, err := json.Marshal(next)
		if err != nil {
			return err
		}
		return bucket.Put([]byte("generation"), body)
	})
	if err == nil {
		err = utils.SyncDir(filepath.Dir(path))
	}
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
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
	allowed := false
	for _, role := range principal.Roles {
		allowed = allowed || role == "meta"
	}
	if !allowed {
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
		identity, ok := s.identities[request.AccessKeyID]
		if !ok || !identity.Expires.IsZero() && !time.Now().Before(identity.Expires) {
			return nil, cluster.Error(cluster.CodeUnauthenticated, "unknown or expired identity")
		}
		identity.Roles = append([]string(nil), identity.Roles...)
		return identity, nil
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
		origin, err := s.policy.AuthorizeGrant(request.Principal, request.Grant)
		if err != nil {
			return nil, err
		}
		return s.authority.Issue(origin.Principal, request.Grant)
	default:
		return nil, cluster.Error(cluster.CodeNotFound, "unknown Auth method")
	}
}

// Close cancels and joins RPC calls before releasing the state file. A timed
// out RPC close keeps the database owned so callers may retry with a new ctx.
func (s *Server) Close(ctx context.Context) error {
	if err := s.rpc.Close(ctx); err != nil {
		return err
	}
	s.closeOnce.Do(func() { s.closeErr = s.db.Close() })
	return s.closeErr
}
