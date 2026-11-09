package clusterfs

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"time"

	compute "github.com/lfhy/compactfs/codec/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
)

// ComputePolicy contains scheduling estimates, never codec implementation or
// credential material. Zero fields retain codec/cluster defaults.
type ComputePolicy struct {
	MaxChunkBytes         int64         `json:"max_chunk_bytes"`
	MaxConcurrent         int           `json:"max_concurrent"`
	QueueDepth            int           `json:"queue_depth"`
	RemoteTimeout         time.Duration `json:"remote_timeout"`
	MinBytes              int64         `json:"min_bytes"`
	LocalBytesPerSecond   float64       `json:"local_bytes_per_second"`
	NetworkBytesPerSecond float64       `json:"network_bytes_per_second"`
	RoundTrip             time.Duration `json:"round_trip"`
	EstimatedRatio        float64       `json:"estimated_ratio"`
	ForceRemote           bool          `json:"force_remote"`
}
type ComputeMembers struct {
	Version int              `json:"version"`
	Members []compute.Member `json:"members"`
	Policy  ComputePolicy    `json:"policy"`
}
type ComputePlan struct {
	Job         compute.Job         `json:"job"`
	Credentials cluster.Credentials `json:"credentials"`
}
type ComputeServerConfig struct {
	Authority *cluster.Authority
	Issue     cluster.Issuer
	Members   func() []compute.Member
	Policy    ComputePolicy
	TTL       time.Duration
}

// NewComputeHandler issues bounded compute-only STS to volume writers. The
// caller's Members callback must exclude expired registry leases. Encoding
// remains an uncommitted computation; grants confer no data or namespace write.
func NewComputeHandler(cfg ComputeServerConfig) (cluster.RPCHandler, error) {
	if cfg.Authority == nil || cfg.Members == nil {
		return nil, errors.New("compute handler requires authority and registry")
	}
	if cfg.Policy.MaxChunkBytes == 0 {
		cfg.Policy.MaxChunkBytes = compute.DefaultMaxChunkBytes
	}
	if cfg.Policy.MaxChunkBytes < 1 || cfg.Policy.MaxChunkBytes > 1<<30 {
		return nil, compute.ErrInvalid
	}
	if cfg.TTL == 0 {
		cfg.TTL = time.Minute
	}
	if cfg.TTL <= 0 || cfg.TTL > 5*time.Minute {
		return nil, compute.ErrInvalid
	}
	return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if !hasRole(p, "client") {
			return nil, cluster.Error(cluster.CodePermissionDenied, "writer required for compute")
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		members := cfg.Members()
		if len(members) > 1024 {
			return nil, cluster.Error(cluster.CodeResourceExhausted, "compute registry exceeds limit")
		}
		switch method {
		case "compute.members":
			return ComputeMembers{Version: Version, Members: members, Policy: cfg.Policy}, nil
		case "compute.plan":
			var j compute.Job
			if json.Unmarshal(raw, &j) != nil || j.Validate(cfg.Policy.MaxChunkBytes) != nil || j.NamespaceID != p.NamespaceID {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid compute job")
			}
			approved := false
			for _, m := range members {
				if m.NodeID != j.NodeID || m.StorageIncarnation != j.StorageIncarnation {
					continue
				}
				for _, a := range m.Algorithms {
					if a == j.Algorithm {
						approved = true
						break
					}
				}
			}
			if !approved {
				return nil, cluster.Error(cluster.CodePermissionDenied, "compute node incarnation or algorithm unavailable")
			}
			object := cluster.ObjectScope{ID: j.RequestID, Hash: j.RawHash, Size: j.RawSize}
			grant := cluster.Grant{NamespaceID: p.NamespaceID, TargetNodeID: j.NodeID, StorageIncarnation: j.StorageIncarnation, Operation: compute.EncodeOperation, PlanID: j.RequestID, Objects: []cluster.ObjectScope{object}, Expires: time.Now().Add(cfg.TTL)}
			var credentials cluster.Credentials
			var err error
			if cfg.Issue != nil {
				credentials, err = cfg.Issue(ctx, p.AccessKeyID, grant)
			} else {
				credentials, err = cfg.Authority.Issue(p.ID, grant)
			}
			if err != nil {
				return nil, err
			}
			return ComputePlan{Job: j, Credentials: credentials}, nil
		default:
			return nil, cluster.Error(cluster.CodeNotFound, "unknown compute method")
		}
	}, nil
}

type computeSecretKey struct{}
type computeClientState struct {
	client  *Client
	mu      sync.RWMutex
	members []compute.Member
}

// initComputeEncoder is called before Dial publishes Client. A single refresh
// goroutine belongs to Client.ctx/wg; each Encode obtains one exact STS over the
// existing authenticated control connection. Failure preserves local encoding.
func initComputeEncoder(ctx context.Context, c *Client) error {
	if c.encoder == nil || c.encoder.Name() == "raw" {
		return nil
	}
	var discovered ComputeMembers
	if err := c.controlCall(ctx, "compute.members", struct{}{}, &discovered); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return nil
	}
	if len(discovered.Members) > 1024 {
		return errors.New("compute registry exceeds limit")
	}
	if discovered.Version != Version {
		return nil
	}
	state := &computeClientState{client: c, members: discovered.Members}
	p := discovered.Policy
	value, err := compute.New(compute.Config{NamespaceID: c.info.NamespaceID, Local: c.encoder, Nodes: state.nodes, HTTPClient: c.http, MaxChunkBytes: p.MaxChunkBytes, MaxConcurrent: p.MaxConcurrent, QueueDepth: p.QueueDepth, RemoteTimeout: p.RemoteTimeout, MinBytes: p.MinBytes, LocalBytesPerSecond: p.LocalBytesPerSecond, NetworkBytesPerSecond: p.NetworkBytesPerSecond, RoundTrip: p.RoundTrip, EstimatedRatio: p.EstimatedRatio, ForceRemote: p.ForceRemote, Authorize: state.authorize, VerifyResponse: state.verify})
	if err != nil {
		return err
	}
	c.encoder = value
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		defer value.Close()
		tick := time.NewTicker(15 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-c.ctx.Done():
				return
			case <-tick.C:
				refreshCtx, cancel := context.WithTimeout(c.ctx, 5*time.Second)
				var next ComputeMembers
				err := c.controlCall(refreshCtx, "compute.members", struct{}{}, &next)
				cancel()
				if err == nil && next.Version == Version && len(next.Members) <= 1024 {
					state.mu.Lock()
					state.members = next.Members
					state.mu.Unlock()
				}
			}
		}
	}()
	return nil
}
func (s *computeClientState) nodes() []compute.Member {
	s.mu.RLock()
	defer s.mu.RUnlock()
	members := append([]compute.Member(nil), s.members...)
	if s.client.route == "proxy" {
		for i := range members {
			members[i].Endpoint = s.client.base + "/nodes/" + members[i].NodeID
		}
	}
	return members
}
func (s *computeClientState) authorize(r *http.Request, j compute.Job) error {
	var plan ComputePlan
	if err := s.client.controlCall(r.Context(), "compute.plan", j, &plan); err != nil {
		return err
	}
	if plan.Job != j {
		return errors.New("compute plan changed requested job")
	}
	if err := cluster.SignRequest(r, plan.Credentials, cluster.RequestScope{TargetNodeID: j.NodeID, Operation: compute.EncodeOperation, Object: cluster.ObjectScope{ID: j.RequestID, Size: j.RawSize, Hash: j.RawHash}, RequestID: j.RequestID}); err != nil {
		return err
	}
	r.Header.Set(compute.JobProofHeader, cluster.SignResponseProof(plan.Credentials.SecretAccessKey, compute.JobProof(j)))
	*r = *r.WithContext(context.WithValue(r.Context(), computeSecretKey{}, plan.Credentials.SecretAccessKey))
	return nil
}
func (s *computeClientState) verify(r *http.Response, result compute.Result) error {
	if r.Request == nil {
		return errors.New("missing compute request")
	}
	secret, ok := r.Request.Context().Value(computeSecretKey{}).(string)
	if !ok {
		return errors.New("missing compute response identity")
	}
	return cluster.VerifyResponseProof(secret, compute.ResultProof(r.Request.Header.Get(cluster.HeaderRequestID), result, r.Header, r.StatusCode), r.Header.Get(compute.ResultProofHeader))
}
