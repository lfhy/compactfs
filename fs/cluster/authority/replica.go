package authority

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/lfhy/compactfs/fs/cluster"
	bolt "go.etcd.io/bbolt"
)

// HandleRPC can be composed into a control server. Authentication must map the
// configured peer's offline identity to its physical node ID and role "meta".
func (a *Authority) HandleRPC(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
	if a.cfg.Weighted {
		return a.handleWeightedRPC(ctx, p, method, raw)
	}
	if a.cfg.Hashicorp != nil {
		return nil, cluster.Error(cluster.CodeUnavailable, "HashiCorp Raft uses its own authenticated transport")
	}
	allowed := false
	for _, role := range p.Roles {
		if role == "meta" {
			allowed = true
		}
	}
	s := a.Status()
	if !allowed || p.ID != s.PeerNodeID {
		return nil, cluster.Error(cluster.CodePermissionDenied, "metadata replica identity required")
	}
	if method != "authority.exchange" {
		return nil, cluster.Error(cluster.CodeNotFound, "unknown authority method")
	}
	var request Request
	if err := json.Unmarshal(raw, &request); err != nil {
		return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid authority request")
	}
	return a.Exchange(ctx, request)
}

// Exchange implements the persisted replica state machine. It is also useful
// for explicit fault-injection peers; production callers use authenticated RPC.
func (a *Authority) Exchange(ctx context.Context, r Request) (Response, error) {
	if a.cfg.Weighted {
		return Response{}, errors.New("legacy replication is unavailable for a weighted Raft group")
	}
	if a.cfg.Hashicorp != nil {
		return Response{}, errors.New("legacy replication is unavailable for a HashiCorp Raft group")
	}
	if err := a.acquire(ctx); err != nil {
		return Response{}, err
	}
	defer a.release()
	s := a.Status()
	if r.ClusterID != s.ClusterID || r.NodeID != s.PeerNodeID {
		return Response{}, ErrDiverged
	}
	if r.Operation == "status" {
		return Response{Status: s}, nil
	}
	if r.Epoch != s.Epoch || r.Incarnation != s.Incarnation {
		return Response{Status: s}, ErrDiverged
	}
	if r.Operation == "fetch" {
		e, err := a.getEntry(r.Sequence)
		return Response{Status: s, Entry: &e}, err
	}
	if s.Role != Follower {
		return Response{}, ErrNotLeader
	}
	if r.Entry == nil {
		return Response{}, ErrSequence
	}
	e := *r.Entry
	if e.Sequence == 0 || e.Epoch > s.Epoch || e.Hash != entryHash(e) || len(e.Payload) > a.cfg.MaxEntryBytes {
		return Response{}, ErrSequence
	}
	a.mu.RLock()
	apply := a.domains[e.Domain]
	a.mu.RUnlock()
	if apply == nil {
		return Response{}, fmt.Errorf("unknown authority domain %q", e.Domain)
	}
	if e.Sequence <= s.Last {
		old, err := a.getEntry(e.Sequence)
		if err != nil {
			return Response{}, err
		}
		if old.Hash != e.Hash {
			return Response{}, ErrDiverged
		}
		if r.Operation == "prepare" {
			return Response{Status: s}, nil
		}
		if e.Sequence <= s.Applied {
			if old.Decision != e.Decision {
				return Response{}, ErrDiverged
			}
			return Response{Status: s}, nil
		}
	}
	switch r.Operation {
	case "prepare":
		if e.Decision != "" {
			return Response{}, ErrSequence
		}
		if err := a.storeEntryValidated(e); err != nil {
			return Response{}, err
		}
	case "decide":
		if e.Decision != "commit" && e.Decision != "abort" {
			return Response{}, ErrSequence
		}
		if e.Sequence != s.Last {
			return Response{}, ErrSequence
		}
		if err := a.storeEntryValidated(e); err != nil {
			return Response{}, err
		}
		finish, stop := context.WithTimeout(context.Background(), a.cfg.ReplicationTimeout)
		defer stop()
		if err := a.applyEntry(finish, e); err != nil {
			return Response{}, a.block(err)
		}
		next := a.Status()
		next.Ready = true
		next.Active = false
		if err := a.saveState(next); err != nil {
			return Response{}, err
		}
	default:
		return Response{}, errors.New("unknown authority operation")
	}
	return Response{Status: a.Status()}, nil
}

// Recover replays only durable decisions and reconciles the entire authority
// prefix before marking it ready. It never activates client service.
func (a *Authority) Recover(ctx context.Context) error {
	if a.cfg.Weighted {
		return errors.New("weighted Raft recovery is automatic after StartWeightedRaft")
	}
	if a.cfg.Hashicorp != nil {
		return errors.New("HashiCorp Raft recovery is automatic after StartHashiCorpRaft")
	}
	if err := a.acquire(ctx); err != nil {
		return err
	}
	defer a.release()
	if err := a.db.View(func(tx *bolt.Tx) error { return checkRestoreComplete(tx) }); err != nil {
		return err
	}
	s := a.Status()
	s.Active = false
	s.Ready = false
	if err := a.saveState(s); err != nil {
		return err
	}
	if s.Role == Follower {
		for seq := uint64(1); seq <= s.Committed; seq++ {
			e, err := a.getEntry(seq)
			if err != nil {
				return err
			}
			if err = a.applyEntry(ctx, e); err != nil {
				return err
			}
		}
		if err := a.validateWatermarks(ctx); err != nil {
			return err
		}
		s = a.Status()
		s.Ready = !s.Pending
		return a.saveState(s)
	}
	remote, err := a.peerCall(ctx, "status", nil, 0)
	if err != nil {
		return err
	}
	if err = compatibleStatus(a.Status(), remote.Status); err != nil {
		return err
	}
	// Compare every retained entry so an old/restored database cannot silently
	// replace a different committed history merely because head lengths match.
	last := a.Status().Last
	if remote.Status.Last > last {
		last = remote.Status.Last
	}
	for seq := uint64(1); seq <= last; seq++ {
		s = a.Status()
		var local, other Entry
		localExists := seq <= s.Last
		otherExists := seq <= remote.Status.Last
		if localExists {
			local, err = a.getEntry(seq)
			if err != nil {
				return err
			}
		}
		if otherExists {
			response, fetchErr := a.peerCall(ctx, "fetch", nil, seq)
			if fetchErr != nil {
				return fetchErr
			}
			if response.Entry == nil {
				return ErrSequence
			}
			other = *response.Entry
		}
		if localExists && otherExists && local.Hash != other.Hash {
			return ErrDiverged
		}
		if !localExists {
			local = other
			decision := local.Decision
			local.Decision = ""
			if err = a.storeEntry(local); err != nil {
				return err
			}
			local.Decision = decision
		}
		if !otherExists {
			prepared := local
			prepared.Decision = ""
			response, prepareErr := a.peerCall(ctx, "prepare", &prepared, 0)
			if prepareErr != nil {
				return prepareErr
			}
			remote = response
			other = prepared
		}
		decision := local.Decision
		if decision == "" {
			decision = other.Decision
		}
		if decision == "" {
			decision = "abort"
		}
		if local.Decision != "" && other.Decision != "" && local.Decision != other.Decision {
			return ErrDiverged
		}
		local.Decision = decision
		if seq > a.Status().Committed {
			if err = a.storeEntry(local); err != nil {
				return err
			}
		}
		response, decideErr := a.peerCall(ctx, "decide", &local, 0)
		if decideErr != nil {
			return decideErr
		}
		remote = response
		if err = a.applyEntry(ctx, local); err != nil {
			return err
		}
	}
	s = a.Status()
	if s.Pending || s.Committed != s.Applied || remote.Status.Applied != s.Applied || remote.Status.HeadHash != s.HeadHash {
		return ErrNotReady
	}
	if err := a.validateWatermarks(ctx); err != nil {
		return err
	}
	s.Ready = true
	return a.saveState(s)
}
func compatibleStatus(local, remote Status) error {
	if local.ClusterID != remote.ClusterID || local.Epoch != remote.Epoch || local.Incarnation != remote.Incarnation || local.NodeID != remote.PeerNodeID || local.PeerNodeID != remote.NodeID || remote.Role != Follower {
		return ErrDiverged
	}
	return nil
}

type RPCPeer struct {
	endpoint string
	cfg      cluster.RPCClientConfig
	mu       sync.Mutex
	client   *cluster.RPCClient
}

func NewRPCPeer(endpoint string, cfg cluster.RPCClientConfig) (*RPCPeer, error) {
	if endpoint == "" {
		return nil, errors.New("replica RPC endpoint required")
	}
	if cfg.MaxMessageBytes == 0 {
		cfg.MaxMessageBytes = 64 << 20
	}
	return &RPCPeer{endpoint: strings.TrimRight(endpoint, "/"), cfg: cfg}, nil
}
func (p *RPCPeer) Call(ctx context.Context, r Request) (Response, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.client == nil {
		client, err := cluster.DialRPC(ctx, p.endpoint, p.cfg)
		if err != nil {
			return Response{}, err
		}
		p.client = client
	}
	var response Response
	if err := p.client.Call(ctx, "authority.exchange", r, &response); err != nil {
		_ = p.client.Close()
		p.client = nil
		return response, err
	}
	return response, nil
}
func (p *RPCPeer) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.client == nil {
		return nil
	}
	err := p.client.Close()
	p.client = nil
	return err
}
