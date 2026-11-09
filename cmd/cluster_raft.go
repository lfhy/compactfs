package cmd

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/clustermeta"
	"github.com/lfhy/compactfs/utils"
)

func weightedAuthorityConfig(cfg cluster.Config, directory string) cm.Config {
	return cm.Config{Directory: directory, ClusterID: cfg.ClusterID, NodeID: cfg.ReplicaID, PeerNodeID: "raft:" + cfg.Consensus.GroupID, Incarnation: cfg.Incarnation, Epoch: cfg.AuthEpoch, Role: cm.Follower, Weighted: true, MaxEntryBytes: 32 << 20}
}

type weightedRPCPeer struct {
	endpoint string
	cfg      cluster.RPCClientConfig
	mu       sync.Mutex
	client   *cluster.RPCClient
}

func (p *weightedRPCPeer) call(ctx context.Context, req cm.WeightedRaftRequest) (cm.WeightedRaftResponse, error) {
	p.mu.Lock()
	if p.client == nil {
		c, err := cluster.DialRPC(ctx, p.endpoint, p.cfg)
		if err != nil {
			p.mu.Unlock()
			return cm.WeightedRaftResponse{}, err
		}
		p.client = c
	}
	client := p.client
	p.mu.Unlock()
	var resp cm.WeightedRaftResponse
	if err := client.Call(ctx, "authority.raft", req, &resp); err != nil {
		// A quorum round normally cancels slower peers. Cancel that request,
		// retaining the multiplexed connection and unrelated RPCs on it.
		select {
		case <-client.Done():
			p.mu.Lock()
			if p.client == client {
				p.client = nil
			}
			p.mu.Unlock()
		default:
		}
		return resp, err
	}
	return resp, nil
}

func (p *weightedRPCPeer) close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.client == nil {
		return nil
	}
	err := p.client.Close()
	p.client = nil
	return err
}

func weightedRuntimeConfig(cfg cluster.Config, controlPath string, localEndpoint ...string) (cm.WeightedRaftConfig, func() error, error) {
	if cfg.Consensus == nil {
		return cm.WeightedRaftConfig{}, nil, errors.New("consensus membership required")
	}
	members := cfg.Consensus.Members
	if len(members) == 0 {
		endpoint := cfg.MetaServer
		if len(localEndpoint) > 0 {
			endpoint = localEndpoint[0]
		}
		members = []cluster.ConsensusMember{{ID: cfg.ReplicaID, Endpoint: endpoint, Weight: 1, Priority: 100, Region: cfg.Region}}
	}
	r := cm.WeightedRaftConfig{ClusterID: cfg.Consensus.GroupID, NodeID: cfg.ReplicaID, MaxEntryBytes: 44 << 20, MaxBatchEntries: 32}
	peers := map[string]*weightedRPCPeer{}
	for _, m := range members {
		r.Members = append(r.Members, cm.WeightedMember{ID: m.ID, Weight: m.Weight, Priority: m.Priority})
		if m.ID == cfg.ReplicaID {
			continue
		}
		peers[m.ID] = &weightedRPCPeer{endpoint: strings.TrimRight(m.Endpoint, "/") + controlPath, cfg: cluster.RPCClientConfig{ClusterID: cfg.ClusterID, NodeID: cfg.NodeID, AccessKeyID: cfg.ReplicaAccessKeyID, SecretAccessKey: cfg.ReplicaSecretAccessKey, MaxMessageBytes: 64 << 20}}
	}
	r.Call = func(ctx context.Context, target string, req cm.WeightedRaftRequest) (cm.WeightedRaftResponse, error) {
		p := peers[target]
		if p == nil {
			return cm.WeightedRaftResponse{}, errors.New("unknown consensus target")
		}
		return p.call(ctx, req)
	}
	closeFn := func() error {
		var result error
		for _, p := range peers {
			result = errors.Join(result, p.close())
		}
		return result
	}
	return r, closeFn, nil
}

func resolveRaftBootstrap(cfg *cluster.Config, identityPath string) {
	if cfg.Consensus == nil || cfg.Consensus.BootstrapFile == "" {
		return
	}
	c := *cfg.Consensus
	if !filepath.IsAbs(c.BootstrapFile) {
		c.BootstrapFile = filepath.Join(filepath.Dir(expandUser(identityPath)), c.BootstrapFile)
	}
	cfg.Consensus = &c
}

// installWeightedBootstrap consumes the one-time initial hard-state file
// before any election can start. Losing runtime state later enters quorum-
// certified recovery; it cannot silently recreate a voter with a blank term.
func installWeightedBootstrap(cfg cluster.Config, directory string) error {
	if cfg.Consensus == nil || cfg.Consensus.BootstrapFile == "" {
		return nil
	}
	source := cfg.Consensus.BootstrapFile
	targetDir := filepath.Join(directory, "raft")
	target := filepath.Join(targetDir, "weighted-raft.db")
	if _, err := os.Stat(source); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if err := os.MkdirAll(targetDir, 0700); err != nil {
		return err
	}
	if _, err := os.Stat(target); errors.Is(err, os.ErrNotExist) {
		in, err := os.Open(source)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.CreateTemp(targetDir, ".raft-initial-*")
		if err != nil {
			return err
		}
		temporary := out.Name()
		defer os.Remove(temporary)
		_, copyErr := io.Copy(out, in)
		syncErr := out.Sync()
		closeErr := out.Close()
		if err := errors.Join(copyErr, syncErr, closeErr); err != nil {
			return err
		}
		if err := os.Link(temporary, target); err != nil {
			return err
		}
		if err := utils.SyncDir(targetDir); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	verify := cm.WeightedRaftConfig{Directory: targetDir, ClusterID: cfg.Consensus.GroupID, NodeID: cfg.ReplicaID, MaxEntryBytes: 44 << 20,
		Apply: func(context.Context, uint64, uint64, []byte) error { return nil },
		Call: func(context.Context, string, cm.WeightedRaftRequest) (cm.WeightedRaftResponse, error) {
			return cm.WeightedRaftResponse{}, cm.ErrNotReady
		},
	}
	for _, m := range cfg.Consensus.Members {
		verify.Members = append(verify.Members, cm.WeightedMember{ID: m.ID, Weight: m.Weight, Priority: m.Priority})
	}
	node, err := cm.OpenWeightedRaft(verify)
	if err != nil {
		return err
	}
	if err := node.Close(); err != nil {
		return err
	}
	if err := os.Remove(source); err != nil {
		return err
	}
	return utils.SyncDir(filepath.Dir(source))
}
