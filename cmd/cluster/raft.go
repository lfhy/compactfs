package clusterruntime

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raft"
)

// AuthorityConfig assembles the application WAL identity for fixed-member consensus.
func AuthorityConfig(cfg cluster.Config, directory string) cm.Config {
	result, _ := AuthorityConfigChecked(cfg, directory)
	return result
}

// AuthorityConfigChecked assembles the Authority identity and, for the
// explicit HashiCorp engine, loads the configured mutual-TLS material before
// Authority.Open can publish an engine marker.
func AuthorityConfigChecked(cfg cluster.Config, directory string) (cm.Config, error) {
	if cfg.Consensus == nil {
		return cm.Config{}, errors.New("consensus membership required")
	}
	peerNodeID := "raft:" + cfg.Consensus.GroupID
	base := cm.Config{Directory: directory, ClusterID: cfg.ClusterID, NodeID: cfg.ReplicaID, PeerNodeID: peerNodeID, Incarnation: cfg.Incarnation, Epoch: cfg.AuthEpoch, Role: cm.Follower, Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1, Weighted: true, MaxEntryBytes: 32 << 20}
	if cfg.Consensus.Engine == "" || cfg.Consensus.Engine == "weighted-raft" {
		return base, nil
	}
	if cfg.Consensus.Engine != "hashicorp-raft" || cfg.Consensus.Hashicorp == nil {
		return cm.Config{}, fmt.Errorf("unsupported consensus engine %q", cfg.Consensus.Engine)
	}
	h := cfg.Consensus.Hashicorp
	var membership *hashicorpraft.MembershipPlan
	if h.MembershipPlanFile != "" {
		var err error
		membership, err = hashicorpraft.LoadMembershipPlanFile(conf.ExpandUser(h.MembershipPlanFile))
		if err != nil {
			return cm.Config{}, fmt.Errorf("load HashiCorp membership plan: %w", err)
		}
		if membership == nil {
			return cm.Config{}, fmt.Errorf("HashiCorp membership plan file %q does not exist", h.MembershipPlanFile)
		}
		if membership.ClusterID != cfg.ClusterID || membership.GroupID != h.GroupID {
			return cm.Config{}, fmt.Errorf("HashiCorp membership plan does not match cluster %q group %q", cfg.ClusterID, h.GroupID)
		}
	}
	peerNodeID, err := resolveHashiCorpPeerNodeID(directory, cfg, h, membership)
	if err != nil {
		return cm.Config{}, err
	}
	base.PeerNodeID = peerNodeID
	certPEM, err := os.ReadFile(conf.ExpandUser(h.CertificateFile))
	if err != nil {
		return cm.Config{}, fmt.Errorf("read HashiCorp certificate: %w", err)
	}
	keyPEM, err := os.ReadFile(conf.ExpandUser(h.PrivateKeyFile))
	if err != nil {
		return cm.Config{}, fmt.Errorf("read HashiCorp private key: %w", err)
	}
	certificate, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return cm.Config{}, fmt.Errorf("parse HashiCorp certificate: %w", err)
	}
	caPEM, err := os.ReadFile(conf.ExpandUser(h.CAFile))
	if err != nil {
		return cm.Config{}, fmt.Errorf("read HashiCorp CA: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return cm.Config{}, errors.New("HashiCorp CA file contains no certificates")
	}
	members := make([]hashicorpraft.Member, 0, len(h.Members))
	for _, member := range h.Members {
		members = append(members, hashicorpraft.Member{ID: member.ID, Address: member.Address})
	}
	pins := make(map[string]string, len(h.PeerCertificates))
	var pinSets map[string][]string
	if membership != nil {
		pinSets = membership.EffectivePeerCertificateSets()
		if membership.Version == 1 {
			for id, set := range pinSets {
				if len(set) != 0 {
					pins[id] = set[0]
				}
			}
			pinSets = nil
		}
		for id, pin := range h.PeerCertificates {
			set := membership.PeerCertificateSet(id)
			if len(set) == 0 {
				continue
			}
			normalized := strings.ToLower(strings.TrimSpace(pin))
			matched := false
			for _, fingerprint := range set {
				if fingerprint == normalized {
					matched = true
					break
				}
			}
			if !matched {
				return cm.Config{}, fmt.Errorf("HashiCorp certificate pin for %s differs between config and membership plan", id)
			}
		}
	} else {
		for id, pin := range h.PeerCertificates {
			pins[id] = pin
		}
	}
	transport := &hashicorpraft.SecureTransport{Certificate: certificate, RootCAs: roots, ServerName: h.ServerName, PeerCertificates: pins}
	if pinSets != nil {
		transport.PeerCertificates = nil
		transport.PeerCertificateSets = pinSets
	}
	base.Engine, base.Weighted = cm.EngineHashiCorpRaft, false
	base.Hashicorp = &cm.HashicorpConfig{GroupID: h.GroupID, Generation: h.Generation, Bind: h.Bind, Advertise: h.Advertise, Members: members, Membership: membership, JoinExisting: h.JoinExisting, Transport: transport}
	return base, nil
}

// resolveHashiCorpPeerNodeID keeps legacy standalone HashiCorp configurations
// readable while making a published target manifest and the live membership
// plan authoritative for a migrated multi-member group. The target manifest is
// the immutable original set; the plan may add or remove voters and carries
// the exact identity for every voter it introduces. A plan-only voter without
// a complete identity is rejected because snapshot provenance would otherwise
// have no durable binding.
func resolveHashiCorpPeerNodeID(directory string, cfg cluster.Config, h *cluster.HashicorpConsensusConfig, membership *hashicorpraft.MembershipPlan) (string, error) {
	legacy := "raft:" + h.GroupID
	manifest, err := cm.LoadHashiCorpTargetManifest(cm.HashiCorpTargetManifestPath(directory))
	if errors.Is(err, os.ErrNotExist) {
		if membership == nil {
			return legacy, nil
		}
		member, ok := membership.EffectiveMember(cfg.ReplicaID)
		if !ok || member.Address != h.Advertise {
			return "", fmt.Errorf("%w: plan has no local member %q at %q", cm.ErrMigrationMismatch, cfg.ReplicaID, h.Advertise)
		}
		if member.PeerNodeID == "" {
			return legacy, nil
		}
		if member.Incarnation != cfg.Incarnation || member.Epoch != cfg.AuthEpoch {
			return "", fmt.Errorf("%w: plan identity for local member %q differs from runtime", cm.ErrMigrationMismatch, cfg.ReplicaID)
		}
		return member.PeerNodeID, nil
	}
	if err != nil {
		return "", fmt.Errorf("load HashiCorp target manifest for runtime identity: %w", err)
	}
	if manifest.ClusterID != cfg.ClusterID || manifest.GroupID != h.GroupID || manifest.Generation != h.Generation || manifest.Epoch != cfg.AuthEpoch {
		return "", fmt.Errorf("%w: HashiCorp target manifest does not match runtime identity", cm.ErrMigrationMismatch)
	}
	targetMembers := make(map[string]cm.HashiCorpTargetMember, len(manifest.Members))
	for _, member := range manifest.Members {
		targetMembers[member.NodeID] = member
	}
	if membership == nil {
		runtimeMembers := make(map[string]string, len(h.Members))
		for _, member := range h.Members {
			runtimeMembers[member.ID] = member.Address
		}
		if len(runtimeMembers) != len(manifest.Members) {
			return "", fmt.Errorf("%w: target member count differs from runtime static membership", cm.ErrMigrationMismatch)
		}
		for _, member := range manifest.Members {
			if address, ok := runtimeMembers[member.NodeID]; !ok || address != member.Address {
				return "", fmt.Errorf("%w: target member %q does not match runtime static membership", cm.ErrMigrationMismatch, member.NodeID)
			}
		}
		for _, member := range manifest.Members {
			if member.NodeID == cfg.ReplicaID {
				if member.Address != h.Advertise || member.Incarnation != cfg.Incarnation || member.Epoch != cfg.AuthEpoch {
					return "", fmt.Errorf("%w: target local member %q does not match runtime identity", cm.ErrMigrationMismatch, cfg.ReplicaID)
				}
				if pin, ok := h.PeerCertificates[member.NodeID]; ok && strings.ToLower(strings.TrimSpace(pin)) != member.CertificateFingerprint {
					return "", fmt.Errorf("%w: target certificate pin for local member %q differs from runtime", cm.ErrMigrationMismatch, cfg.ReplicaID)
				}
				return member.PeerNodeID, nil
			}
		}
		return "", fmt.Errorf("%w: HashiCorp target manifest has no local member %q", cm.ErrMigrationMismatch, cfg.ReplicaID)
	}
	overlap := 0
	for _, member := range membership.Members {
		targetMember, original := targetMembers[member.ID]
		if !original {
			if member.PeerNodeID == "" || member.Incarnation == "" || member.Epoch == 0 {
				return "", fmt.Errorf("%w: plan-added member %q has no complete identity binding", cm.ErrMigrationMismatch, member.ID)
			}
			continue
		}
		overlap++
		if member.Address != targetMember.Address {
			return "", fmt.Errorf("%w: planned member %q address differs from target manifest", cm.ErrMigrationMismatch, member.ID)
		}
		if member.PeerNodeID != "" && (member.PeerNodeID != targetMember.PeerNodeID || member.Incarnation != targetMember.Incarnation || member.Epoch != targetMember.Epoch) {
			return "", fmt.Errorf("%w: planned member %q identity differs from target manifest", cm.ErrMigrationMismatch, member.ID)
		}
		if set := membership.PeerCertificateSet(member.ID); len(set) > 0 {
			fingerprint := strings.ToLower(strings.TrimSpace(targetMember.CertificateFingerprint))
			matched := false
			for _, candidate := range set {
				if candidate == fingerprint {
					matched = true
					break
				}
			}
			if fingerprint != "" && !matched {
				return "", fmt.Errorf("%w: planned certificate pin for member %q differs from target manifest", cm.ErrMigrationMismatch, member.ID)
			}
		} else if pin := strings.ToLower(strings.TrimSpace(membership.PeerCertificates[member.ID])); pin != "" && pin != targetMember.CertificateFingerprint {
			return "", fmt.Errorf("%w: planned certificate pin for member %q differs from target manifest", cm.ErrMigrationMismatch, member.ID)
		}
	}
	if overlap == 0 {
		return "", fmt.Errorf("%w: membership plan does not overlap the target manifest", cm.ErrMigrationMismatch)
	}
	local, ok := membership.EffectiveMember(cfg.ReplicaID)
	if !ok || local.Address != h.Advertise {
		return "", fmt.Errorf("%w: plan has no local member %q at %q", cm.ErrMigrationMismatch, cfg.ReplicaID, h.Advertise)
	}
	if local.PeerNodeID != "" {
		if local.Incarnation != cfg.Incarnation || local.Epoch != cfg.AuthEpoch {
			return "", fmt.Errorf("%w: plan identity for local member %q differs from runtime", cm.ErrMigrationMismatch, cfg.ReplicaID)
		}
		return local.PeerNodeID, nil
	}
	if targetMember, original := targetMembers[cfg.ReplicaID]; original {
		if targetMember.Address != h.Advertise || targetMember.Incarnation != cfg.Incarnation || targetMember.Epoch != cfg.AuthEpoch {
			return "", fmt.Errorf("%w: target local member %q does not match runtime identity", cm.ErrMigrationMismatch, cfg.ReplicaID)
		}
		return targetMember.PeerNodeID, nil
	}
	return "", fmt.Errorf("%w: plan-added local member %q has no identity binding", cm.ErrMigrationMismatch, cfg.ReplicaID)
}

func UsesHashicorpConsensus(cfg cluster.Config) bool {
	return cfg.Consensus != nil && cfg.Consensus.Engine == "hashicorp-raft"
}

type weightedRPCPeer struct {
	endpoint string
	cfg      cluster.RPCClientConfig
	mu       sync.Mutex
	client   *cluster.RPCClient
}

func (p *weightedRPCPeer) call(ctx context.Context, req raft.Request) (raft.Response, error) {
	p.mu.Lock()
	if p.client == nil {
		c, err := cluster.DialRPC(ctx, p.endpoint, p.cfg)
		if err != nil {
			p.mu.Unlock()
			return raft.Response{}, err
		}
		p.client = c
	}
	client := p.client
	p.mu.Unlock()
	var resp raft.Response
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

// RuntimeConfig creates authenticated Raft peers and their shared transport closer.
func RuntimeConfig(cfg cluster.Config, controlPath string, localEndpoint ...string) (raft.Config, func() error, error) {
	if cfg.Consensus == nil {
		return raft.Config{}, nil, errors.New("consensus membership required")
	}
	members := cfg.Consensus.Members
	if len(members) == 0 {
		endpoint := cfg.MetaServer
		if len(localEndpoint) > 0 {
			endpoint = localEndpoint[0]
		}
		members = []cluster.ConsensusMember{{ID: cfg.ReplicaID, Endpoint: endpoint, Weight: 1, Priority: 100, Region: cfg.Region}}
	}
	r := raft.Config{ClusterID: cfg.Consensus.GroupID, NodeID: cfg.ReplicaID, MaxEntryBytes: 44 << 20, MaxBatchEntries: 32}
	peers := map[string]*weightedRPCPeer{}
	for _, m := range members {
		r.Members = append(r.Members, raft.Member{ID: m.ID, Weight: m.Weight, Priority: m.Priority})
		if m.ID == cfg.ReplicaID {
			continue
		}
		peers[m.ID] = &weightedRPCPeer{endpoint: strings.TrimRight(m.Endpoint, "/") + controlPath, cfg: cluster.RPCClientConfig{ClusterID: cfg.ClusterID, NodeID: cfg.NodeID, AccessKeyID: cfg.ReplicaAccessKeyID, SecretAccessKey: cfg.ReplicaSecretAccessKey, MaxMessageBytes: 64 << 20}}
	}
	r.Call = func(ctx context.Context, target string, req raft.Request) (raft.Response, error) {
		p := peers[target]
		if p == nil {
			return raft.Response{}, errors.New("unknown consensus target")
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

// ResolveBootstrap resolves a one-time voter image relative to its identity file.
func ResolveBootstrap(cfg *cluster.Config, identityPath string) {
	if cfg.Consensus == nil || cfg.Consensus.BootstrapFile == "" {
		return
	}
	c := *cfg.Consensus
	if !filepath.IsAbs(c.BootstrapFile) {
		c.BootstrapFile = filepath.Join(filepath.Dir(conf.ExpandUser(identityPath)), c.BootstrapFile)
	}
	cfg.Consensus = &c
}

// InstallBootstrap consumes the one-time initial hard-state file
// before any election can start. Losing runtime state later enters quorum-
// certified recovery; it cannot silently recreate a voter with a blank term.
func InstallBootstrap(cfg cluster.Config, directory string) error {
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
	verify := raft.Config{Directory: targetDir, ClusterID: cfg.Consensus.GroupID, NodeID: cfg.ReplicaID, MaxEntryBytes: 44 << 20,
		Apply: func(context.Context, uint64, uint64, []byte) error { return nil },
		Call: func(context.Context, string, raft.Request) (raft.Response, error) {
			return raft.Response{}, raft.ErrNotReady
		},
	}
	for _, m := range cfg.Consensus.Members {
		verify.Members = append(verify.Members, raft.Member{ID: m.ID, Weight: m.Weight, Priority: m.Priority})
	}
	node, err := raft.Open(verify)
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
