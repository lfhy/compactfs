package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
	"github.com/lfhy/compactfs/utils"
)

func addMetadataReplicaIdentities(primary *cluster.Config, configs map[string]cluster.Config, standbyServer string) error {
	standby, err := conf.NormalizeBaseURL(standbyServer, false)
	if err != nil {
		return err
	}
	type identity struct{ id, secret string }
	replicas := map[string]identity{}
	for _, id := range []string{"meta-a", "meta-b"} {
		ak, err := cluster.NewSecret()
		if err != nil {
			return err
		}
		sk, err := cluster.NewSecret()
		if err != nil {
			return err
		}
		replicas[id] = identity{ak, sk}
		primary.Identities[ak] = cluster.Identity{Principal: id, SecretAccessKey: sk, Roles: []string{"meta"}}
	}
	a := *primary
	a.ReplicaID = "meta-a"
	a.PeerReplicaID = "meta-b"
	a.AuthorityRole = "leader"
	a.PeerServer = standby
	a.ReplicaAccessKeyID = replicas["meta-a"].id
	a.ReplicaSecretAccessKey = replicas["meta-a"].secret
	b := *primary
	b.ReplicaID = "meta-b"
	b.PeerReplicaID = "meta-a"
	b.AuthorityRole = "follower"
	b.PeerServer = primary.MetaServer
	b.ReplicaAccessKeyID = replicas["meta-b"].id
	b.ReplicaSecretAccessKey = replicas["meta-b"].secret
	configs["meta-a.json"] = a
	configs["meta-b.json"] = b
	return nil
}

func (c *Command) authorityPath() string {
	if c.authorityDirectory != "" {
		return conf.ExpandUser(c.authorityDirectory)
	}
	return c.storage.MetadataPath() + ".authority"
}

func (c *Command) indexPath() string {
	if c.clusterIndex != "" {
		return conf.ExpandUser(c.clusterIndex)
	}
	return c.storage.MetadataPath() + ".cluster-objects.db"
}

func pairedConfig(c *Command, cfg cluster.Config) cm.Config {
	return cm.Config{Directory: c.authorityPath(), ClusterID: cfg.ClusterID, NodeID: cfg.ReplicaID, PeerNodeID: cfg.PeerReplicaID, Incarnation: cfg.Incarnation, Epoch: cfg.AuthEpoch, Role: cm.Role(cfg.AuthorityRole), Engine: cm.EnginePairedAuthority, EngineVersion: cm.EngineVersionV1}
}

func storageMembers(registry *cluster.Registry, cfg cluster.Config) []clusterstore.Member {
	allowed := map[string]bool{}
	for _, id := range cfg.DataNodeIDs {
		allowed[id] = true
	}
	var members []clusterstore.Member
	for _, n := range registry.Nodes() {
		if len(allowed) > 0 && !allowed[n.NodeID] {
			continue
		}
		compute := false
		for _, capability := range n.Capabilities {
			if capability == "compute" {
				compute = true
			}
		}
		if compute {
			continue
		}
		endpoints := append(append([]string(nil), n.Endpoints...), n.PublicEndpoints...)
		member := clusterstore.Member{NodeID: n.NodeID, Region: n.Region, StorageIncarnation: n.StorageIncarnation, Endpoints: endpoints, Healthy: true}
		applyStorageCapacity(&member, n)
		members = append(members, member)
	}
	return members
}

func waitStorageNodes(ctx context.Context, registry *cluster.Registry, cfg cluster.Config, count int) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if len(storageMembers(registry, cfg)) >= count {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func installDataGates(ctx context.Context, registry *cluster.Registry, cfg cluster.Config, status cm.Status) error {
	if len(cfg.DataNodeIDs) < clusterstore.Replicas {
		return errors.New("paired Meta requires the complete configured Data node set")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second}
	for _, id := range cfg.DataNodeIDs {
		n, ok := registry.Lookup(id)
		if !ok || len(n.Endpoints) == 0 {
			return fmt.Errorf("all configured Data nodes must ACK authority gate: %s unavailable", id)
		}
		keys, ok := cfg.NodeKeys[id]
		if !ok {
			return errors.New("missing Data gate keys")
		}
		next := cluster.AuthorityGateState{Version: cluster.ProtocolVersion, ClusterID: cfg.ClusterID, NodeID: id, Epoch: status.Epoch, Incarnation: status.Incarnation}
		if err := cluster.InstallAuthorityGate(ctx, client, n.Endpoints[0], keys, next); err != nil {
			return fmt.Errorf("Data %s gate: %w", id, err)
		}
	}
	return nil
}

// A compute lease is published only after its node acknowledges the current
// authority gate. Compute availability never participates in RF3 activation;
// a failed registration leaves the scheduler's CPU fallback available.
func alignComputeRegistration(ctx context.Context, client *http.Client, cfg cluster.Config, status cm.Status, p cluster.Principal, method string, raw json.RawMessage) (json.RawMessage, error) {
	if status.Role != cm.Leader || method != "node.register" && method != "node.heartbeat" {
		return raw, nil
	}
	var node cluster.NodeRegistration
	if err := json.Unmarshal(raw, &node); err != nil {
		return raw, nil // Registry returns its own bounded validation error.
	}
	compute := false
	for _, capability := range node.Capabilities {
		compute = compute || capability == "compute"
	}
	if !compute {
		return raw, nil
	}
	role := func(want string) bool {
		for _, value := range p.Roles {
			if value == want {
				return true
			}
		}
		return false
	}
	keys, ok := cfg.NodeKeys[node.NodeID]
	if !ok || node.NodeID != p.ID || !role("node") || !role("compute") || len(node.Endpoints) != 1 {
		return nil, cluster.Error(cluster.CodePermissionDenied, "compute node identity required")
	}
	if _, err := conf.NormalizeBaseURL(node.Endpoints[0], false); err != nil {
		return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid compute gate endpoint")
	}
	if method == "node.register" || node.AuthorityEpoch != status.Epoch || node.AuthorityIncarnation != status.Incarnation {
		next := cluster.AuthorityGateState{Version: cluster.ProtocolVersion, ClusterID: cfg.ClusterID, NodeID: node.NodeID, Epoch: status.Epoch, Incarnation: status.Incarnation}
		if err := cluster.InstallAuthorityGate(ctx, client, node.Endpoints[0], keys, next); err != nil {
			return nil, cluster.Error(cluster.CodeUnavailable, "compute authority gate was not acknowledged")
		}
		node.AuthorityEpoch, node.AuthorityIncarnation = status.Epoch, status.Incarnation
		return json.Marshal(node)
	}
	return raw, nil
}

func registerPlacement(a *cm.Authority, store *clusterstore.Store) error {
	if err := a.RegisterNativeBatch("placement", store.Apply, store.ApplyBatch); err != nil {
		return err
	}
	if err := a.RegisterWatermark("placement", store.AppliedSequence); err != nil {
		return err
	}
	store.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		_, err := a.Transact(ctx, "placement", prepare)
		return err
	})
	// Consensus is the immutable engine identity bound by Authority.Open, not
	// transient readiness. Unsupported engines keep the scalar publication API.
	if a.Status().Consensus == string(cm.EngineWeightedRaft) {
		// Placement publication may carry one dependent namespace and/or
		// writerlease command. Declare the conservative superset before prepare
		// so group commit can isolate a shared-domain caller without invoking a
		// once-only prepare again.
		domains := []string{"placement", "namespace", writerlease.Domain}
		store.SetBatchCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) error {
			_, err := a.TransactBatchHinted(ctx, domains, prepare)
			return err
		})
		store.SetBatchWithProofCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) (*cm.PostCommitProof, error) {
			_, proof, err := a.TransactBatchWithPostCommitProofHinted(ctx, domains, prepare)
			return proof, err
		})
	}
	return nil
}

func (c *Command) runPairedMeta(ctx context.Context, cfg cluster.Config) (result error) {
	if cfg.ReplicaID == "" || cfg.AuthorityRole == "" {
		return errors.New("paired Meta role config required")
	}
	if len(cfg.DataNodeIDs) < clusterstore.Replicas {
		return errors.New("paired Meta requires at least three configured Data nodes")
	}
	authority, err := cm.Open(pairedConfig(c, cfg))
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, authority.Close()) }()
	tickets, err := cfg.Authority()
	if err != nil {
		return err
	}
	issuer, _, authenticate, authKeys, closeAuth, err := c.metaAuthentication(cfg)
	if err != nil {
		return err
	}
	defer closeAuth()
	registry, err := cluster.NewRegistry(c.lease)
	if err != nil {
		return err
	}
	unlockMetadata, err := utils.LockState(c.storage.MetadataPath())
	if err != nil {
		return err
	}
	defer unlockMetadata()
	unlockIndex, err := utils.LockState(c.indexPath())
	if err != nil {
		return err
	}
	defer unlockIndex()
	selected, err := c.storage.MetadataOptions()
	if err != nil {
		return err
	}
	base, err := meta.Open(selected)
	if err != nil {
		return err
	}
	namespace, err := replica.NewEngine(base, authority, "namespace")
	if err != nil {
		_ = base.Close()
		return err
	}
	defer func() { result = errors.Join(result, namespace.Close()) }()
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{Authorize: authorizeDataClientWithIssuer(tickets, issuer), VerifyResponse: verifyDataResponse(tickets), VerifyReceipt: func(r clusterdata.Receipt) error {
		keys, ok := cfg.NodeKeys[r.NodeID]
		if !ok {
			return errors.New("unknown receipt node")
		}
		return cluster.VerifyReceipt(keys.ReceiptKey, clusterdata.ReceiptBytes(r), r.Signature)
	}})
	if err != nil {
		return err
	}
	defer client.Close()
	store, err := clusterstore.Open(clusterstore.Config{Path: c.indexPath(), Client: client, Nodes: func() []clusterstore.Member { return storageMembers(registry, cfg) }})
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, store.Close()) }()
	if err := registerPlacement(authority, store); err != nil {
		return err
	}
	peerServer := cfg.PeerServer
	if c.peerServer != "" {
		peerServer = c.peerServer
	}
	peerServer, err = conf.NormalizeBaseURL(peerServer, false)
	if err != nil {
		return err
	}
	peer, err := cm.NewRPCPeer(peerServer+"/v1/control", cluster.RPCClientConfig{ClusterID: cfg.ClusterID, NodeID: cfg.MetaNodeID, AccessKeyID: cfg.ReplicaAccessKeyID, SecretAccessKey: cfg.ReplicaSecretAccessKey})
	if err != nil {
		return err
	}
	defer peer.Close()
	if err := authority.SetPeer(peer); err != nil {
		return err
	}
	var backupMu sync.RWMutex
	var backupHandler cluster.RPCHandler
	var active atomic.Pointer[clusterfs.Server]
	gateTransport := http.DefaultTransport.(*http.Transport).Clone()
	gateTransport.Proxy = nil
	defer gateTransport.CloseIdleConnections()
	gateClient := &http.Client{Transport: gateTransport, Timeout: 5 * time.Second}
	registration := namespaceRegistry(cfg, registry.Handle)
	migrationAdmin := newMetaMigrationAdminHandler(authority, active.Load)
	migrationAdmin = newMetaServingDrainForwarder(cfg, authority.Status, migrationAdmin, servingDrainHoldVerifier(authority))
	other := func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if isMigrationAdminMethod(method) {
			return migrationAdmin(ctx, p, method, raw)
		}
		if strings.HasPrefix(method, "authority.") {
			return authority.HandleRPC(ctx, p, method, raw)
		}
		if method == "backup.create" || method == "backup.namespace.create" {
			backupMu.RLock()
			handler := backupHandler
			backupMu.RUnlock()
			if handler == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "metadata backup is initializing")
			}
			return handler(ctx, p, method, raw)
		}
		raw, err := alignComputeRegistration(ctx, gateClient, cfg, authority.Status(), p, method, raw)
		if err != nil {
			return nil, err
		}
		return registration(ctx, p, method, raw)
	}
	bootstrap, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: cfg.ClusterID, NodeID: cfg.MetaNodeID, Keys: authKeys, Authenticate: authenticate, Handler: other, MaxMessageBytes: 64 << 20})
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		result = errors.Join(result, bootstrap.Close(closeCtx))
	}()
	forward, err := clusterdata.NewForwarder(clusterdata.ForwardConfig{Resolve: func(id string) (clusterdata.Node, error) {
		n, ok := registry.Lookup(id)
		if !ok {
			return clusterdata.Node{}, errors.New("Data lease unavailable")
		}
		return clusterdata.Node{NodeID: id, Endpoints: n.Endpoints}, nil
	}, Authorize: func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer) error {
		if err := authority.Check(r.Context()); err != nil {
			return err
		}
		return verifyDataRequest(tickets, r, op, tr)
	}})
	if err != nil {
		return err
	}
	defer forward.Close()
	computeForward, err := newComputeForwarder(tickets, registry, c.compression)
	if err != nil {
		return err
	}
	defer computeForward.Close()
	mux := http.NewServeMux()
	mux.Handle("/nodes/", clusterNodeHandler(forward, computeForward))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if active.Load() == nil || authority.Check(r.Context()) != nil {
			http.Error(w, "metadata replica not active", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/replicaz", func(w http.ResponseWriter, _ *http.Request) {
		s := authority.Status()
		if !s.Ready {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(s)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if files := active.Load(); files != nil && r.URL.Path != "/v1/control" {
			files.ServeHTTP(w, r)
			return
		}
		if r.URL.Path == "/v1/control" {
			if files := active.Load(); files != nil {
				files.ServeHTTP(w, r)
			} else {
				bootstrap.ServeHTTP(w, r)
			}
			return
		}
		http.Error(w, "metadata replica initializing", http.StatusServiceUnavailable)
	})
	listener, err := net.Listen("tcp", c.listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	life, cancelLife := context.WithCancel(ctx)
	defer cancelLife()
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute}
	done := make(chan error, 1)
	stopGateway, err := c.registerMetaGateway(life, listener.Addr(), cfg)
	if err != nil {
		return err
	}
	defer stopGateway()
	go func() { done <- server.Serve(listener); cancelLife() }()
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(stop); err != nil {
			_ = server.Close()
			result = errors.Join(result, err)
		}
	}()
	fmt.Fprintf(os.Stderr, "compactfs paired Meta replica=%s role=%s listen=%s peer=%s\n", cfg.ReplicaID, cfg.AuthorityRole, listener.Addr(), peerServer)
	if cfg.AuthorityRole == string(cm.Follower) {
		if err := authority.Recover(life); err != nil {
			return err
		}
		select {
		case err := <-done:
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return err
		case <-ctx.Done():
			return nil
		}
	}
	if err := waitStorageNodes(life, registry, cfg, len(cfg.DataNodeIDs)); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	for {
		err = authority.Recover(life)
		if err == nil {
			break
		}
		if errors.Is(err, cm.ErrDiverged) {
			return err
		}
		if life.Err() != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		fmt.Fprintf(os.Stderr, "compactfs paired Meta waiting for synchronous peer: %v\n", err)
		timer := time.NewTimer(time.Second)
		select {
		case <-life.Done():
			timer.Stop()
			return life.Err()
		case <-timer.C:
		}
	}
	if err := authority.Activate(life, func(ctx context.Context, s cm.Status) error { return installDataGates(ctx, registry, cfg, s) }); err != nil {
		return err
	}
	if err := store.BindAuthorityIdentity(life); err != nil {
		return err
	}
	// The outer owner retains the native metadata lock and both stores until
	// all namespace cores and file sessions have closed.
	c.storage = c.storage.WithoutMetadataBackup()
	services, err := c.openNamespaceServices(life, cfg, namespace, store, tickets, registry, issuer, nil, authenticate, authKeys, other, authority.Check, nil, false, namespaceAuthorityScope{authority: authority})
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, services.Close()) }()
	files, runtime := services.Files, services.Runtime
	backupMu.Lock()
	backupHandler = newNamespaceBackupHandler(services.roots.backupSource(), cfg.ClusterID, newClusterBackupHandler(services.roots.backupSource(), cfg.ClusterID, runtime.FileSystem.VolumeID(), services.roots.protection), services.roots.protection)
	backupMu.Unlock()
	active.Store(files)
	fmt.Fprintf(os.Stderr, "compactfs paired Meta active replica=%s epoch=%d volume=%s\n", cfg.ReplicaID, cfg.AuthEpoch, runtime.FileSystem.VolumeID())
	select {
	case err := <-done:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		return nil
	}
}

func (c *Command) runPromote(ctx context.Context, cfg cluster.Config) (result error) {
	if cfg.AuthorityRole != string(cm.Follower) && cfg.AuthorityRole != string(cm.Leader) {
		return errors.New("only a paired follower can be manually promoted")
	}
	var command []string
	if err := json.Unmarshal([]byte(c.fenceCommand), &command); err != nil || len(command) == 0 {
		return errors.New("fence-command must be a non-empty executable/arguments JSON array")
	}
	replacement, directory, err := c.prepareReplacement(cfg)
	if err != nil {
		return err
	}
	for _, path := range []string{c.storage.MetadataPath(), c.indexPath(), filepath.Join(c.authorityPath(), "authority.db")} {
		if _, err := os.Stat(path); err != nil {
			return fmt.Errorf("promotion requires existing local standby state %s: %w", path, err)
		}
	}
	unlock, err := utils.LockState(c.storage.MetadataPath())
	if err != nil {
		return err
	}
	defer unlock()
	unlockIndex, err := utils.LockState(c.indexPath())
	if err != nil {
		return err
	}
	defer unlockIndex()
	authority, resumed, err := c.openPromotionAuthority(cfg)
	if err != nil {
		return err
	}
	defer authority.Close()
	if !resumed {
		if _, err := os.Lstat(directory); !errors.Is(err, os.ErrNotExist) {
			return errors.New("replacement directory already exists; refusing to overwrite")
		}
	}
	selected, err := c.storage.MetadataOptions()
	if err != nil {
		return err
	}
	base, err := meta.Open(selected)
	if err != nil {
		return err
	}
	namespace, err := replica.NewEngine(base, authority, "namespace")
	if err != nil {
		_ = base.Close()
		return err
	}
	defer namespace.Close()
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{})
	if err != nil {
		return err
	}
	defer client.Close()
	store, err := clusterstore.Open(clusterstore.Config{Path: c.indexPath(), Client: client, Nodes: func() []clusterstore.Member { return nil }})
	if err != nil {
		return err
	}
	defer store.Close()
	if err := registerPlacement(authority, store); err != nil {
		return err
	}
	// Replay durable local decisions and verify native per-domain markers before
	// executing the irreversible fencing step. A follower never contacts its peer
	// during Recover, and prepared-only state stays invisible until Promote aborts it.
	if !resumed {
		if err := authority.Recover(ctx); err != nil {
			return fmt.Errorf("validate local standby before promotion: %w", err)
		}
	} else {
		s := authority.Status()
		native, err := meta.ReadReplicatedSequence(ctx, base, "namespace")
		if err != nil || native != s.DomainApplied["namespace"] {
			return fmt.Errorf("%w: resumed promotion namespace watermark", cm.ErrDiverged)
		}
		placement, err := store.AppliedSequence(ctx)
		if err != nil || placement != s.DomainApplied["placement"] {
			return fmt.Errorf("%w: resumed promotion placement watermark", cm.ErrDiverged)
		}
	}
	epoch := c.newEpoch
	if epoch == 0 {
		epoch = cfg.AuthEpoch + 1
	}
	incarnation := c.newIncarnation
	if incarnation == "" {
		incarnation, err = cluster.NewSecret()
		if err != nil {
			return err
		}
	}
	var proof cm.FenceProof
	if resumed {
		s := authority.Status()
		if c.newEpoch != 0 && c.newEpoch != s.Epoch || c.newIncarnation != "" && c.newIncarnation != s.Incarnation {
			return errors.New("resume requires the persisted promotion epoch and incarnation")
		}
		epoch, incarnation = s.Epoch, s.Incarnation
		proof, err = authority.FenceProof(s.FenceID)
		if err != nil || !proof.Success || proof.OldLeaderID != replacement.ReplicaID {
			return errors.New("resumed promotion lacks a successful persisted fence proof")
		}
	} else {
		proof, err = authority.Promote(ctx, cm.PromoteOptions{FenceCommand: command, OldLeaderID: cfg.PeerReplicaID, NewPeerNodeID: replacement.ReplicaID, Incarnation: incarnation, Epoch: epoch})
		if err != nil {
			return err
		}
	}
	cfg.AuthorityRole = string(cm.Leader)
	cfg.PeerReplicaID = replacement.ReplicaID
	cfg.AuthEpoch = epoch
	cfg.Incarnation = incarnation
	cfg.PeerServer, _ = conf.NormalizeBaseURL(c.peerServer, false)
	replacement.AuthorityRole = string(cm.Follower)
	replacement.PeerReplicaID = cfg.ReplicaID
	replacement.AuthEpoch = epoch
	replacement.Incarnation = incarnation
	replacement.PeerServer, _ = conf.NormalizeBaseURL(c.promotedServer, false)
	replacement.Identities, replacement.NodeKeys, replacement.DataNodeIDs = cfg.Identities, cfg.NodeKeys, append([]string(nil), cfg.DataNodeIDs...)
	if err = publishReplacement(directory, replacement, cfg.ReplicaID, proof.ID); err != nil {
		return fmt.Errorf("authority promoted but replacement config could not be published; keep service stopped: %w", err)
	}
	body, err := clusterruntime.MarshalConfig(cfg)
	if err != nil {
		return err
	}
	path := conf.ExpandUser(c.config)
	file, err := os.CreateTemp(filepath.Dir(path), ".promoted-meta-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if _, err = file.Write(body); err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(file.Name(), path); err != nil {
		return err
	}
	if err = utils.SyncDir(filepath.Dir(path)); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(struct {
		Replica, Replacement, ReplacementConfig, Metadata, Placement, Authority string
		Epoch                                                                   uint64
		Incarnation, Fence                                                      string
		Active                                                                  bool
	}{cfg.ReplicaID, replacement.ReplicaID, filepath.Join(directory, "meta.json"), filepath.Join(directory, "namespace.db"), filepath.Join(directory, "placement.db"), filepath.Join(directory, "authority"), epoch, incarnation, proof.ID, false})
}

// prepareReplacement requires an existing independently authenticated physical
// replica identity. The fenced old primary can be reused only with fresh DBs;
// it receives the complete retained WAL from the new primary on startup.
func (c *Command) prepareReplacement(cfg cluster.Config) (cluster.Config, string, error) {
	replacement, err := cluster.LoadConfig(conf.ExpandUser(c.replacementConfig))
	if err != nil {
		return cluster.Config{}, "", err
	}
	if replacement.Role != "meta" || replacement.ClusterID != cfg.ClusterID || replacement.MetaNodeID != cfg.MetaNodeID || replacement.ReplicaID == "" || replacement.ReplicaID != cfg.PeerReplicaID || replacement.ReplicaID == cfg.ReplicaID || c.newPeerReplica != "" && c.newPeerReplica != replacement.ReplicaID {
		return cluster.Config{}, "", errors.New("replacement must be the fenced old primary's distinct authenticated replica config")
	}
	identity, ok := cfg.Identities[replacement.ReplicaAccessKeyID]
	if !ok || identity.Principal != replacement.ReplicaID || identity.SecretAccessKey != replacement.ReplicaSecretAccessKey || !clusterruntime.IdentityHasRole(identity, "meta") {
		return cluster.Config{}, "", errors.New("replacement replica AKSK is not authorized by this standby")
	}
	own, ok := replacement.Identities[cfg.ReplicaAccessKeyID]
	if !ok || own.Principal != cfg.ReplicaID || own.SecretAccessKey != cfg.ReplicaSecretAccessKey || !clusterruntime.IdentityHasRole(own, "meta") {
		return cluster.Config{}, "", errors.New("replacement config does not authenticate the promoted replica")
	}
	if _, err := conf.NormalizeBaseURL(c.peerServer, false); err != nil {
		return cluster.Config{}, "", err
	}
	if _, err := conf.NormalizeBaseURL(c.promotedServer, false); err != nil {
		return cluster.Config{}, "", err
	}
	directory, err := filepath.Abs(conf.ExpandUser(c.replacementDirectory))
	if err != nil {
		return cluster.Config{}, "", err
	}
	if info, err := os.Stat(filepath.Dir(directory)); err != nil || !info.IsDir() {
		return cluster.Config{}, "", errors.New("replacement directory parent must exist")
	}
	return replacement, directory, nil
}

// A crash after the WAL promotion decision and before config publication can
// safely resume only the same fenced transition. The persisted identity wins;
// no new fence is executed and no committed history is rolled back.
func (c *Command) openPromotionAuthority(cfg cluster.Config) (*cm.Authority, bool, error) {
	f, err := os.Open(filepath.Join(c.authorityPath(), "authority.db"))
	if err != nil {
		return nil, false, err
	}
	status, inspectErr := cm.InspectRecord(f)
	err = errors.Join(inspectErr, f.Close())
	if err != nil {
		return nil, false, err
	}
	if status.ClusterID != cfg.ClusterID || status.NodeID != cfg.ReplicaID || status.PeerNodeID != cfg.PeerReplicaID {
		return nil, false, cm.ErrDiverged
	}
	resumed := status.Role == cm.Leader && status.FenceID != "" && status.Epoch >= cfg.AuthEpoch
	if resumed {
		if status.Pending || status.Committed != status.Applied {
			return nil, false, cm.ErrIndeterminate
		}
		cfg.AuthEpoch, cfg.Incarnation, cfg.AuthorityRole = status.Epoch, status.Incarnation, string(status.Role)
	} else if cfg.AuthorityRole != string(cm.Follower) {
		return nil, false, errors.New("only a paired follower can be manually promoted")
	}
	a, err := cm.Open(pairedConfig(c, cfg))
	return a, resumed, err
}

type replacementOwner struct {
	ClusterID, PromotedReplica, ReplacementReplica, Incarnation, Fence string
	Epoch                                                              uint64
}

func publishReplacement(directory string, cfg cluster.Config, promotedReplica, fence string) error {
	owner := replacementOwner{cfg.ClusterID, promotedReplica, cfg.ReplicaID, cfg.Incarnation, fence, cfg.AuthEpoch}
	body, err := json.Marshal(owner)
	if err != nil {
		return err
	}
	if err := os.Mkdir(directory, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	ownerPath := filepath.Join(directory, "promotion.json")
	previous, err := os.ReadFile(ownerPath)
	if errors.Is(err, os.ErrNotExist) {
		entries, err := os.ReadDir(directory)
		if err != nil || len(entries) != 0 {
			return errors.New("replacement directory is not an owned empty promotion target")
		}
		if err := conf.WriteNew(ownerPath, body); err != nil {
			return err
		}
	} else if err != nil || !bytes.Equal(previous, body) {
		return errors.New("replacement directory belongs to a different promotion")
	}
	body, err = clusterruntime.MarshalConfig(cfg)
	if err != nil {
		return err
	}
	path := filepath.Join(directory, "meta.json")
	previous, err = os.ReadFile(path)
	if err == nil {
		if !bytes.Equal(previous, body) {
			return errors.New("replacement config already exists with different settings")
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return conf.WriteNew(path, body)
}
