package cmd

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/clusterdata"
	"github.com/lfhy/compactfs/fs/clusterfs"
	"github.com/lfhy/compactfs/fs/clusterstore"
)

func (c *serverCommand) runMeta(ctx context.Context, cfg cluster.Config) (result error) {
	authority, err := cfg.Authority()
	if err != nil {
		return err
	}
	issuer, authenticate, authKeys, closeAuth, err := c.metaAuthentication(cfg)
	if err != nil {
		return err
	}
	defer closeAuth()
	registry, err := cluster.NewRegistry(c.lease)
	if err != nil {
		return err
	}
	bootstrap, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: cfg.ClusterID, NodeID: cfg.NodeID, Keys: authKeys, Authenticate: authenticate, Handler: registry.Handle})
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		result = errors.Join(result, bootstrap.Close(closeCtx))
	}()
	forward, err := clusterdata.NewForwarder(clusterdata.ForwardConfig{Resolve: func(nodeID string) (clusterdata.Node, error) {
		n, ok := registry.Lookup(nodeID)
		if !ok {
			return clusterdata.Node{}, errors.New("node lease unavailable")
		}
		return clusterdata.Node{NodeID: n.NodeID, Endpoints: n.Endpoints}, nil
	}, Authorize: func(r *http.Request, op clusterdata.Operation, t clusterdata.Transfer) error {
		return verifyDataRequest(authority, r, op, t)
	}})
	if err != nil {
		return err
	}
	defer forward.Close()
	computeForward, err := newComputeForwarder(authority, registry, c.compression)
	if err != nil {
		return err
	}
	defer computeForward.Close()
	var active atomic.Pointer[clusterfs.Server]
	mux := http.NewServeMux()
	mux.Handle("/nodes/", clusterNodeHandler(forward, computeForward))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		if active.Load() == nil || len(storageMembers(registry, cfg)) < clusterstore.Replicas {
			http.Error(w, "waiting for three data nodes", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if fs := active.Load(); fs != nil {
			fs.ServeHTTP(w, r)
			return
		}
		if r.URL.Path == "/v1/control" {
			bootstrap.ServeHTTP(w, r)
			return
		}
		http.Error(w, "metadata service initializing", http.StatusServiceUnavailable)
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
	go func() { err := server.Serve(listener); done <- err; cancelLife() }()
	defer func() {
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
			result = errors.Join(result, err)
		}
	}()
	fmt.Fprintf(os.Stderr, "compactfs meta node=%s listen=%s waiting for %d Data nodes\n", cfg.NodeID, listener.Addr(), clusterstore.Replicas)
	if err := waitStorageNodes(life, registry, cfg, clusterstore.Replicas); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		select {
		case serveErr := <-done:
			return serveErr
		default:
			return err
		}
	}
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{Authorize: authorizeDataClientWithIssuer(authority, issuer), VerifyResponse: verifyDataResponse(authority), VerifyReceipt: func(r clusterdata.Receipt) error {
		keys, ok := cfg.NodeKeys[r.NodeID]
		if !ok {
			return errors.New("unknown receipt node")
		}
		return cluster.VerifyReceipt(keys.ReceiptKey, receiptBytes(r), r.Signature)
	}})
	if err != nil {
		return err
	}
	defer client.Close()
	index := expandUser(c.clusterIndex)
	if index == "" {
		index = c.storage.metadataPath + ".cluster-objects.db"
	}
	index, err = filepath.Abs(index)
	if err != nil {
		return err
	}
	metadata, err := filepath.Abs(c.storage.metadataPath)
	if err != nil {
		return err
	}
	if index == metadata {
		return errors.New("cluster-index and metadata must be different paths")
	}
	unlock, err := lockStorageState(index)
	if err != nil {
		return err
	}
	defer unlock()
	store, err := clusterstore.Open(clusterstore.Config{Path: index, Client: client, Nodes: func() []clusterstore.Member {
		return storageMembers(registry, cfg)
	}})
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, store.Close()) }()
	if err := store.BindAuthorityIdentity(ctx); err != nil {
		return err
	}
	c.storage.injectBackend = store
	remoteCodec, closeRemoteCodec, err := newMetaCompression(authority, registry, c.storage, c.compression, issuer)
	if err != nil {
		return err
	}
	runtime, err := openStorageWithCodec(c.storage, remoteCodec, closeRemoteCodec)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, runtime.Close()) }()
	compute, err := newComputeRPCHandler(authority, registry, c.compression, issuer)
	if err != nil {
		return err
	}
	files, err := clusterfs.NewServer(clusterfs.ServerConfig{FileSystem: runtime.FileSystem, Store: store, DataKeys: cfg.NodeKeys, Encoder: runtime.Codec.Name(), ClusterID: cfg.ClusterID, NodeID: cfg.NodeID, Keys: authKeys, Authenticate: authenticate, Issue: issuer, Authority: authority, Other: registry.Handle, Compute: compute})
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		result = errors.Join(result, files.Close(closeCtx))
	}()
	active.Store(files)
	fmt.Fprintf(os.Stderr, "compactfs meta ready cluster=%s volume=%s replicas=%d metadata=%s index=%s\n", cfg.ClusterID, runtime.FileSystem.VolumeID(), clusterstore.Replicas, metadata, index)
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
