package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
	"github.com/lfhy/compactfs/utils"
)

func (c *Command) runMeta(ctx context.Context, cfg cluster.Config) (result error) {
	authority, err := cfg.Authority()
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
	registration := namespaceRegistry(cfg, registry.Handle)
	bootstrap, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: cfg.ClusterID, NodeID: cfg.NodeID, Keys: authKeys, Authenticate: authenticate, Handler: registration})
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
	var replication atomic.Pointer[metadataDelivery]
	mux := http.NewServeMux()
	mux.Handle("/nodes/", clusterNodeHandler(forward, computeForward))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		if active.Load() == nil || len(storageMembers(registry, cfg)) < clusterstore.Replicas {
			http.Error(w, "waiting for three data nodes", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	if c.eventual.enabled() {
		mux.HandleFunc("/replicationz", func(w http.ResponseWriter, r *http.Request) {
			delivery := replication.Load()
			if delivery == nil {
				http.Error(w, "metadata replication initializing", http.StatusServiceUnavailable)
				return
			}
			status, err := delivery.Status(r.Context())
			if err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(status)
		})
	}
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
		return cluster.VerifyReceipt(keys.ReceiptKey, clusterdata.ReceiptBytes(r), r.Signature)
	}})
	if err != nil {
		return err
	}
	defer client.Close()
	index := conf.ExpandUser(c.clusterIndex)
	if index == "" {
		index = c.storage.MetadataPath() + ".cluster-objects.db"
	}
	index, err = filepath.Abs(index)
	if err != nil {
		return err
	}
	metadata, err := filepath.Abs(c.storage.MetadataPath())
	if err != nil {
		return err
	}
	if index == metadata {
		return errors.New("cluster-index and metadata must be different paths")
	}
	unlock, err := utils.LockState(index)
	if err != nil {
		return err
	}
	defer unlock()
	store, err := clusterstore.Open(clusterstore.Config{DataVolumeBytes: c.dataVolumeBytes, DataVolumeObjects: c.dataVolumeObjects, DataVolumeSlots: c.dataVolumeSlots, PrepareTTL: c.placementPrepareTTL, Path: index, Region: cfg.Region, Client: client, Nodes: func() []clusterstore.Member {
		return storageMembers(registry, cfg)
	}})
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, store.Close()) }()
	if err := store.BindAuthorityIdentity(ctx); err != nil {
		return err
	}
	unlockMetadata, err := utils.LockState(metadata)
	if err != nil {
		return err
	}
	defer unlockMetadata()
	selection, err := c.storage.MetadataOptions()
	if err != nil {
		return err
	}
	namespace, err := meta.Open(selection)
	if err != nil {
		return err
	}
	var home *replica.HomeEngine
	if c.eventual.enabled() {
		homeConfig, configErr := c.eventual.HomeConfig(cfg)
		if configErr != nil {
			return errors.Join(configErr, namespace.Close())
		}
		home, err = replica.NewHomeEngine(ctx, namespace, homeConfig)
		if err != nil {
			return errors.Join(err, namespace.Close())
		}
		namespace = home
	}
	defer func() { result = errors.Join(result, namespace.Close()) }()
	var delivery *metadataDelivery
	var capture *metadataSnapshotCapture
	defer func() {
		if capture != nil {
			result = errors.Join(result, capture.Close())
		}
	}()
	defer func() {
		if delivery != nil {
			delivery.Close()
		}
	}()
	services, err := c.openNamespaceServices(ctx, cfg, namespace, store, authority, registry, issuer, nil, authenticate, authKeys, registration, nil, nil, false)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, services.Close()) }()
	if home != nil {
		capture, err = newMetadataSnapshotCapture(selection.Path, services, home, meta.MutationSnapshotLimits{MaxBytes: int64(c.eventual.snapshotBytes)})
		if err != nil {
			return err
		}
		// Capture borrows core/file services. Seal and join it before services.Close;
		// immutable readers remain owned by senders until delivery.Close below.
		defer capture.StopCaptures()
		delivery, err = startMetadataDelivery(ctx, cfg, c.eventual, home, capture.Capture)
		if err != nil {
			return err
		}
		replication.Store(delivery)
	}
	files, runtime := services.Files, services.Runtime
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
