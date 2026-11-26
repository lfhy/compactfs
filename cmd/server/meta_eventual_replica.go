package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
	"github.com/lfhy/compactfs/utils"
)

// MetadataReplicaServer owns a replication-only eventual Meta process. It
// opens no Namespace RAM view or placement index and serves no files. Optional
// Gateway registration exposes only its fixed follower route. Native state is
// available only through the authenticated, pinned replication stream.
type MetadataReplicaServer struct {
	command  *Command
	Identity cluster.Config
}

func (s *MetadataReplicaServer) Run(ctx context.Context) (result error) {
	c, cfg := s.command, s.Identity
	if c == nil || c.storage == nil || !c.eventual.enabled() || !c.eventual.replicaOnly {
		return errors.New("metadata replica requires explicit eventual replica-only configuration")
	}
	home, err := c.eventual.HomeConfig(cfg)
	if err != nil {
		return err
	}
	source, err := c.eventual.SourcePrincipal(cfg)
	if err != nil {
		return err
	}
	unlock, err := utils.LockState(c.storage.MetadataPath())
	if err != nil {
		return err
	}
	defer unlock()
	selection, err := c.storage.MetadataOptions()
	if err != nil {
		return err
	}
	base, err := replica.OpenReplicaStore(ctx, replica.ReplicaStoreConfig{Options: selection, Home: home, Limits: meta.MutationSnapshotLimits{MaxBytes: int64(c.eventual.snapshotBytes)}})
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, base.Close()) }()
	receiver, err := replica.NewEventualReceiver(ctx, replica.EventualReceiverConfig{Engine: base, ReplicaID: c.eventual.replicaID, Home: home, SourcePrincipal: source, Snapshot: &replica.EventualSnapshotReceiverConfig{Store: base, Directory: filepath.Dir(selection.Path), MaxBytes: c.eventual.snapshotBytes}})
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, receiver.Close()) }()
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: cfg.ClusterID, NodeID: cfg.MetaNodeID, Keys: cfg.Identities, Handler: receiver.HandleRPC, MaxMessageBytes: replica.EventualRPCMessageBytes, MaxInflight: 1, MaxConnections: 4, MaxCallDuration: max(c.eventual.timeout, c.eventual.snapshotTimeout)})
	if err != nil {
		return err
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		result = errors.Join(result, rpc.Close(stop))
	}()
	mux := http.NewServeMux()
	mux.Handle("/v1/control", rpc)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	listen := c.metadataReplicaListen
	if listen == nil {
		listen = net.Listen
	}
	listener, err := listen("tcp", c.listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	if c.gatewayOptions.Explicit || c.externalAuth {
		endpoint, err := clusterruntime.Advertise(listener.Addr(), c.advertise)
		if err != nil {
			return err
		}
		stopGateway := clusterruntime.RegisterGateway(ctx, clusterruntime.GatewayDefault(c.gatewayOptions), c.gatewayKey, clustergateway.Registration{ID: c.eventual.replicaID, Kind: "meta", Role: "follower", Epoch: cfg.AuthEpoch, Region: cfg.Region, Endpoint: endpoint, ClusterID: cfg.ClusterID})
		defer stopGateway()
	}
	fmt.Fprintf(os.Stderr, "compactfs metadata replica ready replica=%s listen=%s home=%s metadata=%s\n", c.eventual.replicaID, listener.Addr(), home.HomeEpoch, c.storage.MetadataPath())
	// ServeListener owns accepted sockets, including upgraded WebSockets.
	// Returning closes them; RPC.Close then joins handlers before receiver and
	// its borrowed native engine are closed by the remaining defers.
	return clusterruntime.ServeListener(ctx, listener, mux)
}
