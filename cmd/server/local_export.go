package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

// runLocalExport owns one local storage runtime and exposes that exact
// namespace through the Files protocol. It is deliberately separate from the
// distributed Meta path: no placement store, Data registration, replica
// quorum, or consensus engine is opened here. A storage host and all clients
// must use this one service for a shared fixed backend such as RAID0.
func (c *Command) runLocalExport(ctx context.Context, cfg cluster.Config) (result error) {
	if c.rawFirst {
		return errors.New("--raw-first requires distributed placement; local-export uses local storage writeback")
	}
	if c.externalAuth {
		return errors.New("--local-export requires --external-auth=false and the static Meta identity catalog")
	}
	if c.eventual.enabled() {
		return errors.New("--local-export cannot use eventual metadata")
	}
	if cfg.AuthorityRole != "" || cfg.PeerReplicaID != "" || cfg.PeerServer != "" {
		return errors.New("--local-export cannot use a paired Meta identity")
	}
	if cfg.MultiUser || cfg.NamespaceID != "" {
		return errors.New("--local-export currently serves only the default namespace")
	}

	diagnostics, err := c.startPprof(ctx)
	if err != nil {
		return err
	}
	if diagnostics != nil {
		defer func() { result = errors.Join(result, diagnostics.Close()) }()
	}

	authority, err := cfg.Authority()
	if err != nil {
		return err
	}
	issuer, _, authenticate, authKeys, closeAuth, err := c.metaAuthentication(cfg)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, closeAuth()) }()

	runtime, err := storage.Open(c.storage)
	if err != nil {
		return err
	}
	// Runtime.Close drains local raw writeback and releases the metadata and
	// backend locks only after the Files server has stopped accepting requests.
	defer func() { result = errors.Join(result, runtime.Close()) }()

	maxIO := clusterfs.DefaultMaxIO
	if chunkSize := runtime.FileSystem.ChunkSize(); chunkSize > 0 && chunkSize < maxIO {
		maxIO = chunkSize
	}
	files, err := clusterfs.NewServer(clusterfs.ServerConfig{
		FileSystem:       runtime.FileSystem,
		Authority:        authority,
		Issue:            issuer,
		Authenticate:     authenticate,
		Keys:             authKeys,
		ClusterID:        cfg.ClusterID,
		NodeID:           cfg.NodeID,
		Encoder:          runtime.Codec.Name(),
		MaxIO:            maxIO,
		ConcurrentWrites: true,
		HomeEpoch:        cfg.Incarnation,
	})
	if err != nil {
		return err
	}
	// Register the HTTP shutdown defer after the Files close defer below so
	// requests stop before the service releases its RPC and session state.
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		result = errors.Join(result, files.Close(closeCtx))
	}()

	listener, err := net.Listen("tcp", c.listen)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: files, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute}
	serveDone := make(chan error, 1)
	go func() {
		err := server.Serve(listener)
		serveDone <- err
	}()
	defer func() {
		shutdown, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
			result = errors.Join(result, err)
		}
	}()

	backendDescription := c.storage.BackendConfig.Description()
	if cfg.Consensus != nil || cfg.ReplicaID != "" {
		fmt.Fprintf(os.Stderr, "compactfs local-export node=%s listen=%s backend=%s; consensus/replica metadata ignored, no RF3\n", cfg.NodeID, listener.Addr(), backendDescription)
	} else {
		fmt.Fprintf(os.Stderr, "compactfs local-export node=%s listen=%s backend=%s; no RF3\n", cfg.NodeID, listener.Addr(), backendDescription)
	}

	select {
	case <-ctx.Done():
		return nil
	case serveErr := <-serveDone:
		if errors.Is(serveErr, http.ErrServerClosed) {
			return nil
		}
		return serveErr
	}
}
