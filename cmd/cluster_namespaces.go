package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/clusterbackup"
	"github.com/lfhy/compactfs/fs/clusterfs"
	"github.com/lfhy/compactfs/fs/clusterstore"
	"github.com/lfhy/compactfs/fs/meta"
)

const namespaceCapability = "namespace:v2"

// Explicit capability admission prevents a pre-scope Data/Compute binary from
// joining a multi-user pool and failing only after a client starts uploading.
func namespaceRegistry(cfg cluster.Config, next cluster.RPCHandler) cluster.RPCHandler {
	return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if cfg.MultiUser && (method == "node.register" || method == "node.heartbeat") {
			var node cluster.NodeRegistration
			if err := json.Unmarshal(raw, &node); err == nil {
				compatible := false
				for _, capability := range node.Capabilities {
					compatible = compatible || capability == namespaceCapability
				}
				if !compatible {
					return nil, cluster.Error(cluster.CodePermissionDenied, "node lacks namespace protocol v2")
				}
			}
		}
		return next(ctx, p, method, raw)
	}
}

// namespaceServices owns the cores and file services; metadata and placement
// are borrowed from the process owner and close after every core has drained.
type namespaceServices struct {
	Files    *clusterfs.Server
	Runtime  *storageRuntime
	Volumes  []clusterbackup.Namespace
	runtimes []*storageRuntime
	files    []*clusterfs.Server
}

func (s *namespaceServices) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var result error
	// Files owns all child file services once the default router is published.
	if s.Files != nil {
		result = s.Files.Close(ctx)
	} else {
		for _, f := range s.files {
			result = errors.Join(result, f.Close(ctx))
		}
	}
	if result != nil {
		return result
	}
	for i := len(s.runtimes) - 1; i >= 0; i-- {
		result = errors.Join(result, s.runtimes[i].Close())
	}
	return result
}

func ensureConfiguredNamespaces(ctx context.Context, engine meta.Engine, cfg cluster.Config) error {
	persisted, err := meta.ReadNamespaces(ctx, engine)
	if err != nil {
		return err
	}
	desired := map[string]string{"": ""}
	for name, id := range cfg.Namespaces {
		name, err = cluster.CanonicalNamespace(name)
		if err != nil {
			return err
		}
		desired[name] = id
	}
	for name, id := range persisted {
		if actual, ok := desired[name]; !ok || actual != id {
			return fmt.Errorf("configured namespaces omit or change persisted namespace %q", name)
		}
	}
	if !cfg.MultiUser && len(persisted) == 1 {
		return nil
	}
	return meta.EnsureNamespaces(ctx, engine, desired)
}

func (c *serverCommand) openNamespaceServices(ctx context.Context, cfg cluster.Config, engine meta.Engine, store *clusterstore.Store, authority *cluster.Authority, registry *cluster.Registry, issuer cluster.Issuer, authenticate cluster.Authenticator, keys map[string]cluster.Identity, other cluster.RPCHandler, gate func(context.Context) error) (_ *namespaceServices, err error) {
	if err := ensureConfiguredNamespaces(ctx, engine, cfg); err != nil {
		return nil, err
	}
	services := &namespaceServices{}
	defer func() {
		if err != nil {
			err = errors.Join(err, services.Close())
		}
	}()
	compute, err := newComputeRPCHandler(authority, registry, c.compression, issuer)
	if err != nil {
		return nil, err
	}
	children := make(map[string]*clusterfs.Server)
	ids := cfg.NamespaceIDs()
	// Build the default service last, after its immutable routing table exists.
	sort.Slice(ids, func(i, j int) bool {
		if ids[i] == "" {
			return false
		}
		if ids[j] == "" {
			return true
		}
		return ids[i] < ids[j]
	})
	for _, id := range ids {
		opts := *c.storage
		opts.namespaceID = id
		opts.injectBackend, err = store.Scope(id)
		if err != nil {
			return nil, err
		}
		opts.injectMetadata = engine
		if cfg.MultiUser {
			opts.injectMetadata, err = meta.Scope(engine, id)
			if err != nil {
				return nil, err
			}
			opts.metadataBackup = false // coordinated all-namespace checkpoints only
		}
		opts.injectMetadataLocked = true
		if id != "" {
			// Cache/raw ownership is distinct even though native DB storage is shared.
			opts.metadataPath = c.storage.metadataPath + ".namespace-" + id
			if opts.cacheRoot != "" {
				opts.cacheRoot = filepath.Join(opts.cacheRoot+".namespaces", id)
			}
		}
		remoteCodec, closeCodec, err := newMetaCompression(authority, registry, &opts, c.compression, issuer)
		if err != nil {
			return nil, err
		}
		runtime, err := openStorageWithCodec(&opts, remoteCodec, closeCodec)
		if err != nil {
			return nil, err
		}
		services.runtimes = append(services.runtimes, runtime)
		fileConfig := clusterfs.ServerConfig{NamespaceID: id, FileSystem: runtime.FileSystem, Store: opts.injectBackend.(*clusterstore.Store), DataKeys: cfg.NodeKeys, Encoder: runtime.Codec.Name(), Gate: gate, ClusterID: cfg.ClusterID, NodeID: cfg.MetaNodeID, Keys: keys, Authenticate: authenticate, Issue: issuer, Authority: authority, Compute: compute}
		if id == "" {
			fileConfig.Namespaces, fileConfig.Other = children, other
		}
		files, err := clusterfs.NewServer(fileConfig)
		if err != nil {
			return nil, err
		}
		services.files = append(services.files, files)
		if id == "" {
			services.Files, services.Runtime = files, runtime
		} else {
			children[id] = files
		}
		if cfg.MultiUser {
			name := ""
			for n, namespaceID := range cfg.Namespaces {
				if namespaceID == id {
					name, _ = cluster.CanonicalNamespace(n)
					break
				}
			}
			services.Volumes = append(services.Volumes, clusterbackup.Namespace{Name: name, ID: id, VolumeID: runtime.FileSystem.VolumeID(), Format: runtime.FileSystem.Format()})
		}
	}
	return services, nil
}
