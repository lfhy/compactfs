package files

import (
	"context"
	"errors"
	"syscall"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/option"
)

// Storage owns either a local core or its remote connection. Close it after all
// export adapters have stopped, before closing any injected local resources.
type Storage interface {
	core.Access
	Close() error
}

func Open(ctx context.Context, config option.Config, options ...option.Option) (Storage, error) {
	for _, apply := range options {
		if apply == nil {
			return nil, errors.New("nil storage option")
		}
		apply(&config)
	}
	if config.Remote == nil {
		return core.New(config)
	}
	if config.Namespace != nil || config.Metadata != nil || config.Chunks != nil || config.Staging != nil || config.Cache != nil {
		return nil, errors.New("remote storage cannot own local namespace, backend or cache resources")
	}
	remote := *config.Remote
	if remote.CredentialsFile != "" {
		cfg, e := cluster.LoadConfig(remote.CredentialsFile)
		if e != nil {
			return nil, e
		}
		if cfg.Role != "client" && cfg.Role != "reader" {
			return nil, errors.New("mount requires client or reader credentials")
		}
		if remote.NamespaceID != "" && remote.NamespaceID != cfg.NamespaceID {
			return nil, errors.New("credential namespace differs from requested namespace")
		}
		remote.NamespaceID = cfg.NamespaceID
		if remote.Server == "" {
			remote.Server = cfg.MetaServer
		}
		if remote.ClusterID == "" {
			remote.ClusterID = cfg.ClusterID
		}
		if remote.NodeID == "" {
			remote.NodeID = cfg.MetaNodeID
		}
		if remote.AccessKeyID == "" {
			remote.AccessKeyID = cfg.AccessKeyID
		}
		if remote.SecretAccessKey == "" {
			remote.SecretAccessKey = cfg.SecretAccessKey
		}
	}
	client, err := Dial(ctx, ClientConfig{NamespaceID: remote.NamespaceID, Server: remote.Server, ClusterID: remote.ClusterID, NodeID: remote.NodeID, AccessKeyID: remote.AccessKeyID, SecretAccessKey: remote.SecretAccessKey, HTTPClient: remote.HTTPClient, DataRoute: remote.DataRoute, Consistency: remote.Consistency, MetadataCache: remote.MetadataCache})
	if err != nil {
		return nil, err
	}
	if remote.WholeFileCoalesce != nil {
		if err := client.EnableWholeFileCoalescing(remote.WholeFileCoalesce.Window, remote.WholeFileCoalesce.MaxItems); err != nil {
			if remote.WholeFileCoalesce.Optional && errors.Is(err, syscall.ENOTSUP) {
				// Automatic policy on a mixed-version cluster: keep the
				// scalar lane instead of refusing to open the export.
			} else {
				_ = client.Close()
				return nil, err
			}
		}
	}
	return client, nil
}
