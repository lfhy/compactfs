package server

import (
	"context"
	"net"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
)

// External Auth handles client/node identity lookups and every newly approved
// STS. Physical Meta replication identities remain local for recovery.
func (c *Command) metaAuthentication(cfg cluster.Config) (cluster.Issuer, cluster.BatchIssuer, cluster.Authenticator, map[string]cluster.Identity, func() error, error) {
	if !c.externalAuth {
		authority, err := cfg.Authority()
		if err != nil {
			return nil, nil, nil, nil, nil, err
		}
		issue := func(ctx context.Context, origin string, grant cluster.Grant) (cluster.Credentials, error) {
			if err := ctx.Err(); err != nil {
				return cluster.Credentials{}, err
			}
			identity, err := cfg.AuthorizeGrant(origin, grant)
			if err != nil {
				return cluster.Credentials{}, err
			}
			return authority.Issue(identity.Principal, grant)
		}
		return issue, nil, nil, cfg.Identities, func() error { return nil }, nil
	}
	endpoint := c.authServer
	if endpoint == "" {
		endpoint = c.gatewayOptions.Gateway
	}
	if endpoint == "" {
		endpoint = conf.DefaultGatewayURL
	}
	client, err := clusterauth.NewClient(clusterauth.ClientConfig{Endpoint: endpoint, RPC: cluster.RPCClientConfig{ClusterID: cfg.ClusterID, AccessKeyID: cfg.ReplicaAccessKeyID, SecretAccessKey: cfg.ReplicaSecretAccessKey}, Epoch: cfg.AuthEpoch, Incarnation: cfg.Incarnation})
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	keys := make(map[string]cluster.Identity)
	for ak, id := range cfg.Identities {
		if clusterruntime.IdentityHasRole(id, "meta") {
			keys[ak] = id
		}
	}
	return client.Issue, client.IssueBatch, client.Lookup, keys, client.Close, nil
}

func (c *Command) registerMetaGateway(ctx context.Context, addr net.Addr, cfg cluster.Config) (func(), error) {
	if !c.gatewayOptions.Explicit && !c.externalAuth {
		return func() {}, nil
	}
	endpoint, err := clusterruntime.Advertise(addr, c.advertise)
	if err != nil {
		return nil, err
	}
	id, role := cfg.ReplicaID, cfg.AuthorityRole
	if id == "" {
		id = cfg.NodeID
	}
	if role == "" {
		role = "leader"
	}
	return clusterruntime.RegisterGateway(ctx, clusterruntime.GatewayDefault(c.gatewayOptions), c.gatewayKey, clustergateway.Registration{ID: id, Kind: "meta", Endpoint: endpoint, ClusterID: cfg.ClusterID, Role: role, Epoch: cfg.AuthEpoch, Region: cfg.Region}), nil
}

func (c *Command) registerNodeGateway(ctx context.Context, cfg cluster.Config, kind, endpoint string) func() {
	if !c.gatewayOptions.Explicit {
		return func() {}
	}
	return clusterruntime.RegisterGateway(ctx, clusterruntime.GatewayDefault(c.gatewayOptions), c.gatewayKey, clustergateway.Registration{ID: cfg.NodeID, Kind: kind, Endpoint: endpoint, ClusterID: cfg.ClusterID, Region: cfg.Region})
}
