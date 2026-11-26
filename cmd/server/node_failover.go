package server

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
)

// nodeMetaEndpoints is a list of discovery seeds, not a claim about leadership.
// Every endpoint must authenticate as the configured logical Meta identity and
// its register/heartbeat handler must enforce the current authority gate.
func (c *Command) nodeMetaEndpoints(cfg cluster.Config) ([]string, error) {
	seeds := append([]string{c.metaServer, cfg.MetaServer}, cfg.MetaServers...)
	if c.gatewayOptions.Explicit {
		seeds = append(seeds, clusterruntime.GatewayDefault(c.gatewayOptions))
	}
	endpoints := make([]string, 0, len(seeds))
	seen := make(map[string]bool, len(seeds))
	for _, seed := range seeds {
		if seed == "" {
			continue
		}
		base, err := conf.NormalizeBaseURL(seed, false)
		if err != nil {
			return nil, err
		}
		endpoint := base + "/v1/control"
		if !seen[endpoint] {
			seen[endpoint] = true
			endpoints = append(endpoints, endpoint)
		}
	}
	if len(endpoints) == 0 {
		return nil, errors.New("node registration requires a Meta endpoint")
	}
	return endpoints, nil
}

// registerNode retries only the two idempotent node lease operations. It does
// not wrap filesystem, placement or account mutations. A new RPC connection
// always starts with node.register, allowing a newly elected Meta to rebuild
// its ephemeral registry without accepting stale leader lease renewals.
func (c *Command) registerNode(ctx context.Context, cfg cluster.Config, registration cluster.NodeRegistration, leaseExpires *atomic.Int64, gate *cluster.PersistentGate, refresh func(*cluster.NodeRegistration) error) {
	endpoints, err := c.nodeMetaEndpoints(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return
	}
	heartbeat := c.heartbeat
	if heartbeat <= 0 {
		heartbeat = 5 * time.Second
	}
	dialTimeout := min(heartbeat, 3*time.Second)
	registration.Region = cfg.Region
	// Learn the gateway's advertised URL rather than publishing a possibly
	// loopback -gw seed. The route still resolves the live service owner.
	learnedGateway := ""
	nextDiscovery := time.Time{}
	learnGateway := func() {
		if !c.gatewayOptions.Explicit || time.Now().Before(nextDiscovery) {
			return
		}
		nextDiscovery = time.Now().Add(3 * time.Second)
		call, stop := context.WithTimeout(ctx, dialTimeout)
		state, discoverErr := clustergateway.Discover(call, clusterruntime.GatewayDefault(c.gatewayOptions), c.gatewayKey)
		stop()
		if discoverErr != nil || state.ClusterID != "" && state.ClusterID != cfg.ClusterID {
			return
		}
		kind := "data"
		if c.action == "compress" {
			kind = "compute"
		}
		endpoint, routeErr := clustergateway.ServiceEndpoint(state.Address, kind, cfg.NodeID)
		if routeErr != nil {
			return
		}
		if cfg.Region == "" {
			registration.Region = state.Region
		}
		if learnedGateway != "" && learnedGateway != endpoint {
			for i, previous := range registration.PublicEndpoints {
				if previous == learnedGateway {
					registration.PublicEndpoints = append(registration.PublicEndpoints[:i], registration.PublicEndpoints[i+1:]...)
					break
				}
			}
		}
		nextDiscovery = time.Now().Add(30 * time.Second)
		for _, previous := range registration.PublicEndpoints {
			if previous == endpoint {
				learnedGateway = endpoint
				return
			}
		}
		registration.PublicEndpoints = append(registration.PublicEndpoints, endpoint)
		learnedGateway = endpoint
	}
	for next := 0; ctx.Err() == nil; next = (next + 1) % len(endpoints) {
		endpoint := endpoints[next]
		dial, stop := context.WithTimeout(ctx, dialTimeout)
		client, err := cluster.DialRPC(dial, endpoint, cfg.RPCConfig())
		stop()
		if err == nil {
			method := "node.register"
			for ctx.Err() == nil {
				learnGateway()
				if refresh != nil {
					if err = refresh(&registration); err != nil {
						break
					}
				}
				state := gate.State()
				registration.AuthorityEpoch, registration.AuthorityIncarnation = state.Epoch, state.Incarnation
				call, cancel := context.WithTimeout(ctx, heartbeat)
				var reply cluster.NodeRegistration
				err = client.Call(call, method, registration, &reply)
				cancel()
				if err != nil {
					break
				}
				if reply.NodeID != registration.NodeID || reply.StorageIncarnation != registration.StorageIncarnation || !time.Now().Before(reply.Expires) {
					err = errors.New("invalid node registration lease reply")
					break
				}
				leaseExpires.Store(reply.Expires.UnixNano())
				method = "node.heartbeat"
				timer := time.NewTimer(heartbeat)
				select {
				case <-ctx.Done():
					timer.Stop()
				case <-client.Done():
					timer.Stop()
					err = errors.New("node registration connection closed")
				case <-timer.C:
				}
				if err != nil {
					break
				}
			}
			_ = client.Close()
		}
		if ctx.Err() != nil {
			return
		}
		fmt.Fprintf(os.Stderr, "compactfs %s node=%s registration retry endpoint=%s: %v\n", c.action, cfg.NodeID, endpoint, err)
		// Try the other seeds immediately; bound repeated complete failed scans
		// without adding a retry pause longer than the heartbeat cadence.
		if next == len(endpoints)-1 {
			timer := time.NewTimer(min(heartbeat, time.Second))
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}
}
