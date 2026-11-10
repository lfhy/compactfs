package files

import (
	"context"
	"strings"
	"time"

	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

type writeRoute struct {
	endpoint string
	expires  time.Time
}

func writeRouteKey(g dataGrant) string {
	return g.Node.NodeID + "\x00" + g.Transfer.StorageIncarnation + "\x00" + strings.Join(g.Node.Endpoints, "\x00")
}

// Probe only when two direct endpoints need selection. A cached choice never
// changes the upload identity or retries an uncertain PUT. The cache is owned
// by Client, bounded to 1024 entries and invalidated after a failed upload.
func (c *Client) writeNode(ctx context.Context, client *clusterdata.Client, g dataGrant) (clusterdata.Node, error) {
	node := c.grantNode(g)
	if c.route == "proxy" || len(node.Endpoints) < 2 {
		return node, nil
	}
	key := writeRouteKey(g)
	c.routeMu.Lock()
	choice, ok := c.writeRoutes[key]
	c.routeMu.Unlock()
	if ok && time.Now().Before(choice.expires) {
		node.Endpoints = []string{choice.endpoint}
		return node, nil
	}
	probe, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	endpoint, err := client.Probe(probe, node, g.Transfer)
	if err != nil {
		return clusterdata.Node{}, err
	}
	c.routeMu.Lock()
	if c.writeRoutes == nil {
		c.writeRoutes = make(map[string]writeRoute)
	}
	if len(c.writeRoutes) >= 1024 {
		for candidate, value := range c.writeRoutes {
			if time.Now().After(value.expires) {
				delete(c.writeRoutes, candidate)
			}
		}
		if len(c.writeRoutes) >= 1024 {
			for candidate := range c.writeRoutes {
				delete(c.writeRoutes, candidate)
				break
			}
		}
	}
	c.writeRoutes[key] = writeRoute{endpoint: endpoint, expires: time.Now().Add(time.Minute)}
	c.routeMu.Unlock()
	node.Endpoints = []string{endpoint}
	return node, nil
}

func (c *Client) forgetWriteRoute(g dataGrant) {
	c.routeMu.Lock()
	delete(c.writeRoutes, writeRouteKey(g))
	c.routeMu.Unlock()
}
