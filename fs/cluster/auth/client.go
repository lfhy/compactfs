package auth

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
)

type ClientConfig struct {
	Endpoint    string
	RPC         cluster.RPCClientConfig
	Epoch       uint64
	Incarnation string
	Timeout     time.Duration
}

// Client owns one lazily established RPC connection. Calls share that
// connection concurrently; failures never replay a token issue automatically.
type Client struct {
	cfg       ClientConfig
	ctx       context.Context
	cancel    context.CancelFunc
	mu        sync.Mutex
	rpc       *cluster.RPCClient
	closed    bool
	dial      chan struct{}
	wg        sync.WaitGroup
	closeOnce sync.Once
}

func NewClient(cfg ClientConfig) (*Client, error) {
	u, err := url.Parse(cfg.Endpoint)
	if err != nil || u.Host == "" || u.Scheme != "http" && u.Scheme != "https" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("Auth endpoint must be an HTTP(S) gateway or Auth control URL")
	}
	u.Path = strings.TrimRight(u.Path, "/")
	if !strings.HasSuffix(u.Path, ControlPath) {
		u.Path += ControlPath
	}
	u.RawPath = ""
	cfg.Endpoint = u.String()
	if cfg.Timeout == 0 {
		cfg.Timeout = 5 * time.Second
	}
	if cfg.Timeout <= 0 || cfg.Timeout > time.Minute || cfg.Epoch == 0 || cfg.Incarnation == "" || cfg.RPC.ClusterID == "" || cfg.RPC.AccessKeyID == "" || len(cfg.RPC.SecretAccessKey) < 32 || cfg.RPC.SecurityToken != "" {
		return nil, errors.New("Auth client requires offline Meta identity, generation and bounded timeout")
	}
	// A gateway endpoint still authenticates the dedicated Auth node, never
	// the metadata node recorded in the role file's ordinary RPCConfig.
	cfg.RPC.NodeID = NodeID
	ctx, cancel := context.WithCancel(context.Background())
	return &Client{cfg: cfg, ctx: ctx, cancel: cancel, dial: make(chan struct{}, 1)}, nil
}

func (c *Client) connection(ctx context.Context) (*cluster.RPCClient, error) {
	select {
	case c.dial <- struct{}{}:
		defer func() { <-c.dial }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, errors.New("Auth client closed")
	}
	current := c.rpc
	if current != nil {
		select {
		case <-current.Done():
			c.rpc = nil
			current = nil
		default:
		}
	}
	c.mu.Unlock()
	if current != nil {
		return current, nil
	}
	current, err := cluster.DialRPC(ctx, c.cfg.Endpoint, c.cfg.RPC)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		_ = current.Close()
		return nil, errors.New("Auth client closed")
	}
	c.rpc = current
	c.mu.Unlock()
	return current, nil
}

func (c *Client) call(ctx context.Context, method string, request, response any) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return errors.New("Auth client closed")
	}
	c.wg.Add(1)
	c.mu.Unlock()
	defer c.wg.Done()
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	stop := context.AfterFunc(c.ctx, cancel)
	defer func() { stop(); cancel() }()
	rpc, err := c.connection(ctx)
	if err != nil {
		return err
	}
	return rpc.Call(ctx, method, request, response)
}

// Lookup is a bounded remote identity lookup for an RPC Authenticator. It
// accepts long-term identities only and does not treat temporary tokens as keys.
func (c *Client) Lookup(accessKeyID, securityToken string) (cluster.Identity, error) {
	var identity cluster.Identity
	if securityToken != "" {
		return identity, cluster.Error(cluster.CodeUnauthenticated, "identity lookup accepts only offline identities")
	}
	err := c.call(context.Background(), "identity.lookup", LookupRequest{AccessKeyID: accessKeyID}, &identity)
	return identity, err
}

func (c *Client) Issue(ctx context.Context, principal string, grant cluster.Grant) (cluster.Credentials, error) {
	var credentials cluster.Credentials
	err := c.call(ctx, "token.issue", IssueRequest{Principal: principal, Grant: grant, Epoch: c.cfg.Epoch, Incarnation: c.cfg.Incarnation}, &credentials)
	return credentials, err
}

// IssueBatch makes one bounded RPC and never retries or falls back to scalar
// issuing, including when an older Auth explicitly rejects the new method.
func (c *Client) IssueBatch(ctx context.Context, principal string, grants []cluster.Grant) ([]cluster.Credentials, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateIssueBatch(grants); err != nil {
		return nil, err
	}
	var credentials []cluster.Credentials
	if err := c.call(ctx, "token.issue.batch", IssueBatchRequest{Principal: principal, Grants: grants, Epoch: c.cfg.Epoch, Incarnation: c.cfg.Incarnation}, &credentials); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(credentials) != len(grants) {
		return nil, cluster.Error(cluster.CodeInternal, "Auth issue batch returned an unexpected credential count")
	}
	return credentials, nil
}

// Close cancels pending calls and dialing, closes the shared connection and
// waits until all callers have relinquished it. It is safe to call concurrently.
func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.cancel()
		rpc := c.rpc
		c.rpc = nil
		c.mu.Unlock()
		if rpc != nil {
			_ = rpc.Close()
		}
		c.wg.Wait()
	})
	return nil
}
