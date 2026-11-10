package clustercli

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"sync"
	"time"

	cmdconfig "github.com/lfhy/compactfs/cmd/config"
)

// HTTP shutdown excludes hijacked WebSocket sockets. This listener keeps them
// owned until the gateway closes, including connections accepted during stop.
type gatewayListener struct {
	net.Listener
	mu     sync.Mutex
	closed bool
	conns  map[*gatewayConn]struct{}
}
type gatewayConn struct {
	net.Conn
	owner *gatewayListener
	once  sync.Once
}

func (c *gatewayConn) Close() error {
	var err error
	c.once.Do(func() { err = c.Conn.Close(); c.owner.mu.Lock(); delete(c.owner.conns, c); c.owner.mu.Unlock() })
	return err
}
func (l *gatewayListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	wrapped := &gatewayConn{Conn: c, owner: l}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		_ = c.Close()
		return nil, net.ErrClosed
	}
	l.conns[wrapped] = struct{}{}
	l.mu.Unlock()
	return wrapped, nil
}
func (l *gatewayListener) Close() error {
	err := l.Listener.Close()
	l.mu.Lock()
	l.closed = true
	conns := make([]*gatewayConn, 0, len(l.conns))
	for c := range l.conns {
		conns = append(conns, c)
	}
	l.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
	return err
}

// Gateway forwards WebSocket upgrades and streams HTTP bodies. Metadata owns
// authenticated node discovery and /nodes routing, so this process has no
// cluster signing keys or independent membership state.
func clusterGateway(upstream string) (*httputil.ReverseProxy, *http.Transport, error) {
	base, err := cmdconfig.NormalizeBaseURL(upstream, false)
	if err != nil {
		return nil, nil, err
	}
	target, err := url.Parse(base)
	if err != nil {
		return nil, nil, err
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DisableCompression = true
	transport.MaxIdleConns = 128
	transport.MaxIdleConnsPerHost = 64
	transport.ResponseHeaderTimeout = 30 * time.Second
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.Transport = transport
	proxy.FlushInterval = -1
	proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) {
		http.Error(w, "cluster upstream unavailable", http.StatusBadGateway)
	}
	return proxy, transport, nil
}
func (c *serverCommand) runGateway(ctx context.Context) error {
	proxy, transport, err := clusterGateway(c.upstream)
	if err != nil {
		return err
	}
	defer transport.CloseIdleConnections()
	rawListener, err := net.Listen("tcp", c.listen)
	if err != nil {
		return err
	}
	listener := &gatewayListener{Listener: rawListener, conns: make(map[*gatewayConn]struct{})}
	defer listener.Close()
	server := &http.Server{Handler: proxy, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	fmt.Fprintf(os.Stderr, "compactfs gateway listen=%s upstream=%s\n", listener.Addr(), c.upstream)
	select {
	case err = <-done:
	case <-ctx.Done():
		err = nil
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if stopErr := server.Shutdown(shutdown); stopErr != nil {
		_ = server.Close()
		err = errors.Join(err, stopErr)
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
