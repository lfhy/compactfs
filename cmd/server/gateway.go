package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
)

// Gateway forwards WebSocket upgrades and streams HTTP bodies. Metadata owns
// authenticated node discovery and /nodes routing, so this process has no
// cluster signing keys or independent membership state.
func clusterGateway(upstream string) (*httputil.ReverseProxy, *http.Transport, error) {
	base, err := conf.NormalizeBaseURL(upstream, false)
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

func (c *Command) runGateway(ctx context.Context) error {
	proxy, transport, err := clusterGateway(c.upstream)
	if err != nil {
		return err
	}
	defer transport.CloseIdleConnections()
	rawListener, err := net.Listen("tcp", c.listen)
	if err != nil {
		return err
	}
	listener := clusterruntime.OwnListener(rawListener)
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
