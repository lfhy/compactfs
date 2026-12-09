package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"net/netip"
	"os"
	"runtime"
	"sync"
	"time"
)

const pprofShutdownTimeout = 2 * time.Second

// normalizePprofListen accepts only literal loopback IP:port addresses. A
// hostname, wildcard, zone, or non-loopback address is rejected before bind so
// an explicit diagnostics request can never expose pprof on another interface.
func normalizePprofListen(raw string) (string, error) {
	address, err := netip.ParseAddrPort(raw)
	if err != nil {
		return "", fmt.Errorf("pprof-listen requires a literal loopback IP:port: %w", err)
	}
	ip := address.Addr()
	if ip.Zone() != "" || ip.Is4In6() || !ip.IsLoopback() {
		return "", fmt.Errorf("pprof-listen only accepts loopback 127.0.0.0/8 or ::1, got %q", raw)
	}
	return address.String(), nil
}

// pprofDiagnostics owns a listener independent of the business HTTP mux. Its
// coordinator shuts down and joins the server on context cancellation or Close.
type pprofDiagnostics struct {
	server   *clusterHTTPServer
	address  string
	cancel   context.CancelFunc
	stop     chan struct{}
	stopOnce sync.Once
	served   chan struct{}
	closed   chan struct{}
	serveErr error
	closeErr error
	profiles pprofRuntimeProfiles
}

type pprofRuntimeProfiles struct {
	block         bool
	mutex         bool
	mutexPrevious int
}

func startPprofDiagnostics(ctx context.Context, raw string, ready func(net.Addr)) (*pprofDiagnostics, error) {
	return startPprofDiagnosticsWithProfiles(ctx, raw, pprofRuntimeProfiles{}, ready)
}

func startPprofDiagnosticsWithProfiles(ctx context.Context, raw string, profiles pprofRuntimeProfiles, ready func(net.Addr)) (*pprofDiagnostics, error) {
	if ctx == nil {
		return nil, errors.New("pprof diagnostics require a context")
	}
	address, err := normalizePprofListen(raw)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, fmt.Errorf("listen pprof diagnostics on %s: %w", address, err)
	}
	tcpAddress, ok := listener.Addr().(*net.TCPAddr)
	if !ok || tcpAddress.IP == nil || !tcpAddress.IP.IsLoopback() {
		_ = listener.Close()
		return nil, fmt.Errorf("pprof listener resolved to non-loopback address %s", listener.Addr())
	}

	life, cancel := context.WithCancel(ctx)
	diagnostics := &pprofDiagnostics{
		server:   newClusterHTTPServer(life, pprofDiagnosticHandler()),
		address:  listener.Addr().String(),
		cancel:   cancel,
		stop:     make(chan struct{}),
		served:   make(chan struct{}),
		closed:   make(chan struct{}),
		profiles: profiles,
	}
	if profiles.block {
		runtime.SetBlockProfileRate(1)
	}
	if profiles.mutex {
		diagnostics.profiles.mutexPrevious = runtime.SetMutexProfileFraction(1)
	}
	go func() {
		diagnostics.serveErr = diagnostics.server.Serve(listener)
		close(diagnostics.served)
	}()
	go diagnostics.run(ctx)
	if ready != nil {
		ready(listener.Addr())
	}
	return diagnostics, nil
}

func (d *pprofDiagnostics) run(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-d.stop:
	case <-d.served:
	}
	d.cancel()
	stop, cancel := context.WithTimeout(context.Background(), pprofShutdownTimeout)
	shutdownErr := d.server.Shutdown(stop)
	cancel()
	<-d.served
	serveErr := d.serveErr
	if errors.Is(serveErr, http.ErrServerClosed) || errors.Is(serveErr, net.ErrClosed) {
		serveErr = nil
	}
	d.closeErr = errors.Join(shutdownErr, serveErr)
	close(d.closed)
}

// Close requests shutdown and waits for the listener and every admitted
// handler to exit. Concurrent and repeated calls return the same result.
func (d *pprofDiagnostics) Close() error {
	if d == nil {
		return nil
	}
	d.stopOnce.Do(func() { close(d.stop) })
	<-d.closed
	if d.profiles.block {
		runtime.SetBlockProfileRate(0)
	}
	if d.profiles.mutex {
		runtime.SetMutexProfileFraction(d.profiles.mutexPrevious)
	}
	return d.closeErr
}

func (d *pprofDiagnostics) Address() string {
	if d == nil {
		return ""
	}
	return d.address
}

func (c *Command) startPprof(ctx context.Context) (*pprofDiagnostics, error) {
	if c.pprofListen == "" {
		return nil, nil
	}
	diagnostics, err := startPprofDiagnosticsWithProfiles(ctx, c.pprofListen, pprofRuntimeProfiles{
		block: c.pprofBlock, mutex: c.pprofMutex,
	}, nil)
	if err != nil {
		return nil, fmt.Errorf("start pprof diagnostics: %w", err)
	}
	fmt.Fprintf(os.Stderr, "compactfs pprof role=%s listen=%s\n", c.action, diagnostics.Address())
	return diagnostics, nil
}

// pprofDiagnosticHandler exposes only the operator-facing standard endpoints.
// Index is wrapped because its subtree registration otherwise accepts arbitrary
// profile names below /debug/pprof/.
func pprofDiagnosticHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	for _, name := range []string{"heap", "allocs", "goroutine", "block", "mutex", "threadcreate"} {
		mux.Handle("/debug/pprof/"+name, pprof.Handler(name))
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !pprofPathAllowed(r.URL.Path) {
			http.NotFound(w, r)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func pprofPathAllowed(path string) bool {
	switch path {
	case "/debug/pprof/",
		"/debug/pprof/cmdline",
		"/debug/pprof/profile",
		"/debug/pprof/symbol",
		"/debug/pprof/trace",
		"/debug/pprof/heap",
		"/debug/pprof/allocs",
		"/debug/pprof/goroutine",
		"/debug/pprof/block",
		"/debug/pprof/mutex",
		"/debug/pprof/threadcreate":
		return true
	default:
		return false
	}
}
