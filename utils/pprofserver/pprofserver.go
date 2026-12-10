// Package pprofserver exposes an opt-in, loopback-only Go runtime profile
// listener for processes that do not own a storage diagnostics service.
package pprofserver

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"net/netip"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

const shutdownTimeout = 2 * time.Second

// Options controls expensive runtime sampling for the lifetime of the
// listener. Both default off.
type Options struct {
	Block bool
	Mutex bool
}

// Server owns its TCP listener and request goroutines. Close joins every
// admitted request before returning.
type Server struct {
	listener net.Listener
	http     *http.Server
	block    bool
	mutex    bool
	previous int

	served chan struct{}
	err    error
	active atomic.Int64

	handlerMu      sync.Mutex
	handlersClosed bool
	handlers       sync.WaitGroup

	closeOnce sync.Once
	closeErr  error
}

// NormalizeListen accepts only a literal loopback IP:port. Hostnames,
// wildcards, zones and non-loopback addresses are rejected before bind.
func NormalizeListen(raw string) (string, error) {
	address, err := netip.ParseAddrPort(raw)
	if err != nil {
		return "", fmt.Errorf("pprof listen requires a literal loopback IP:port: %w", err)
	}
	ip := address.Addr()
	if ip.Zone() != "" || ip.Is4In6() || !ip.IsLoopback() {
		return "", fmt.Errorf("pprof listen only accepts loopback 127.0.0.0/8 or ::1, got %q", raw)
	}
	return address.String(), nil
}

// Listen starts an explicit profile mux. The caller owns the process lifetime;
// runtime sampling is restored by Close.
func Listen(raw string, options Options) (*Server, error) {
	address, err := NormalizeListen(raw)
	if err != nil {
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
	s := &Server{listener: listener, block: options.Block, mutex: options.Mutex, served: make(chan struct{})}
	s.http = newHTTPServer(&profileHandler{server: s})
	if options.Block {
		runtime.SetBlockProfileRate(1)
	}
	if options.Mutex {
		s.previous = runtime.SetMutexProfileFraction(1)
	}
	go func() {
		s.err = s.http.Serve(listener)
		close(s.served)
	}()
	return s, nil
}

type profileHandler struct {
	server *Server
	next   http.Handler
}

func (h *profileHandler) ServeHTTP(response http.ResponseWriter, request *http.Request) {
	h.server.handlerMu.Lock()
	if h.server.handlersClosed {
		h.server.handlerMu.Unlock()
		http.Error(response, "profile listener is closing", http.StatusServiceUnavailable)
		return
	}
	h.server.handlers.Add(1)
	h.server.active.Add(1)
	h.server.handlerMu.Unlock()
	defer func() {
		h.server.active.Add(-1)
		h.server.handlers.Done()
	}()
	h.next.ServeHTTP(response, request)
}

func newHTTPServer(tracker *profileHandler) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	for _, name := range []string{"allocs", "block", "goroutine", "heap", "mutex", "threadcreate"} {
		mux.Handle("/debug/pprof/"+name, pprof.Handler(name))
	}
	tracker.next = mux
	return &http.Server{Handler: tracker, ReadHeaderTimeout: 2 * time.Second}
}

// Addr reports the bound loopback address.
func (s *Server) Addr() net.Addr {
	if s == nil || s.listener == nil {
		return nil
	}
	return s.listener.Addr()
}

// Close shuts down the listener and joins all handlers. Repeated calls return
// the same result.
func (s *Server) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		s.handlerMu.Lock()
		s.handlersClosed = true
		s.handlerMu.Unlock()
		shutdownErr := s.http.Shutdown(ctx)
		cancel()
		<-s.served
		s.handlers.Wait()
		serveErr := s.err
		if errors.Is(serveErr, http.ErrServerClosed) || errors.Is(serveErr, net.ErrClosed) {
			serveErr = nil
		}
		if s.block {
			runtime.SetBlockProfileRate(0)
		}
		if s.mutex {
			runtime.SetMutexProfileFraction(s.previous)
		}
		s.closeErr = errors.Join(shutdownErr, serveErr)
	})
	return s.closeErr
}
