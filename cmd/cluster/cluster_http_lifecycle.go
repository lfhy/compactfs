package clustercli

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"
)

// clusterHTTPServer owns HTTP admission and request lifetimes, but not the
// services behind its handler. Call Shutdown before closing those services.
// Handler goroutines must stop using their resources before ServeHTTP returns.
type clusterHTTPServer struct {
	server *http.Server
	cancel context.CancelFunc

	mu       sync.Mutex
	closing  bool
	handlers sync.WaitGroup
	stopOnce sync.Once
	stopErr  error
}

func newClusterHTTPServer(ctx context.Context, handler http.Handler) *clusterHTTPServer {
	life, cancel := context.WithCancel(ctx)
	s := &clusterHTTPServer{cancel: cancel}
	s.server = &http.Server{
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       time.Minute,
		BaseContext:       func(net.Listener) context.Context { return life },
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.mu.Lock()
			if s.closing {
				s.mu.Unlock()
				w.Header().Set("Connection", "close")
				http.Error(w, "node is shutting down", http.StatusServiceUnavailable)
				return
			}
			// Add and the transition to closing share the mutex: once shutdown
			// starts, no new Add can race its Wait, including keepalive requests.
			s.handlers.Add(1)
			s.mu.Unlock()
			defer s.handlers.Done()
			handler.ServeHTTP(w, r)
		}),
	}
	return s
}

func (s *clusterHTTPServer) Serve(listener net.Listener) error {
	return s.server.Serve(listener)
}

// beginClose also lets registration stop/join while HTTP admission is already
// closed. Cancellation reaches active requests through the server BaseContext.
func (s *clusterHTTPServer) beginClose() {
	s.mu.Lock()
	s.closing = true
	s.mu.Unlock()
	s.cancel()
}

// Shutdown first cancels requests, then gracefully closes connections. A timeout
// forces network I/O closed, but cannot prove handlers have returned; always join
// admitted handlers before allowing the caller to close inventory/codecs/locks.
// The context bounds graceful network shutdown, not the ownership join.
func (s *clusterHTTPServer) Shutdown(ctx context.Context) error {
	s.stopOnce.Do(func() {
		s.beginClose()
		s.stopErr = s.server.Shutdown(ctx)
		if s.stopErr != nil {
			s.stopErr = errors.Join(s.stopErr, s.server.Close())
		}
		s.handlers.Wait()
	})
	return s.stopErr
}
