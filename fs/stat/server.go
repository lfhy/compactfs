// Package stat serves a borrowed storage engine's local control and
// diagnostics endpoints. The owner must close this service before the engine.
package stat

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/core"
)

// Source is borrowed until Close returns. Sync must respond to cancellation;
// its owner must not close the engine while a diagnostics request is using it.
type Source interface {
	StatsSnapshot() core.Stats
	Logs(uint64, int, bool, string) core.LogSnapshot
	Sync(context.Context) error
}

// SocketPath preserves the per-mount socket address used by stat, log and sync.
// A hash keeps distinct mountpoints independent and bounds Unix path lengths.
func SocketPath(mountpoint string) (string, error) {
	if strings.TrimSpace(mountpoint) == "" {
		return "", errors.New("mountpoint is empty")
	}
	abs, err := filepath.Abs(mountpoint)
	if err != nil {
		return "", fmt.Errorf("resolve mountpoint: %w", err)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("find user home: %w", err)
	}
	digest := sha256.Sum256([]byte(filepath.Clean(abs)))
	path := filepath.Join(home, ".compactfs", "run", "c-"+hex.EncodeToString(digest[:12])+".sock")
	if len(path) >= 108 {
		path = filepath.Join(os.TempDir(), "compactfs-"+hex.EncodeToString(digest[:12])+".sock")
	}
	return path, nil
}

// Server owns its listener, connections and request goroutines, but not Source.
// Close joins requests before returning so the caller can then close Source.
type Server struct {
	source     Source
	mountpoint string
	startedAt  time.Time
	path       string
	socket     os.FileInfo
	listener   net.Listener
	http       *http.Server
	cancel     context.CancelFunc
	served     chan struct{}
	serveErr   error

	mu      sync.Mutex
	closing bool
	active  sync.WaitGroup

	shutdownTimeout time.Duration
	closeOnce       sync.Once
	closeErr        error
}

// Listen starts the existing local HTTP protocol on a private Unix socket.
// Existing active sockets and non-socket files are never replaced. Source is
// only borrowed; failure and Close never close or otherwise own its resources.
func Listen(mountpoint string, source Source) (*Server, error) {
	if source == nil {
		return nil, errors.New("diagnostics source is required")
	}
	path, err := SocketPath(mountpoint)
	if err != nil {
		return nil, err
	}
	abs, err := filepath.Abs(mountpoint)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("create diagnostics directory: %w", err)
	}
	if err := removeStaleSocket(path); err != nil {
		return nil, err
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		return nil, fmt.Errorf("listen diagnostics socket: %w", err)
	}
	// The pathname may later be replaced by its owner. Closing this listener
	// must not automatically unlink a different file now occupying that name.
	listener.(*net.UnixListener).SetUnlinkOnClose(false)
	info, err := os.Lstat(path)
	if err != nil {
		_ = listener.Close()
		return nil, fmt.Errorf("inspect diagnostics socket: %w", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = listener.Close()
		_ = removeOwnedSocket(path, info)
		return nil, fmt.Errorf("protect diagnostics socket: %w", err)
	}
	life, cancel := context.WithCancel(context.Background())
	s := &Server{source: source, mountpoint: filepath.Clean(abs), startedAt: time.Now().UTC(), path: path, socket: info, listener: listener, cancel: cancel, served: make(chan struct{}), shutdownTimeout: 2 * time.Second}
	mux := http.NewServeMux()
	mux.HandleFunc("/stats", s.serveStats)
	mux.HandleFunc("/logs", s.serveLogs)
	mux.HandleFunc("/goroutines", s.serveGoroutines)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.Handle("/debug/pprof/heap", pprof.Handler("heap"))
	mux.Handle("/debug/pprof/allocs", pprof.Handler("allocs"))
	mux.HandleFunc("/sync", s.serveSync)
	s.http = &http.Server{Handler: s.admit(mux), ReadHeaderTimeout: 2 * time.Second, BaseContext: func(net.Listener) context.Context { return life }}
	go func() {
		s.serveErr = s.http.Serve(listener)
		close(s.served)
	}()
	return s, nil
}

func removeStaleSocket(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect diagnostics socket: %w", err)
	}
	if info.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("diagnostics socket path is not a socket: %s", path)
	}
	conn, err := net.DialTimeout("unix", path, 100*time.Millisecond)
	if err == nil {
		_ = conn.Close()
		return fmt.Errorf("diagnostics socket is already in use: %s", path)
	}
	// A refused Unix connection identifies an unbound stale socket. A timeout
	// or permission failure does not prove the existing listener is gone.
	if !errors.Is(err, syscall.ECONNREFUSED) && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("probe diagnostics socket: %w", err)
	}
	return removeOwnedSocket(path, info)
}

func removeOwnedSocket(path string, own os.FileInfo) error {
	current, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if current.Mode()&os.ModeSocket == 0 || !os.SameFile(own, current) {
		return nil
	}
	return os.Remove(path)
}

func (s *Server) admit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		if s.closing {
			s.mu.Unlock()
			w.Header().Set("Connection", "close")
			http.Error(w, "diagnostics service is closing", http.StatusServiceUnavailable)
			return
		}
		s.active.Add(1)
		s.mu.Unlock()
		defer s.active.Done()
		next.ServeHTTP(w, r)
	})
}

// Close stops admission, cancels request contexts and joins Serve and every
// admitted handler. A graceful-shutdown timeout forces connections closed but
// never permits the borrowed engine to be released while a handler still runs.
// The same result is returned to all concurrent or subsequent callers.
func (s *Server) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closing = true
		s.mu.Unlock()
		s.cancel()
		ctx, cancel := context.WithTimeout(context.Background(), s.shutdownTimeout)
		err := s.http.Shutdown(ctx)
		cancel()
		if err != nil {
			err = errors.Join(err, s.http.Close())
		}
		<-s.served
		s.active.Wait()
		serveErr := s.serveErr
		if errors.Is(serveErr, http.ErrServerClosed) || errors.Is(serveErr, net.ErrClosed) {
			serveErr = nil
		}
		s.closeErr = errors.Join(err, serveErr, removeOwnedSocket(s.path, s.socket))
	})
	return s.closeErr
}

func (s *Server) stats() core.Stats {
	stats := s.source.StatsSnapshot()
	stats.MountPoint, stats.StartedAt = s.mountpoint, s.startedAt
	stats.UptimeNanos = time.Since(s.startedAt).Nanoseconds()
	return stats
}

func (s *Server) serveStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	writeJSON(w, s.stats())
}

func (s *Server) serveSync(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if err := s.source.Sync(r.Context()); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	writeJSON(w, s.stats())
}

func (s *Server) serveLogs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	query := r.URL.Query()
	after, _ := strconv.ParseUint(query.Get("after"), 10, 64)
	limit, _ := strconv.Atoi(query.Get("limit"))
	if limit == 0 {
		limit = 200
	}
	errorsOnly := query.Get("errors") == "1" || strings.EqualFold(query.Get("errors"), "true")
	writeJSON(w, s.source.Logs(after, limit, errorsOnly, query.Get("path")))
}

func (s *Server) serveGoroutines(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	buffer := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buffer, true)
		if n < len(buffer) {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			_, _ = w.Write(buffer[:n])
			return
		}
		buffer = make([]byte, len(buffer)*2)
	}
}

func writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}
