package stat

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/core"
)

type testSource struct {
	stats      core.Stats
	logs       core.LogSnapshot
	logRequest struct {
		after      uint64
		limit      int
		errorsOnly bool
		path       string
	}
	mu        sync.Mutex
	syncCalls atomic.Int32
	sync      func(context.Context) error
	closed    atomic.Bool
}

func (s *testSource) StatsSnapshot() core.Stats { return s.stats }
func (s *testSource) Logs(after uint64, limit int, errorsOnly bool, path string) core.LogSnapshot {
	s.mu.Lock()
	s.logRequest.after, s.logRequest.limit, s.logRequest.errorsOnly, s.logRequest.path = after, limit, errorsOnly, path
	s.mu.Unlock()
	return s.logs
}
func (s *testSource) Sync(ctx context.Context) error {
	s.syncCalls.Add(1)
	if s.sync != nil {
		return s.sync(ctx)
	}
	return ctx.Err()
}
func (s *testSource) Close() { s.closed.Store(true) }

func unixClient(path string) *http.Client {
	return &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", path)
	}}, Timeout: 3 * time.Second}
}

func request(t *testing.T, client *http.Client, method, path string) *http.Response {
	t.Helper()
	r, err := http.NewRequest(method, "http://compactfs.local"+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := client.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = response.Body.Close() })
	return response
}

func TestSocketPathAndRealUnixHTTPProtocol(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	mount := filepath.Join(t.TempDir(), "mount")
	path, err := SocketPath(mount)
	if err != nil {
		t.Fatal(err)
	}
	alias, err := SocketPath(filepath.Dir(mount) + "/./mount")
	if err != nil || alias != path || len(path) >= 108 {
		t.Fatalf("unstable or long socket path %q %q %v", path, alias, err)
	}
	if _, err := SocketPath("   "); err == nil {
		t.Fatal("empty mountpoint accepted")
	}
	source := &testSource{stats: core.Stats{MountPoint: "unrelated", UptimeNanos: 123}, logs: core.LogSnapshot{NextSeq: 8, Dropped: 2, Entries: []core.LogEntry{{Seq: 7, Operation: "put"}}}}
	s, err := Listen(mount, source)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	info, err := os.Lstat(path)
	if err != nil || info.Mode()&os.ModeSocket == 0 || info.Mode().Perm() != 0o600 {
		t.Fatalf("socket must be private: %+v %v", info, err)
	}
	client := unixClient(path)
	defer client.Transport.(*http.Transport).CloseIdleConnections()
	resp := request(t, client, http.MethodGet, "/stats")
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("stats response: %d %q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	var stats core.Stats
	if err := json.NewDecoder(resp.Body).Decode(&stats); err != nil {
		t.Fatal(err)
	}
	if stats.MountPoint != mount || stats.StartedAt.IsZero() || stats.UptimeNanos < 0 || stats.UptimeNanos == 123 {
		t.Fatalf("control endpoint did not own mount/start/uptime: %+v", stats)
	}
	resp = request(t, client, http.MethodGet, "/logs?after=7&limit=3&errors=true&path=needle")
	var logs core.LogSnapshot
	if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(&logs) != nil || logs.NextSeq != 8 || len(logs.Entries) != 1 {
		t.Fatalf("logs response: %+v status %d", logs, resp.StatusCode)
	}
	source.mu.Lock()
	logRequest := source.logRequest
	source.mu.Unlock()
	if logRequest.after != 7 || logRequest.limit != 3 || !logRequest.errorsOnly || logRequest.path != "needle" {
		t.Fatalf("log query changed: %+v", logRequest)
	}
	for _, item := range []struct {
		method, path string
		status       int
	}{
		{http.MethodPost, "/stats", http.StatusMethodNotAllowed},
		{http.MethodPost, "/logs", http.StatusMethodNotAllowed},
		{http.MethodGet, "/sync", http.StatusMethodNotAllowed},
		{http.MethodPost, "/goroutines", http.StatusMethodNotAllowed},
	} {
		resp := request(t, client, item.method, item.path)
		if resp.StatusCode != item.status {
			t.Fatalf("%s %s = %d, want %d", item.method, item.path, resp.StatusCode, item.status)
		}
	}
	if source.syncCalls.Load() != 0 {
		t.Fatal("GET /sync entered Source.Sync")
	}
	resp = request(t, client, http.MethodGet, "/goroutines")
	stack, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil || resp.StatusCode != http.StatusOK || !strings.Contains(string(stack), "goroutine") {
		t.Fatalf("goroutine endpoint failed: status %d error %v", resp.StatusCode, err)
	}
	resp = request(t, client, http.MethodPost, "/sync")
	if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(&stats) != nil || stats.MountPoint != mount || source.syncCalls.Load() != 1 {
		t.Fatalf("POST /sync changed: status %d stats %+v calls %d", resp.StatusCode, stats, source.syncCalls.Load())
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("owned socket not removed after close: %v", err)
	}
	if source.closed.Load() {
		t.Fatal("diagnostics closed its borrowed Source")
	}
	if source.stats.MountPoint != "unrelated" || source.stats.UptimeNanos != 123 || !source.stats.StartedAt.IsZero() {
		t.Fatal("endpoint changed the Source's own statistics")
	}
}

func TestMemoryProfilesOverRealUnixHTTP(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	mount := filepath.Join(t.TempDir(), "mount")
	source := &testSource{}
	s, err := Listen(mount, source)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	path, err := SocketPath(mount)
	if err != nil {
		t.Fatal(err)
	}
	client := unixClient(path)
	defer client.Transport.(*http.Transport).CloseIdleConnections()
	for _, name := range []string{"heap", "allocs"} {
		t.Run(name, func(t *testing.T) {
			resp := request(t, client, http.MethodGet, "/debug/pprof/"+name)
			body, err := io.ReadAll(resp.Body)
			if err != nil || resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "application/octet-stream" {
				t.Fatalf("binary profile: status %d type %q error %v", resp.StatusCode, resp.Header.Get("Content-Type"), err)
			}
			reader, err := gzip.NewReader(bytes.NewReader(body))
			if err != nil {
				t.Fatalf("profile is not gzip: %v", err)
			}
			profile, err := io.ReadAll(reader)
			if err := errors.Join(err, reader.Close()); err != nil {
				t.Fatal(err)
			}
			for _, sampleType := range []string{"alloc_objects", "alloc_space", "inuse_objects", "inuse_space"} {
				if !bytes.Contains(profile, []byte(sampleType)) {
					t.Fatalf("binary profile has no %s sample type", sampleType)
				}
			}

			var before runtime.MemStats
			runtime.ReadMemStats(&before)
			resp = request(t, client, http.MethodGet, "/debug/pprof/"+name+"?gc=1&debug=1")
			body, err = io.ReadAll(resp.Body)
			text := string(body)
			if err != nil || resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "text/plain; charset=utf-8" ||
				!strings.HasPrefix(text, "heap profile: ") || !strings.Contains(text, "\n# runtime.MemStats\n") || !strings.Contains(text, "\n# TotalAlloc = ") {
				t.Fatalf("text profile: status %d type %q error %v body %.200s", resp.StatusCode, resp.Header.Get("Content-Type"), err, text)
			}
			if name == "heap" {
				_, value, ok := strings.Cut(text, "\n# NumForcedGC = ")
				if !ok {
					t.Fatal("heap profile has no forced GC count")
				}
				line, _, _ := strings.Cut(value, "\n")
				forced, err := strconv.ParseUint(line, 10, 32)
				if err != nil || forced <= uint64(before.NumForcedGC) {
					t.Fatalf("heap gc=1 did not publish a completed forced GC: before %d after %q error %v", before.NumForcedGC, line, err)
				}
			}
		})
	}
	if resp := request(t, client, http.MethodGet, "/debug/pprof/"); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unregistered pprof index exposed: %d", resp.StatusCode)
	}
	if source.syncCalls.Load() != 0 || source.closed.Load() {
		t.Fatal("memory profiling synchronized or closed the borrowed Source")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("owned socket remains after close: %v", err)
	}
	client.Transport.(*http.Transport).CloseIdleConnections()
	if resp, err := client.Get("http://compactfs.local/debug/pprof/heap"); err == nil {
		_ = resp.Body.Close()
		t.Fatal("closed diagnostics service still accepts profiles")
	}
	if source.closed.Load() {
		t.Fatal("profile service closed its borrowed Source")
	}
}

func TestSocketPathPreservesExistingAddressAndLongHomeFallback(t *testing.T) {
	t.Setenv("HOME", "/home/cpfs-fixture")
	got, err := SocketPath("/mnt/compactfs")
	want := "/home/cpfs-fixture/.compactfs/run/c-febfef7160e3671e5d1890ec.sock"
	if err != nil || got != want {
		t.Fatalf("existing diagnostics address changed: %q %v", got, err)
	}
	t.Setenv("HOME", "/"+strings.Repeat("long-home", 30))
	got, err = SocketPath("/mnt/compactfs")
	want = filepath.Join(os.TempDir(), "compactfs-febfef7160e3671e5d1890ec.sock")
	if err != nil || got != want {
		t.Fatalf("long HOME fallback changed: %q %v", got, err)
	}
	if _, err := Listen("/mnt/compactfs", nil); err == nil {
		t.Fatal("nil Source accepted")
	}
}

func TestSyncFailureAndDefaultLogQueryOverUnixHTTP(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	source := &testSource{sync: func(context.Context) error { return errors.New("backend not ready") }}
	mount := filepath.Join(t.TempDir(), "mount")
	s, err := Listen(mount, source)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	path, err := SocketPath(mount)
	if err != nil {
		t.Fatal(err)
	}
	client := unixClient(path)
	defer client.Transport.(*http.Transport).CloseIdleConnections()
	resp := request(t, client, http.MethodPost, "/sync")
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusServiceUnavailable || string(body) != "backend not ready\n" {
		t.Fatalf("sync failure response changed: status %d body %q error %v", resp.StatusCode, body, err)
	}
	resp = request(t, client, http.MethodGet, "/logs")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("logs response: %d", resp.StatusCode)
	}
	source.mu.Lock()
	query := source.logRequest
	source.mu.Unlock()
	if query.after != 0 || query.limit != 200 || query.errorsOnly || query.path != "" {
		t.Fatalf("default logs query changed: %+v", query)
	}
}

func TestListenRefusesExistingResourcesAndReplacesOnlyStaleSocket(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	source := &testSource{}
	mount := filepath.Join(t.TempDir(), "mount")
	path, err := SocketPath(mount)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("owned by someone else"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Listen(mount, source); err == nil {
		t.Fatal("ordinary file was replaced")
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "owned by someone else" {
		t.Fatal("ordinary file was modified", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "target")
	if err := os.WriteFile(target, []byte("target"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}
	if _, err := Listen(mount, source); err == nil {
		t.Fatal("symlink was replaced")
	}
	if stat, err := os.Lstat(path); err != nil || stat.Mode()&os.ModeSymlink == 0 {
		t.Fatal("symlink was modified", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	stale, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	stale.(*net.UnixListener).SetUnlinkOnClose(false)
	if err := stale.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := Listen(mount, source)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	current, err := os.Lstat(path)
	if err != nil || current.Mode()&os.ModeSocket == 0 {
		t.Fatalf("stale socket was not replaced: %v", err)
	}
	if second, err := Listen(mount, source); err == nil {
		_ = second.Close()
		t.Fatal("active socket was replaced")
	}
	client := unixClient(path)
	defer client.Transport.(*http.Transport).CloseIdleConnections()
	if resp := request(t, client, http.MethodGet, "/stats"); resp.StatusCode != http.StatusOK {
		t.Fatalf("first listener was displaced: %d", resp.StatusCode)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if source.closed.Load() {
		t.Fatal("resource owner was closed")
	}
}

func TestClosePreservesReplacementPathAndIsIdempotent(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	mount := filepath.Join(t.TempDir(), "mount")
	source := &testSource{}
	s, err := Listen(mount, source)
	if err != nil {
		t.Fatal(err)
	}
	path, err := SocketPath(mount)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("replacement"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "replacement" {
		t.Fatal("Close removed a replacement file", err)
	}
	if source.closed.Load() {
		t.Fatal("Close owns only the diagnostics server")
	}
	var nilServer *Server
	if err := nilServer.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentCloseCancelsAndJoinsEnteredSync(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	entered := make(chan struct{})
	canceled := make(chan struct{})
	release := make(chan struct{})
	exited := make(chan struct{})
	source := &testSource{sync: func(ctx context.Context) error {
		close(entered)
		<-ctx.Done()
		close(canceled)
		<-release
		close(exited)
		return ctx.Err()
	}}
	mount := filepath.Join(t.TempDir(), "mount")
	s, err := Listen(mount, source)
	if err != nil {
		t.Fatal(err)
	}
	s.shutdownTimeout = 30 * time.Millisecond
	var releaseOnce sync.Once
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(release) })
		_ = s.Close()
	})
	path, err := SocketPath(mount)
	if err != nil {
		t.Fatal(err)
	}
	client := unixClient(path)
	defer client.Transport.(*http.Transport).CloseIdleConnections()
	requestDone := make(chan struct{})
	go func() {
		defer close(requestDone)
		req, err := http.NewRequest(http.MethodPost, "http://compactfs.local/sync", nil)
		if err != nil {
			return
		}
		resp, err := client.Do(req)
		if err == nil {
			_ = resp.Body.Close()
		}
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("request never entered Sync")
	}
	closed1, closed2 := make(chan error, 1), make(chan error, 1)
	go func() { closed1 <- s.Close() }()
	go func() { closed2 <- s.Close() }()
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not cancel the request BaseContext")
	}
	select {
	case err := <-closed1:
		t.Fatalf("Close returned while Source.Sync was still using the borrowed engine: %v", err)
	case err := <-closed2:
		t.Fatalf("concurrent Close returned while Source.Sync was still running: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	if source.closed.Load() {
		t.Fatal("borrowed Source was closed before handler exit")
	}
	releaseOnce.Do(func() { close(release) })
	select {
	case <-exited:
	case <-time.After(3 * time.Second):
		t.Fatal("Sync did not exit")
	}
	for _, done := range []chan error{closed1, closed2} {
		select {
		case err := <-done:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("forced shutdown should report timeout after handler drain: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("Close did not join the handler")
		}
	}
	select {
	case <-requestDone:
	case <-time.After(3 * time.Second):
		t.Fatal("client remained blocked after server closed its connection")
	}
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("owned socket was not cleaned after handlers exited: %v", err)
	}
	if source.closed.Load() {
		t.Fatal("diagnostics closed its borrowed Source")
	}
}

func TestStoppingAdmissionDoesNotEnterSource(t *testing.T) {
	source := &testSource{}
	s := &Server{source: source, closing: true}
	w := httptest.NewRecorder()
	s.admit(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("closing service admitted a request")
	})).ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/sync", nil))
	if w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), "closing") || source.syncCalls.Load() != 0 {
		t.Fatalf("closing admission response: %d %q", w.Code, w.Body.String())
	}
}
