package clustercli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func startClusterHTTPTest(t *testing.T, ctx context.Context, handler http.Handler) (*clusterHTTPServer, string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := newClusterHTTPServer(ctx, handler)
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = server.Shutdown(stop)
		_ = listener.Close()
		select {
		case err := <-served:
			if !errors.Is(err, http.ErrServerClosed) {
				t.Errorf("HTTP Serve: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Error("HTTP Serve did not exit")
		}
	})
	return server, listener.Addr().String()
}

func waitClusterHTTPTest(t *testing.T, done <-chan struct{}, description string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for %s", description)
	}
}

func TestClusterHTTPShutdownCancelsBaseContextAndJoins(t *testing.T) {
	type contextKey struct{}
	parent, cancelParent := context.WithCancel(context.WithValue(context.Background(), contextKey{}, "service"))
	defer cancelParent()
	entered, canceled, exited := make(chan struct{}), make(chan struct{}), make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	var resourceClosed, usedAfterClose, inherited atomic.Bool
	server, address := startClusterHTTPTest(t, parent, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		inherited.Store(r.Context().Value(contextKey{}) == "service")
		close(entered)
		<-r.Context().Done()
		close(canceled)
		<-release // A worker/resource cleanup may outlive connection cancellation.
		usedAfterClose.Store(resourceClosed.Load())
		close(exited)
	}))
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	client := &http.Client{Timeout: 3 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	requestDone := make(chan struct{})
	go func() {
		defer close(requestDone)
		response, err := client.Get("http://" + address)
		if err == nil {
			response.Body.Close()
		}
	}()
	waitClusterHTTPTest(t, entered, "request admission")
	stop, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	closed := make(chan struct{})
	var stopErr error
	go func() {
		stopErr = server.Shutdown(stop)
		resourceClosed.Store(true)
		close(closed)
	}()
	waitClusterHTTPTest(t, canceled, "BaseContext cancellation")
	waitClusterHTTPTest(t, requestDone, "forced connection close")
	select {
	case <-closed:
		t.Fatal("resource owner returned before the handler released its resource")
	default:
	}
	releaseOnce.Do(func() { close(release) })
	waitClusterHTTPTest(t, closed, "handler join")
	waitClusterHTTPTest(t, exited, "handler exit")
	if !errors.Is(stopErr, context.DeadlineExceeded) || !inherited.Load() || usedAfterClose.Load() {
		t.Fatalf("stop=%v inherited=%v resource closed early=%v", stopErr, inherited.Load(), usedAfterClose.Load())
	}
}

func TestClusterHTTPShutdownInterruptsSlowBodyBeforeResourceClose(t *testing.T) {
	entered, bodyInterrupted, exited := make(chan struct{}), make(chan struct{}), make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	var resourceClosed, usedAfterClose atomic.Bool
	var bodyErr error
	server, address := startClusterHTTPTest(t, context.Background(), http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(entered)
		// A raw TCP peer sends one byte of an eight-byte body, then stalls. This
		// deliberately uses network I/O that cancellation alone cannot interrupt.
		_, bodyErr = io.ReadAll(r.Body)
		close(bodyInterrupted)
		<-release
		usedAfterClose.Store(resourceClosed.Load())
		close(exited)
	}))
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	connection, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { connection.Close() })
	if _, err = fmt.Fprintf(connection, "PUT / HTTP/1.1\r\nHost: %s\r\nContent-Length: 8\r\n\r\na", address); err != nil {
		t.Fatal(err)
	}
	waitClusterHTTPTest(t, entered, "slow upload")
	stop, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	closed := make(chan struct{})
	var stopErr error
	go func() {
		stopErr = server.Shutdown(stop)
		resourceClosed.Store(true)
		close(closed)
	}()
	waitClusterHTTPTest(t, bodyInterrupted, "forced upload interruption")
	if bodyErr == nil {
		t.Fatal("incomplete request body unexpectedly completed")
	}
	select {
	case <-closed:
		t.Fatal("shutdown released resources while interrupted handler still owned them")
	default:
	}
	releaseOnce.Do(func() { close(release) })
	waitClusterHTTPTest(t, exited, "interrupted handler cleanup")
	waitClusterHTTPTest(t, closed, "resource owner close")
	if !errors.Is(stopErr, context.DeadlineExceeded) || usedAfterClose.Load() {
		t.Fatalf("shutdown=%v resource closed early=%v", stopErr, usedAfterClose.Load())
	}
}

func TestClusterHTTPBeginCloseRejectsKeepaliveAdmission(t *testing.T) {
	var calls atomic.Int32
	server, address := startClusterHTTPTest(t, context.Background(), http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	transport := &http.Transport{}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: time.Second}
	response, err := client.Get("http://" + address)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	server.beginClose()
	// The listener remains open until Shutdown; both keepalive and new TCP
	// requests must now be rejected without entering the resource-owning mux.
	for range 2 {
		response, err = client.Get("http://" + address)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, response.Body)
		response.Body.Close()
		if response.StatusCode != http.StatusServiceUnavailable || !response.Close {
			t.Fatalf("shutdown admission: status=%d close=%v", response.StatusCode, response.Close)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("handler admitted %d requests, want only initial request", calls.Load())
	}
	var joined sync.WaitGroup
	for range 8 {
		joined.Add(1)
		go func() {
			defer joined.Done()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := server.Shutdown(ctx); err != nil {
				t.Errorf("concurrent shutdown: %v", err)
			}
		}()
	}
	joined.Wait()
}
