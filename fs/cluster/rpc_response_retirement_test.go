package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Install observers before serving: the test never mutates hooks concurrently
// with the real WebSocket connection or its handler/writer goroutines.
func rpcRetirementFixture(t *testing.T, ctx context.Context, handler RPCHandler, observe func(*RPCServer)) *RPCClient {
	t.Helper()
	server, err := NewRPCServer(RPCServerConfig{
		ClusterID: "cluster", NodeID: "meta", MaxInflight: 1, WriteQueue: 1, PingInterval: time.Hour,
		Keys:    map[string]Identity{"client": {Principal: "alice", SecretAccessKey: testSecret, Roles: []string{"client"}}},
		Handler: handler,
	})
	if err != nil {
		t.Fatal(err)
	}
	if observe != nil {
		observe(server)
	}
	httpServer := httptest.NewServer(server)
	var client *RPCClient
	t.Cleanup(func() {
		if client != nil {
			_ = client.Close()
		}
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Close(closeCtx); err != nil {
			t.Error(err)
		}
		httpServer.Close()
	})
	client, err = DialRPC(ctx, httpServer.URL, RPCClientConfig{
		ClusterID: "cluster", NodeID: "meta", AccessKeyID: "client", SecretAccessKey: testSecret,
		MaxInflight: 4, WriteQueue: 4, PingInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func rpcRetirementAwait(t *testing.T, ctx context.Context, event <-chan struct{}, label string) {
	t.Helper()
	select {
	case <-event:
	case <-ctx.Done():
		t.Fatalf("%s: %v", label, ctx.Err())
	}
}

func rpcRetirementWantExhausted(t *testing.T, err error) {
	t.Helper()
	var remote *RPCError
	if !errors.As(err, &remote) || remote.Code != CodeResourceExhausted {
		t.Fatalf("executing request lost its inflight slot: got %v, want resource_exhausted", err)
	}
}

func TestRPCReplyVisibleRetiresInflightBeforeHandlerExit(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	queued, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	client := rpcRetirementFixture(t, ctx, func(_ context.Context, _ Principal, method string, _ json.RawMessage) (any, error) {
		return method, nil
	}, func(server *RPCServer) {
		server.afterResponseQueued = func(id string) {
			if id == "1" {
				close(queued)
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
		}
		server.afterCallFinished = func(id string) {
			if id == "1" {
				close(finished)
			}
		}
	})
	// This cleanup runs before the fixture closes client/server/HTTP resources.
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }); cancel() })
	var result string
	if err := client.Call(ctx, "first", nil, &result); err != nil || result != "first" {
		t.Fatalf("first real reply: result=%q err=%v", result, err)
	}
	rpcRetirementAwait(t, ctx, queued, "first handler after enqueue")
	select {
	case <-finished:
		t.Fatal("first handler exited before the boundary was tested")
	default:
	}
	if err := client.Call(ctx, "second", nil, &result); err != nil || result != "second" {
		t.Fatalf("serial call after visible reply still consumes old inflight slot: result=%q err=%v", result, err)
	}
	select {
	case <-finished:
		t.Fatal("second call required the old handler to exit")
	default:
	}
	releaseOnce.Do(func() { close(release) })
	rpcRetirementAwait(t, ctx, finished, "first handler cleanup")
}

func TestRPCReusedIDLateHandlerCannotRetireNewCall(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	queued, releaseFirst := make(chan struct{}), make(chan struct{})
	secondStarted, releaseSecond := make(chan struct{}), make(chan struct{})
	finished := make(chan string, 4)
	var releaseFirstOnce, releaseSecondOnce sync.Once
	var responseCount, probeCalls atomic.Int32
	var callers sync.WaitGroup
	client := rpcRetirementFixture(t, ctx, func(callCtx context.Context, _ Principal, method string, _ json.RawMessage) (any, error) {
		switch method {
		case "second":
			close(secondStarted)
			select {
			case <-releaseSecond:
				return "second", nil
			case <-callCtx.Done():
				return nil, callCtx.Err()
			}
		case "probe":
			probeCalls.Add(1)
		}
		return method, nil
	}, func(server *RPCServer) {
		server.afterResponseQueued = func(id string) {
			if id == "1" && responseCount.Add(1) == 1 {
				close(queued)
				select {
				case <-releaseFirst:
				case <-ctx.Done():
				}
			}
		}
		server.afterCallFinished = func(id string) { finished <- id }
	})
	t.Cleanup(func() {
		releaseFirstOnce.Do(func() { close(releaseFirst) })
		releaseSecondOnce.Do(func() { close(releaseSecond) })
		cancel()
		callers.Wait()
	})
	var first string
	if err := client.Call(ctx, "first", nil, &first); err != nil || first != "first" {
		t.Fatalf("first real reply: result=%q err=%v", first, err)
	}
	rpcRetirementAwait(t, ctx, queued, "first handler after enqueue")
	// The first synchronous Call has removed its pending client entry. A new
	// authenticated frame may now reuse ID1 with a strictly higher wire sequence.
	client.next.Store(0)
	type outcome struct {
		result string
		err    error
	}
	secondDone := make(chan outcome, 1)
	callers.Add(1)
	go func() {
		defer callers.Done()
		var result string
		err := client.Call(ctx, "second", nil, &result)
		secondDone <- outcome{result, err}
	}()
	select {
	case <-secondStarted:
	case got := <-secondDone:
		t.Fatalf("reused ID1 did not reach the second real handler: %+v", got)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	releaseFirstOnce.Do(func() { close(releaseFirst) })
	select {
	case id := <-finished:
		if id != "1" {
			t.Fatalf("unexpected retired request ID %q", id)
		}
	case <-ctx.Done():
		t.Fatal("old handler cleanup did not finish")
	}
	// The old handler has really run its cleanup, while the new ID1 handler
	// remains executing. Its late exit must not erase the new active entry.
	rpcRetirementWantExhausted(t, client.Call(ctx, "probe", nil, nil))
	if probeCalls.Load() != 0 {
		t.Fatal("concurrent over-limit probe reached the application handler")
	}
	releaseSecondOnce.Do(func() { close(releaseSecond) })
	select {
	case got := <-secondDone:
		if got.err != nil || got.result != "second" {
			t.Fatalf("second reused-ID call: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal("second reused-ID call did not finish")
	}
	callers.Wait()
}

func TestRPCExecutingHandlerStillConsumesInflight(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	started, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	var callers sync.WaitGroup
	client := rpcRetirementFixture(t, ctx, func(callCtx context.Context, _ Principal, method string, _ json.RawMessage) (any, error) {
		if method == "held" {
			close(started)
			select {
			case <-release:
			case <-callCtx.Done():
				return nil, callCtx.Err()
			}
		}
		return method, nil
	}, func(server *RPCServer) {
		server.afterCallFinished = func(id string) {
			if id == "1" {
				close(finished)
			}
		}
	})
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }); cancel(); callers.Wait() })
	done := make(chan error, 1)
	callers.Add(1)
	go func() { defer callers.Done(); done <- client.Call(ctx, "held", nil, nil) }()
	rpcRetirementAwait(t, ctx, started, "executing handler")
	rpcRetirementWantExhausted(t, client.Call(ctx, "over-limit", nil, nil))
	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("held call did not finish")
	}
	callers.Wait()
	rpcRetirementAwait(t, ctx, finished, "executing handler cleanup")
	var result string
	if err := client.Call(ctx, "after", nil, &result); err != nil || result != "after" {
		t.Fatalf("connection after genuine backpressure: result=%q err=%v", result, err)
	}
}
