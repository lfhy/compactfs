package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

const testSecret = "0123456789abcdef0123456789abcdef"

func rpcFixture(t *testing.T, handler RPCHandler, adjust func(*RPCServerConfig)) (*RPCServer, *httptest.Server, *RPCClient) {
	t.Helper()
	cfg := RPCServerConfig{ClusterID: "cluster", NodeID: "meta", Keys: map[string]Identity{"client": {Principal: "alice", SecretAccessKey: testSecret, Roles: []string{"client"}}}, Handler: handler, PingInterval: time.Hour}
	if adjust != nil {
		adjust(&cfg)
	}
	server, err := NewRPCServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := server.Close(ctx); err != nil {
			t.Error(err)
		}
		httpServer.Close()
	})
	client, err := DialRPC(context.Background(), httpServer.URL, RPCClientConfig{ClusterID: "cluster", NodeID: "meta", AccessKeyID: "client", SecretAccessKey: testSecret, PingInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return server, httpServer, client
}

func TestRPCConcurrentMatchingAndTypedErrors(t *testing.T) {
	_, _, client := rpcFixture(t, func(ctx context.Context, p Principal, method string, payload json.RawMessage) (any, error) {
		if p.ID != "alice" || p.AccessKeyID != "client" {
			return nil, errors.New("wrong principal")
		}
		if method == "missing" {
			return nil, Error(CodeNotFound, "missing object")
		}
		var number int
		if err := json.Unmarshal(payload, &number); err != nil {
			return nil, err
		}
		time.Sleep(time.Duration(31-number%32) * time.Microsecond)
		return number * 2, nil
	}, nil)
	var wg sync.WaitGroup
	for i := range 128 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			var result int
			if err := client.Call(context.Background(), "double", i, &result); err != nil {
				t.Error(err)
				return
			}
			if result != i*2 {
				t.Errorf("request %d got %d", i, result)
			}
		}(i)
	}
	wg.Wait()
	var remote *RPCError
	if err := client.Call(context.Background(), "missing", nil, nil); !errors.As(err, &remote) || remote.Code != CodeNotFound {
		t.Fatalf("typed error: %v", err)
	}
}

func TestRPCFastFrameSizeMatchesJSON(t *testing.T) {
	frames := []rpcFrame{
		{Version: ProtocolVersion, Type: "request", ClusterID: "cluster", NodeID: "meta", ConnID: "conn", Sequence: 17, RequestID: "42", Method: "authority.exchange", Deadline: 123456789, Payload: json.RawMessage(`{"operation":"status"}`), Signature: strings.Repeat("0", 64)},
		{Version: ProtocolVersion, Type: "response", ClusterID: "cluster", NodeID: "meta", ConnID: "conn", Sequence: 18, RequestID: "43", Payload: json.RawMessage(`null`), Error: Error(CodeInternal, "failed"), Signature: strings.Repeat("0", 64)},
		{Version: ProtocolVersion, Type: "hello", ClusterID: "cluster", NodeID: "meta", ConnID: "conn"},
	}
	for _, frame := range frames {
		got, ok := fastFrameSize(frame)
		if !ok {
			t.Fatalf("common frame rejected by fast path: %+v", frame)
		}
		wantBytes, err := json.Marshal(frame)
		if err != nil {
			t.Fatal(err)
		}
		if got != len(wantBytes) {
			t.Fatalf("frame size=%d, JSON size=%d: %s", got, len(wantBytes), wantBytes)
		}
	}
	validated := frames[0]
	validated.Payload, _ = json.Marshal(map[string]string{"operation": "status"})
	validated.payloadValidated = true
	if got, ok := fastFrameSize(validated); !ok {
		t.Fatal("validated local payload did not use fast path")
	} else {
		want, err := json.Marshal(validated)
		if err != nil {
			t.Fatal(err)
		}
		if got != len(want) {
			t.Fatalf("validated frame size=%d, JSON size=%d", got, len(want))
		}
	}
	escaped := frames[0]
	escaped.Method = "method<escaped>"
	if _, ok := fastFrameSize(escaped); ok {
		t.Fatal("escaped frame unexpectedly used fast path")
	}
	invalid := frames[0]
	invalid.Payload = json.RawMessage(`{"invalid"`)
	if _, ok := fastFrameSize(invalid); ok {
		t.Fatal("invalid payload unexpectedly used fast path")
	}
	for _, payload := range []string{` {"x":1} `, `{"x":"a<b"}`, `{"x":"é"}`} {
		withPayload := frames[0]
		withPayload.Payload = json.RawMessage(payload)
		if _, ok := fastFrameSize(withPayload); ok {
			t.Fatalf("non-compact or escaped payload unexpectedly used fast path: %s", payload)
		}
	}
}

func TestRPCCancelReleasesHandlerAndConnectionSurvives(t *testing.T) {
	started, stopped := make(chan struct{}), make(chan struct{})
	_, _, client := rpcFixture(t, func(ctx context.Context, _ Principal, method string, _ json.RawMessage) (any, error) {
		if method == "wait" {
			close(started)
			<-ctx.Done()
			close(stopped)
			return nil, ctx.Err()
		}
		return "ok", nil
	}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- client.Call(ctx, "wait", nil, nil) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("handler never started")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("cancel did not reach handler")
	}
	var result string
	if err := client.Call(context.Background(), "ping", nil, &result); err != nil || result != "ok" {
		t.Fatalf("surviving call: %q %v", result, err)
	}
}

func TestRPCServerCloseCancelsCallsAndDoesNotHang(t *testing.T) {
	started, stopped := make(chan struct{}), make(chan struct{})
	server, _, client := rpcFixture(t, func(ctx context.Context, _ Principal, _ string, _ json.RawMessage) (any, error) {
		close(started)
		<-ctx.Done()
		close(stopped)
		return nil, ctx.Err()
	}, nil)
	done := make(chan error, 1)
	go func() { done <- client.Call(context.Background(), "wait", nil, nil) }()
	<-started
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := server.Close(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("closed call succeeded")
		}
	case <-ctx.Done():
		t.Fatal("client call was not released")
	}
	select {
	case <-stopped:
	default:
		t.Fatal("handler remained alive")
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestRPCRejectsBadIdentityAndOversize(t *testing.T) {
	_, httpServer, client := rpcFixture(t, func(context.Context, Principal, string, json.RawMessage) (any, error) {
		return strings.Repeat("r", 4096), nil
	}, func(cfg *RPCServerConfig) { cfg.MaxMessageBytes = 1024 })
	for _, cfg := range []RPCClientConfig{
		{ClusterID: "wrong", NodeID: "meta", AccessKeyID: "client", SecretAccessKey: testSecret},
		{ClusterID: "cluster", NodeID: "wrong", AccessKeyID: "client", SecretAccessKey: testSecret},
		{ClusterID: "cluster", NodeID: "meta", AccessKeyID: "client", SecretAccessKey: strings.Repeat("x", 32)},
	} {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		conn, err := DialRPC(ctx, httpServer.URL, cfg)
		cancel()
		if err == nil {
			_ = conn.Close()
			t.Fatal("invalid authentication accepted")
		}
	}
	var remote *RPCError
	if err := client.Call(context.Background(), "large-result", nil, nil); !errors.As(err, &remote) || remote.Code != CodeResourceExhausted {
		t.Fatalf("oversize result: %v", err)
	}
}

func TestRPCInflightLimitAndDeadline(t *testing.T) {
	started := make(chan struct{}, 1)
	_, _, client := rpcFixture(t, func(ctx context.Context, _ Principal, method string, _ json.RawMessage) (any, error) {
		if method == "wait" {
			started <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return true, nil
	}, func(cfg *RPCServerConfig) { cfg.MaxInflight = 1 })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- client.Call(ctx, "wait", nil, nil) }()
	<-started
	var remote *RPCError
	if err := client.Call(context.Background(), "second", nil, nil); !errors.As(err, &remote) || remote.Code != CodeResourceExhausted {
		t.Fatalf("inflight limit: %v", err)
	}
	cancel()
	<-done
	deadline, stop := context.WithTimeout(context.Background(), time.Millisecond)
	defer stop()
	if err := client.Call(deadline, "wait", nil, nil); err == nil {
		t.Fatal("deadline call succeeded")
	}
}

func TestRPCRejectsSignedFrameReplay(t *testing.T) {
	calls := make(chan struct{}, 2)
	_, httpServer, _ := rpcFixture(t, func(context.Context, Principal, string, json.RawMessage) (any, error) {
		calls <- struct{}{}
		return true, nil
	}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(httpServer.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	hello, err := readFrame(ctx, conn, 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	auth := rpcFrame{Version: ProtocolVersion, Type: "auth", ClusterID: "cluster", NodeID: "meta", ConnID: hello.ConnID, AccessKeyID: "client", Sequence: 1}
	signFrame(testSecret, "client", &auth)
	if err := writeFrame(ctx, conn, 4<<20, auth); err != nil {
		t.Fatal(err)
	}
	if _, err := readFrame(ctx, conn, 4<<20); err != nil {
		t.Fatal(err)
	}
	request := rpcFrame{Version: ProtocolVersion, Type: "request", ClusterID: "cluster", NodeID: "meta", ConnID: hello.ConnID, Sequence: 2, RequestID: "x", Method: "once", Payload: json.RawMessage("null")}
	signFrame(testSecret, "client", &request)
	if err := writeFrame(ctx, conn, 4<<20, request); err != nil {
		t.Fatal(err)
	}
	if _, err := readFrame(ctx, conn, 4<<20); err != nil {
		t.Fatal(err)
	}
	if err := writeFrame(ctx, conn, 4<<20, request); err != nil {
		t.Fatal(err)
	}
	if _, err := readFrame(ctx, conn, 4<<20); err == nil {
		t.Fatal("replayed frame accepted")
	}
	if len(calls) != 1 {
		t.Fatalf("handler ran %d times", len(calls))
	}
}

func TestRPCIdleHeartbeat(t *testing.T) {
	_, _, client := rpcFixture(t, func(context.Context, Principal, string, json.RawMessage) (any, error) { return true, nil }, func(cfg *RPCServerConfig) { cfg.PingInterval = 5 * time.Millisecond; cfg.WriteTimeout = time.Second })
	time.Sleep(30 * time.Millisecond)
	var ok bool
	if err := client.Call(context.Background(), "after-idle", nil, &ok); err != nil || !ok {
		t.Fatalf("idle connection: %v", err)
	}
}
