package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

const frameAuthenticatorWSLimit = 4 << 20

type frameAuthenticatorWSMessage struct {
	Number int    `json:"number"`
	Body   string `json:"body"`
}

type frameAuthenticatorWSReply struct {
	frameAuthenticatorWSMessage
	Principal   string `json:"principal"`
	AccessKeyID string `json:"access_key_id"`
}

func frameAuthenticatorWSBody(number int) string {
	if number == 7 {
		return strings.Repeat("x", (64<<10)+1)
	}
	return strings.Repeat("body", number*37)
}

func TestFrameAuthenticatorWSConcurrentConnectionsKeepKeysAndCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	slowStarted := []chan struct{}{make(chan struct{}), make(chan struct{})}
	releaseSlow := []chan struct{}{make(chan struct{}), make(chan struct{})}
	cancelStarted := []chan struct{}{make(chan struct{}), make(chan struct{})}
	cancelStopped := []chan struct{}{make(chan struct{}), make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseSlow[0]); close(releaseSlow[1]) }) }
	defer release()
	_, endpoint, first := rpcFixture(t, func(callCtx context.Context, p Principal, method string, payload json.RawMessage) (any, error) {
		index := 0
		if p.AccessKeyID == "second" {
			index = 1
		} else if p.AccessKeyID != "client" {
			return nil, errors.New("unexpected authenticated key")
		}
		if method == "cancel" {
			close(cancelStarted[index])
			<-callCtx.Done()
			close(cancelStopped[index])
			return nil, callCtx.Err()
		}
		var message frameAuthenticatorWSMessage
		if err := json.Unmarshal(payload, &message); err != nil {
			return nil, err
		}
		if method == "slow" {
			close(slowStarted[index])
			select {
			case <-releaseSlow[index]:
			case <-callCtx.Done():
				return nil, callCtx.Err()
			}
		} else if method != "echo" {
			return nil, errors.New("unexpected method")
		}
		return frameAuthenticatorWSReply{frameAuthenticatorWSMessage: message, Principal: p.ID, AccessKeyID: p.AccessKeyID}, nil
	}, func(cfg *RPCServerConfig) {
		cfg.Keys["second"] = Identity{Principal: "bob", SecretAccessKey: strings.Repeat("z", 32), Roles: []string{"client"}}
	})
	second, err := DialRPC(ctx, endpoint.URL, RPCClientConfig{ClusterID: "cluster", NodeID: "meta", AccessKeyID: "second", SecretAccessKey: strings.Repeat("z", 32), PingInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = second.Close() })
	clients := []*RPCClient{first, second}
	principals := []string{"alice", "bob"}
	keys := []string{"client", "second"}
	call := func(index int, callCtx context.Context, method string, number int) error {
		message := frameAuthenticatorWSMessage{Number: number, Body: frameAuthenticatorWSBody(number)}
		var result frameAuthenticatorWSReply
		if err := clients[index].Call(callCtx, method, message, &result); err != nil {
			return fmt.Errorf("connection %d call %d: %w", index, number, err)
		}
		if result.Number != number || result.Body != message.Body || result.Principal != principals[index] || result.AccessKeyID != keys[index] {
			return fmt.Errorf("connection %d call %d returned a different payload or identity", index, number)
		}
		return nil
	}
	wait := func(ch <-chan struct{}, message string) {
		t.Helper()
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatal(message)
		}
	}
	slowDone := []chan error{make(chan error, 1), make(chan error, 1)}
	cancelDone := []chan error{make(chan error, 1), make(chan error, 1)}
	stops := make([]context.CancelFunc, len(clients))
	for index := range clients {
		go func() { slowDone[index] <- call(index, ctx, "slow", 1) }()
		wait(slowStarted[index], "slow request did not enter handler")
		callCtx, stop := context.WithCancel(ctx)
		stops[index] = stop
		defer stop()
		go func() { cancelDone[index] <- clients[index].Call(callCtx, "cancel", nil, nil) }()
		wait(cancelStarted[index], "cancelable request did not enter handler")
	}
	echoDone := make(chan error, len(clients)*8)
	for index := range clients {
		for number := range 8 {
			go func() { echoDone <- call(index, ctx, "echo", number) }()
		}
	}
	for _, stop := range stops {
		stop()
	}
	for range len(clients) * 8 {
		select {
		case err := <-echoDone:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("concurrent calls did not complete")
		}
	}
	for index := range clients {
		select {
		case err := <-slowDone[index]:
			t.Fatalf("blocked first request completed before later responses: %v", err)
		default:
		}
		select {
		case err := <-cancelDone[index]:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled call: %v", err)
			}
		case <-ctx.Done():
			t.Fatal("canceled call did not complete")
		}
		wait(cancelStopped[index], "cancel frame did not stop handler")
	}
	// All later responses arrived while the earlier request remained blocked.
	// Each direction has now processed interleaved request, response and cancel frames.
	release()
	for index := range clients {
		select {
		case err := <-slowDone[index]:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("released request did not complete")
		}
		if err := call(index, ctx, "echo", 2); err != nil {
			t.Fatalf("connection did not survive cancellation: %v", err)
		}
	}
}

func frameAuthenticatorWSRawClient(t *testing.T, ctx context.Context, endpoint string) (*websocket.Conn, rpcFrame) {
	t.Helper()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(endpoint, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.CloseNow() })
	hello, err := readFrame(ctx, conn, frameAuthenticatorWSLimit)
	if err != nil {
		t.Fatal(err)
	}
	auth := rpcFrame{Version: ProtocolVersion, Type: "auth", ClusterID: "cluster", NodeID: "meta", ConnID: hello.ConnID, AccessKeyID: "client", Sequence: 1}
	signFrame(testSecret, "client", &auth)
	if err := writeFrame(ctx, conn, frameAuthenticatorWSLimit, auth); err != nil {
		t.Fatal(err)
	}
	ready, err := readFrame(ctx, conn, frameAuthenticatorWSLimit)
	if err != nil || ready.Type != "ready" || ready.Sequence != 1 || !validFrame(testSecret, "server", ready) {
		t.Fatalf("raw client handshake failed: %v", err)
	}
	return conn, hello
}

func frameAuthenticatorWSCorruptSignature(frame *rpcFrame) {
	if frame.Signature[0] == '0' {
		frame.Signature = "1" + frame.Signature[1:]
	} else {
		frame.Signature = "0" + frame.Signature[1:]
	}
}

func TestFrameAuthenticatorWSServerRejectsBadRequestSignature(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered := make(chan string, 2)
	_, endpoint, _ := rpcFixture(t, func(_ context.Context, _ Principal, method string, _ json.RawMessage) (any, error) {
		entered <- method
		return true, nil
	}, nil)
	conn, hello := frameAuthenticatorWSRawClient(t, ctx, endpoint.URL)
	request := rpcFrame{Version: ProtocolVersion, Type: "request", ClusterID: "cluster", NodeID: "meta", ConnID: hello.ConnID, Sequence: 2, RequestID: "warm", Method: "warm", Payload: json.RawMessage("null")}
	signFrame(testSecret, "client", &request)
	if err := writeFrame(ctx, conn, frameAuthenticatorWSLimit, request); err != nil {
		t.Fatal(err)
	}
	response, err := readFrame(ctx, conn, frameAuthenticatorWSLimit)
	if err != nil || response.Type != "response" || response.RequestID != "warm" || !validFrame(testSecret, "server", response) {
		t.Fatalf("valid steady-state request failed: %v", err)
	}
	if method := <-entered; method != "warm" {
		t.Fatal("wrong initial handler")
	}
	request.Sequence, request.RequestID, request.Method = 3, "forged", "forged"
	signFrame(testSecret, "client", &request)
	frameAuthenticatorWSCorruptSignature(&request)
	if err := writeFrame(ctx, conn, frameAuthenticatorWSLimit, request); err != nil {
		t.Fatal(err)
	}
	if _, err := readFrame(ctx, conn, frameAuthenticatorWSLimit); err == nil {
		t.Fatal("server accepted bad steady-state request signature")
	}
	if ctx.Err() != nil {
		t.Fatal("server did not promptly reject bad signature")
	}
	select {
	case <-entered:
		t.Fatal("bad request signature entered handler")
	default:
	}
}

func TestFrameAuthenticatorWSExpiredIdentityRejectsAuthenticatedFrame(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	entered := make(chan string, 2)
	var expires time.Time
	_, endpoint, _ := rpcFixture(t, func(_ context.Context, _ Principal, method string, _ json.RawMessage) (any, error) {
		entered <- method
		return true, nil
	}, func(cfg *RPCServerConfig) {
		expires = time.Now().Add(2 * time.Second)
		identity := cfg.Keys["client"]
		identity.Expires = expires
		cfg.Keys["client"] = identity
	})
	conn, hello := frameAuthenticatorWSRawClient(t, ctx, endpoint.URL)
	request := rpcFrame{Version: ProtocolVersion, Type: "request", ClusterID: "cluster", NodeID: "meta", ConnID: hello.ConnID, Sequence: 2, RequestID: "warm", Method: "warm", Payload: json.RawMessage("null")}
	signFrame(testSecret, "client", &request)
	if err := writeFrame(ctx, conn, frameAuthenticatorWSLimit, request); err != nil {
		t.Fatal(err)
	}
	response, err := readFrame(ctx, conn, frameAuthenticatorWSLimit)
	if err != nil || response.Type != "response" || response.RequestID != "warm" || !validFrame(testSecret, "server", response) {
		t.Fatalf("request before identity expiry failed: %v", err)
	}
	if method := <-entered; method != "warm" {
		t.Fatal("wrong initial handler")
	}
	// The connection retains the authenticated identity snapshot. Its expiry
	// must still be checked for each frame after successful MAC verification.
	timer := time.NewTimer(time.Until(expires) + 10*time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		t.Fatal("identity expiry wait exceeded test deadline")
	}
	if time.Now().Before(expires) {
		t.Fatal("identity has not expired")
	}
	request.Sequence, request.RequestID, request.Method = 3, "expired", "expired"
	signFrame(testSecret, "client", &request)
	if err := writeFrame(ctx, conn, frameAuthenticatorWSLimit, request); err != nil {
		t.Fatal(err)
	}
	if _, err := readFrame(ctx, conn, frameAuthenticatorWSLimit); err == nil {
		t.Fatal("server accepted authenticated frame after identity expiry")
	}
	if ctx.Err() != nil {
		t.Fatal("server did not promptly reject expired identity")
	}
	select {
	case <-entered:
		t.Fatal("expired identity entered handler")
	default:
	}
}

func TestFrameAuthenticatorWSClientRejectsBadResponseSignature(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	served := make(chan error, 1)
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		served <- func() error {
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{CompressionMode: websocket.CompressionDisabled})
			if err != nil {
				return err
			}
			defer conn.CloseNow()
			hello := rpcFrame{Version: ProtocolVersion, Type: "hello", ClusterID: "cluster", NodeID: "meta", ConnID: "frame-authenticator-response"}
			if err := writeFrame(ctx, conn, frameAuthenticatorWSLimit, hello); err != nil {
				return err
			}
			auth, err := readFrame(ctx, conn, frameAuthenticatorWSLimit)
			if err != nil {
				return err
			}
			if auth.Type != "auth" || auth.Sequence != 1 || auth.ConnID != hello.ConnID || !validFrame(testSecret, "client", auth) {
				return errors.New("invalid test client handshake")
			}
			ready := rpcFrame{Version: ProtocolVersion, Type: "ready", ClusterID: "cluster", NodeID: "meta", ConnID: hello.ConnID, Sequence: 1}
			signFrame(testSecret, "server", &ready)
			if err := writeFrame(ctx, conn, frameAuthenticatorWSLimit, ready); err != nil {
				return err
			}
			var pending []rpcFrame
			for sequence := uint64(2); sequence <= 4; sequence++ {
				request, err := readFrame(ctx, conn, frameAuthenticatorWSLimit)
				if err != nil {
					return err
				}
				if request.Type != "request" || request.Sequence != sequence || request.ConnID != hello.ConnID || !validFrame(testSecret, "client", request) {
					return errors.New("invalid steady-state test client request")
				}
				if sequence == 2 {
					response := rpcFrame{Version: ProtocolVersion, Type: "response", ClusterID: "cluster", NodeID: "meta", ConnID: hello.ConnID, Sequence: 2, RequestID: request.RequestID, Payload: json.RawMessage(`"warm"`)}
					signFrame(testSecret, "server", &response)
					if err := writeFrame(ctx, conn, frameAuthenticatorWSLimit, response); err != nil {
						return err
					}
				} else {
					pending = append(pending, request)
				}
			}
			response := rpcFrame{Version: ProtocolVersion, Type: "response", ClusterID: "cluster", NodeID: "meta", ConnID: hello.ConnID, Sequence: 3, RequestID: pending[0].RequestID, Payload: json.RawMessage(`"forged"`)}
			signFrame(testSecret, "server", &response)
			frameAuthenticatorWSCorruptSignature(&response)
			if err := writeFrame(ctx, conn, frameAuthenticatorWSLimit, response); err != nil {
				return err
			}
			// Keep the peer open: both pending calls must fail because verification
			// rejected the response, rather than because this test server closed.
			if _, err := readFrame(ctx, conn, frameAuthenticatorWSLimit); err == nil {
				return errors.New("client sent another frame after bad response")
			}
			return nil
		}()
	}))
	t.Cleanup(func() {
		cancel()
		endpoint.Close()
		select {
		case err := <-served:
			if err != nil && !t.Failed() {
				t.Error(err)
			}
		case <-time.After(time.Second):
			t.Error("test WebSocket server did not stop")
		}
	})
	client, err := DialRPC(ctx, endpoint.URL, RPCClientConfig{ClusterID: "cluster", NodeID: "meta", AccessKeyID: "client", SecretAccessKey: testSecret, PingInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	var warm string
	if err := client.Call(ctx, "warm", nil, &warm); err != nil || warm != "warm" {
		t.Fatalf("valid steady-state response failed: %v", err)
	}
	done := make(chan error, 2)
	for range 2 {
		go func() { done <- client.Call(ctx, "pending", nil, nil) }()
	}
	for range 2 {
		select {
		case err := <-done:
			var remote *RPCError
			if !errors.As(err, &remote) || remote.Code != CodeUnauthenticated {
				t.Fatalf("bad response signature did not fail pending call with unauthenticated: %v", err)
			}
		case <-ctx.Done():
			t.Fatal("bad response signature left a call pending")
		}
	}
	select {
	case <-client.Done():
	case <-ctx.Done():
		t.Fatal("bad response signature did not stop client loops")
	}
}
