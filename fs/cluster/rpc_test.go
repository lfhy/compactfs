package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestRPCFrameWriterMatchesMarshalAndReusesBuffer(t *testing.T) {
	frames := []rpcFrame{
		{Version: ProtocolVersion, Type: "hello", ClusterID: "cluster", NodeID: "meta", ConnID: "conn", Sequence: 1},
		{Version: ProtocolVersion, Type: "request", ClusterID: "集群", NodeID: "节点", ConnID: "连接", AccessKeyID: "ak", SecurityToken: "token", Sequence: 17, RequestID: "req", Method: "namespace.create", Deadline: -9, Payload: json.RawMessage(`{"name":"<value>"}`)},
		{Version: ProtocolVersion, Type: "response", RequestID: "req", Error: &RPCError{Code: "denied", Message: "拒绝 <now>"}, Signature: strings.Repeat("a", 64)},
	}
	writer := newRPCFrameWriter()
	for index, frame := range frames {
		want, err := json.Marshal(frame)
		if err != nil {
			t.Fatal(err)
		}
		got, err := writer.encode(frame)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("frame %d differs from encoding/json: got %s want %s", index, got, want)
		}
	}
}

func TestRPCFrameWriterTrimsOversizedRetainedBuffer(t *testing.T) {
	writer := newRPCFrameWriter()
	frame := rpcFrame{Version: ProtocolVersion, Type: "response", Payload: json.RawMessage(`"` + strings.Repeat("x", 1<<20) + `"`)}
	if _, err := writer.encode(frame); err != nil {
		t.Fatal(err)
	}
	if writer.buffer.Cap() <= rpcFrameWriterRetainedLimit {
		t.Fatalf("fixture did not grow writer buffer: %d", writer.buffer.Cap())
	}
	writer.trim()
	if writer.buffer.Cap() != 0 {
		t.Fatalf("oversized frame retained %d bytes", writer.buffer.Cap())
	}
	small := rpcFrame{Version: ProtocolVersion, Type: "hello"}
	got, err := writer.encode(small)
	if err != nil {
		t.Fatal(err)
	}
	want, err := json.Marshal(small)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("trimmed writer changed small frame: got %s want %s err=%v", got, want, err)
	}
}

type rpcReaderTestMessage struct {
	typ  websocket.MessageType
	data []byte
}

func rpcReaderTestWebSocket(t *testing.T, messages ...rpcReaderTestMessage) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{CompressionMode: websocket.CompressionDisabled})
		if err != nil {
			served <- err
			return
		}
		defer conn.CloseNow()
		for _, message := range messages {
			if err := conn.Write(ctx, message.typ, message.data); err != nil {
				served <- err
				return
			}
		}
		<-ctx.Done()
		served <- nil
	}))
	dialCtx, stopDial := context.WithTimeout(ctx, 5*time.Second)
	conn, _, err := websocket.Dial(dialCtx, "ws"+strings.TrimPrefix(httpServer.URL, "http"), nil)
	stopDial()
	if err != nil {
		cancel()
		httpServer.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		_ = conn.CloseNow()
		httpServer.Close()
		select {
		case err := <-served:
			if err != nil && !t.Failed() {
				t.Error(err)
			}
		case <-time.After(time.Second):
			t.Error("test WebSocket server did not stop")
		}
	})
	return conn
}

func rpcReaderTestFrame(t *testing.T, frame rpcFrame) rpcReaderTestMessage {
	t.Helper()
	data, err := json.Marshal(frame)
	if err != nil {
		t.Fatal(err)
	}
	return rpcReaderTestMessage{typ: websocket.MessageText, data: data}
}

func TestRPCFrameReaderReusesBufferAcrossFrames(t *testing.T) {
	frames := []rpcFrame{
		{
			Version: ProtocolVersion, Type: "request", ClusterID: "集群", NodeID: "meta", ConnID: "conn",
			Sequence: 2, RequestID: "first", Method: "namespace.lookup", Deadline: 17,
			Payload: json.RawMessage(`{"name":"` + strings.Repeat("x", 4096) + `"}`), Signature: strings.Repeat("a", 64),
		},
		{
			Version: ProtocolVersion, Type: "response", ClusterID: "cluster", NodeID: "meta", ConnID: "conn",
			Sequence: 3, RequestID: "second", Payload: json.RawMessage(`null`), Signature: strings.Repeat("b", 64),
		},
	}
	messages := make([]rpcReaderTestMessage, len(frames))
	for i := range frames {
		messages[i] = rpcReaderTestFrame(t, frames[i])
	}
	conn := rpcReaderTestWebSocket(t, messages...)
	conn.SetReadLimit(1 << 20)
	reader := newRPCFrameReader()
	reader.buffer.Grow(16 << 10)
	capacity := reader.buffer.Cap()
	for i, want := range frames {
		got, err := reader.read(context.Background(), conn, 1<<20)
		if err != nil {
			t.Fatalf("frame %d: %v", i, err)
		}
		gotJSON, _ := json.Marshal(got)
		wantJSON, _ := json.Marshal(want)
		if !bytes.Equal(gotJSON, wantJSON) {
			t.Fatalf("frame %d differs: got %s want %s", i, gotJSON, wantJSON)
		}
		if reader.buffer.Cap() != capacity {
			t.Fatalf("frame %d reallocated reader buffer: got %d want %d", i, reader.buffer.Cap(), capacity)
		}
	}
}

func TestRPCFrameReaderRejectsInvalidJSONAndProtocolThenContinues(t *testing.T) {
	valid := rpcFrame{Version: ProtocolVersion, Type: "response", RequestID: "valid", Payload: json.RawMessage(`null`)}
	wrongVersion := rpcFrame{Version: ProtocolVersion + 1, Type: "response", RequestID: "wrong-version"}
	conn := rpcReaderTestWebSocket(t,
		rpcReaderTestMessage{typ: websocket.MessageText, data: []byte(`{"version":`)},
		rpcReaderTestFrame(t, valid),
		rpcReaderTestFrame(t, wrongVersion),
		rpcReaderTestFrame(t, valid),
	)
	conn.SetReadLimit(1 << 20)
	reader := newRPCFrameReader()
	if _, err := reader.read(context.Background(), conn, 1<<20); err == nil {
		t.Fatal("invalid JSON frame was accepted")
	}
	if got, err := reader.read(context.Background(), conn, 1<<20); err != nil || got.RequestID != "valid" {
		t.Fatalf("reader did not recover after invalid JSON: frame=%+v err=%v", got, err)
	}
	if _, err := reader.read(context.Background(), conn, 1<<20); err == nil || err.Error() != "unsupported RPC protocol" {
		t.Fatalf("wrong protocol error=%v", err)
	}
	if got, err := reader.read(context.Background(), conn, 1<<20); err != nil || got.RequestID != "valid" {
		t.Fatalf("reader did not recover after wrong protocol: frame=%+v err=%v", got, err)
	}
}

func TestRPCFrameReaderRejectsBinaryAndOversizeThenContinues(t *testing.T) {
	valid := rpcFrame{Version: ProtocolVersion, Type: "response", RequestID: "valid", Payload: json.RawMessage(`null`)}
	oversize := rpcFrame{Version: ProtocolVersion, Type: "response", RequestID: "oversize", Payload: json.RawMessage(`"` + strings.Repeat("x", 4096) + `"`)}
	conn := rpcReaderTestWebSocket(t,
		rpcReaderTestMessage{typ: websocket.MessageBinary, data: []byte(`{"version":1}`)},
		rpcReaderTestFrame(t, valid),
		rpcReaderTestFrame(t, oversize),
		rpcReaderTestFrame(t, valid),
	)
	conn.SetReadLimit(1 << 20)
	reader := newRPCFrameReader()
	if _, err := reader.read(context.Background(), conn, 1<<20); err == nil || err.Error() != "invalid RPC message" {
		t.Fatalf("binary frame error=%v", err)
	}
	if got, err := reader.read(context.Background(), conn, 1<<20); err != nil || got.RequestID != "valid" {
		t.Fatalf("reader did not recover after binary frame: frame=%+v err=%v", got, err)
	}
	if _, err := reader.read(context.Background(), conn, 1024); err == nil || err.Error() != "invalid RPC message" {
		t.Fatalf("oversize frame error=%v", err)
	}
	if got, err := reader.read(context.Background(), conn, 1<<20); err != nil || got.RequestID != "valid" {
		t.Fatalf("reader did not recover after oversize frame: frame=%+v err=%v", got, err)
	}
}

func TestRPCFrameReaderTrimsLargeBufferAndKeepsSmallFramesWorking(t *testing.T) {
	large := rpcFrame{Version: ProtocolVersion, Type: "response", RequestID: "large", Payload: json.RawMessage(`"` + strings.Repeat("x", 128<<10) + `"`)}
	small := rpcFrame{Version: ProtocolVersion, Type: "response", RequestID: "small", Payload: json.RawMessage(`null`)}
	conn := rpcReaderTestWebSocket(t, rpcReaderTestFrame(t, large), rpcReaderTestFrame(t, small))
	conn.SetReadLimit(1 << 20)
	reader := newRPCFrameReader()
	if _, err := reader.read(context.Background(), conn, 1<<20); err != nil {
		t.Fatal(err)
	}
	if reader.buffer.Cap() != 0 {
		t.Fatalf("large frame retained %d bytes", reader.buffer.Cap())
	}
	if got, err := reader.read(context.Background(), conn, 1<<20); err != nil || got.RequestID != "small" {
		t.Fatalf("small frame after trim: frame=%+v err=%v", got, err)
	}
}

func TestRPCFrameReaderPreservesWebSocketReadLimit(t *testing.T) {
	frame := rpcFrame{Version: ProtocolVersion, Type: "response", RequestID: "limit", Payload: json.RawMessage(`"` + strings.Repeat("x", 256) + `"`)}
	conn := rpcReaderTestWebSocket(t, rpcReaderTestFrame(t, frame))
	conn.SetReadLimit(128)
	if _, err := newRPCFrameReader().read(context.Background(), conn, 1<<20); err == nil {
		t.Fatal("frame larger than the WebSocket read limit was accepted")
	}
}

func TestRPCFrameWriterFastPathMatchesMarshal(t *testing.T) {
	payload, err := json.Marshal(map[string]any{
		"name": "value", "count": 17, "ok": true, "items": []string{"a", "b"},
	})
	if err != nil {
		t.Fatal(err)
	}
	frames := []struct {
		name             string
		frame            rpcFrame
		payloadValidated bool
	}{
		{
			name: "request with all fields",
			frame: rpcFrame{
				Version: ProtocolVersion, Type: "request", ClusterID: "cluster", NodeID: "meta",
				ConnID: "connection", AccessKeyID: "access", SecurityToken: "token", Sequence: 17,
				RequestID: "request", Method: "namespace.lookup", Deadline: -9,
				Payload: payload, Signature: strings.Repeat("a", 64),
			},
			payloadValidated: true,
		},
		{
			name:  "response with simple error",
			frame: rpcFrame{Version: ProtocolVersion, Type: "response", Sequence: 18, RequestID: "request", Error: &RPCError{Code: "denied", Message: "retry"}, Signature: strings.Repeat("b", 64)},
		},
		{
			name:  "hello with omitted fields",
			frame: rpcFrame{Version: ProtocolVersion, Type: "hello", ClusterID: "cluster", NodeID: "meta", ConnID: "connection"},
		},
		{
			name:  "validated null payload",
			frame: rpcFrame{Version: ProtocolVersion, Type: "response", RequestID: "request", Payload: json.RawMessage(`null`)},
		},
		{
			name:  "empty payload omitted",
			frame: rpcFrame{Version: ProtocolVersion, Type: "response", RequestID: "request"},
		},
	}
	writer := newRPCFrameWriter()
	for _, test := range frames {
		t.Run(test.name, func(t *testing.T) {
			want, err := json.Marshal(test.frame)
			if err != nil {
				t.Fatal(err)
			}
			got, ok := writer.encodeFast(test.frame, test.payloadValidated)
			if !ok {
				t.Fatal("canonical frame did not use the fast encoder")
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("fast frame differs from encoding/json:\n got %s\nwant %s", got, want)
			}
			got, err = writer.encodeValidated(test.frame, test.payloadValidated)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("public encoding differs: got %s want %s err=%v", got, want, err)
			}
		})
	}
}

func TestRPCFrameWriterFastPathFallsBackWithoutChangingBytes(t *testing.T) {
	base := rpcFrame{
		Version: ProtocolVersion, Type: "request", ClusterID: "cluster", NodeID: "meta",
		ConnID: "connection", Sequence: 17, RequestID: "request", Method: "lookup",
		Payload: json.RawMessage(`{"name":"value"}`), Signature: strings.Repeat("a", 64),
	}
	cases := []struct {
		name  string
		frame rpcFrame
	}{
		{"escaped string", func() rpcFrame { f := base; f.Method = "lookup<value>"; return f }()},
		{"unicode string", func() rpcFrame { f := base; f.NodeID = "节点"; return f }()},
		{"escaped error", func() rpcFrame { f := base; f.Error = &RPCError{Code: "denied", Message: "拒绝<now>"}; return f }()},
		{"padded payload", func() rpcFrame { f := base; f.Payload = json.RawMessage(` { "name" : "value" } `); return f }()},
		{"html payload", func() rpcFrame { f := base; f.Payload = json.RawMessage(`{"name":"<value>"}`); return f }()},
		{"unicode payload", func() rpcFrame { f := base; f.Payload = json.RawMessage(`{"name":"é"}`); return f }()},
	}
	writer := newRPCFrameWriter()
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if _, ok := writer.encodeFast(test.frame, false); ok {
				t.Fatal("non-canonical frame unexpectedly used the fast encoder")
			}
			want, err := json.Marshal(test.frame)
			if err != nil {
				t.Fatal(err)
			}
			got, err := writer.encode(test.frame)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("fallback bytes differ: got %s want %s err=%v", got, want, err)
			}
		})
	}
	invalid := base
	invalid.Payload = json.RawMessage(`{"name":`)
	if _, ok := writer.encodeFast(invalid, false); ok {
		t.Fatal("invalid payload unexpectedly used the fast encoder")
	}
	if _, err := writer.encode(invalid); err == nil {
		t.Fatal("invalid payload did not fail through the standard encoder")
	}
}

func TestRPCFrameSizeAdmissionReservesMaximumSequence(t *testing.T) {
	frame := rpcFrame{Version: ProtocolVersion, Type: "request", ClusterID: "cluster", NodeID: "meta", ConnID: "connection", Sequence: 1, RequestID: "request", Method: "lookup", Payload: json.RawMessage(`{"name":"value"}`)}
	lowSequence := frame
	lowSequence.Signature = strings.Repeat("0", 64)
	lowRaw, err := json.Marshal(lowSequence)
	if err != nil {
		t.Fatal(err)
	}
	maxSequence := frame
	maxSequence.Sequence = math.MaxUint64
	maxSequence.Signature = strings.Repeat("0", 64)
	maxRaw, err := json.Marshal(maxSequence)
	if err != nil {
		t.Fatal(err)
	}
	if len(maxRaw) <= len(lowRaw) {
		t.Fatalf("maximum sequence did not enlarge frame: low=%d max=%d", len(lowRaw), len(maxRaw))
	}
	if fitsFrameKnownPayload(int64(len(lowRaw)), frame, frame.ClusterID, frame.NodeID, frame.ConnID) {
		t.Fatalf("size admission accepted a limit that only fits the low sequence: low=%d max=%d", len(lowRaw), len(maxRaw))
	}
	if !fitsFrameKnownPayload(int64(len(maxRaw)), frame, frame.ClusterID, frame.NodeID, frame.ConnID) {
		t.Fatalf("size admission rejected its conservative maximum: max=%d", len(maxRaw))
	}
}

func BenchmarkRPCFrameEncoding(b *testing.B) {
	frame := rpcFrame{Version: ProtocolVersion, Type: "response", ClusterID: "cluster", NodeID: "meta", ConnID: "connection", Sequence: 17, RequestID: "request", Method: "namespace.lookup", Payload: json.RawMessage(`{"name":"value"}`), Signature: strings.Repeat("a", 64)}
	b.Run("marshal", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			data, err := json.Marshal(frame)
			if err != nil {
				b.Fatal(err)
			}
			if len(data) == 0 {
				b.Fatal("empty frame")
			}
		}
	})
	b.Run("reuse", func(b *testing.B) {
		writer := newRPCFrameWriter()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			data, err := writer.encode(frame)
			if err != nil {
				b.Fatal(err)
			}
			if len(data) == 0 {
				b.Fatal("empty frame")
			}
		}
	})
	b.Run("validated", func(b *testing.B) {
		writer := newRPCFrameWriter()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			data, err := writer.encodeValidated(frame, true)
			if err != nil {
				b.Fatal(err)
			}
			if len(data) == 0 {
				b.Fatal("empty frame")
			}
		}
	})
}

func BenchmarkRPCFrameSizeAdmission(b *testing.B) {
	frame := rpcFrame{Version: ProtocolVersion, Type: "request", ClusterID: "cluster", NodeID: "meta", ConnID: "connection", Sequence: 17, RequestID: "request", Method: "namespace.lookup", Payload: json.RawMessage(`{"name":"value"}`)}
	const max = int64(4 << 20)
	b.Run("duplicate", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if !fitsFrameKnownPayload(max, frame, frame.ClusterID, frame.NodeID, frame.ConnID) || !fitsFrameForPayload(max, frame, frame.ClusterID, frame.NodeID, frame.ConnID, true) {
				b.Fatal("frame rejected")
			}
		}
	})
	b.Run("validated", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if !fitsFrameKnownPayload(max, frame, frame.ClusterID, frame.NodeID, frame.ConnID) {
				b.Fatal("frame rejected")
			}
		}
	})
}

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

func TestRPCResponseQueuedContextClosesAfterResponseIsQueued(t *testing.T) {
	captured := make(chan (<-chan struct{}), 1)
	_, _, client := rpcFixture(t, func(ctx context.Context, _ Principal, _ string, _ json.RawMessage) (any, error) {
		queued := RPCResponseQueued(ctx)
		if queued == nil {
			t.Error("RPC response-queued channel missing from handler context")
		} else {
			captured <- queued
		}
		return "accepted", nil
	}, nil)
	var result string
	if err := client.Call(context.Background(), "response-aware", nil, &result); err != nil {
		t.Fatal(err)
	}
	if result != "accepted" {
		t.Fatalf("response=%q", result)
	}
	select {
	case <-<-captured:
	case <-time.After(time.Second):
		t.Fatal("response-queued channel did not close after response enqueue")
	}
}

func TestRPCResponseWrittenContextClosesAfterWriterAttempt(t *testing.T) {
	captured := make(chan (<-chan struct{}), 1)
	_, _, client := rpcFixture(t, func(ctx context.Context, _ Principal, _ string, _ json.RawMessage) (any, error) {
		written := RPCResponseWritten(ctx)
		if written == nil {
			t.Error("RPC response-written channel missing from handler context")
		} else {
			captured <- written
		}
		return "accepted", nil
	}, nil)
	var result string
	if err := client.Call(context.Background(), "response-written", nil, &result); err != nil {
		t.Fatal(err)
	}
	if result != "accepted" {
		t.Fatalf("response=%q", result)
	}
	select {
	case <-<-captured:
	case <-time.After(time.Second):
		t.Fatal("response-written channel did not close after writer attempt")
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
	if got, ok := fastFrameSizeKnownPayload(validated); !ok {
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
