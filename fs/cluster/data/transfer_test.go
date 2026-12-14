package data

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
)

func allow(*http.Request, Operation, Transfer) error { return nil }

func fixture(t testing.TB, payload []byte) (Transfer, *backend.Local, *Server, string) {
	t.Helper()
	b, err := backend.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	stage := t.TempDir()
	s, err := NewServer(ServerConfig{NodeID: "node-a", StorageIncarnation: "disk-a", Backend: b, StagingDir: stage, Authorize: allow})
	if err != nil {
		t.Fatal(err)
	}
	d, err := NewDescriptor(chunk.Hash(payload), int64(len(payload)), "raw", payload)
	if err != nil {
		t.Fatal(err)
	}
	return Transfer{Descriptor: d, NodeID: "node-a", StorageIncarnation: "disk-a", UploadID: "upload", AttemptID: "attempt"}, b, s, stage
}

func clientFor(t testing.TB) *Client {
	t.Helper()
	c, err := NewClient(ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func TestLocalRoundTripRestartAndConflict(t *testing.T) {
	payload := bytes.Repeat([]byte("durable immutable object"), 8192)
	tr, b, server, stage := fixture(t, payload)
	h := httptest.NewServer(server)
	c := clientFor(t)
	node := Node{NodeID: tr.NodeID, Endpoints: []string{h.URL}}
	for i := 0; i < 2; i++ {
		receipt, err := c.Put(context.Background(), node, tr, bytes.NewReader(payload))
		if err != nil || receipt.Transfer != tr || receipt.DurableAt.IsZero() {
			t.Fatalf("receipt=%+v err=%v", receipt, err)
		}
	}
	h.Close()
	// Reopen the real disk backend/server, retaining neither server nor client state.
	reopened, err := backend.NewLocal(b.Root)
	if err != nil {
		t.Fatal(err)
	}
	restarted, err := NewServer(ServerConfig{NodeID: tr.NodeID, StorageIncarnation: tr.StorageIncarnation, Backend: reopened, StagingDir: stage, Authorize: allow})
	if err != nil {
		t.Fatal(err)
	}
	h = httptest.NewServer(restarted)
	defer h.Close()
	node.Endpoints[0] = h.URL
	got, err := c.Get(context.Background(), node, tr)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("restart read: %v", err)
	}
	entries, err := os.ReadDir(stage)
	if err != nil || len(entries) != 0 {
		t.Fatalf("staging leaked: %v %v", entries, err)
	}
	// Simulate a disk bit flip after persistence. Reads cannot return the bytes,
	// and an idempotent retry cannot overwrite the conflicting object.
	bad := bytes.Repeat([]byte("!"), len(payload))
	if err := os.WriteFile(filepath.Join(b.Root, filepath.FromSlash(ObjectKey(tr.Descriptor))), bad, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Get(context.Background(), node, tr); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("corruption: %v", err)
	}
	if _, err := c.Put(context.Background(), node, tr, bytes.NewReader(payload)); err == nil {
		t.Fatal("overwrote conflicting immutable bytes")
	}
	stored, _ := os.ReadFile(filepath.Join(b.Root, filepath.FromSlash(ObjectKey(tr.Descriptor))))
	if !bytes.Equal(stored, bad) {
		t.Fatal("conflict replaced existing bytes")
	}
}

func TestLocalTransformPublishesExactTargetAndKeepsRawSource(t *testing.T) {
	raw := bytes.Repeat([]byte("locally transformed raw source "), 512)
	tr, _, server, _ := fixture(t, raw)
	encoder, err := chunk.CPUCodec("gzip")
	if err != nil {
		t.Fatal(err)
	}
	server.cfg.Transform = func(ctx context.Context, source, target Descriptor, input []byte) ([]byte, error) {
		if source.Codec != "raw" || target.Codec != "gzip" {
			t.Fatalf("unexpected transform descriptors: source=%+v target=%+v", source, target)
		}
		var encoded bytes.Buffer
		if _, err := encoder.Encode(ctx, input, &encoded); err != nil {
			return nil, err
		}
		return encoded.Bytes(), nil
	}
	h := httptest.NewServer(server)
	defer h.Close()
	c := clientFor(t)
	node := Node{tr.NodeID, []string{h.URL}}
	if _, err := c.Put(context.Background(), node, tr, bytes.NewReader(raw)); err != nil {
		t.Fatal(err)
	}
	var encoded bytes.Buffer
	if _, err := encoder.Encode(context.Background(), raw, &encoded); err != nil {
		t.Fatal(err)
	}
	d, err := NewScopedDescriptor(tr.Descriptor.NamespaceID, tr.Descriptor.RawHash, tr.Descriptor.RawSize, "gzip", encoded.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	target := Transfer{Descriptor: d, NodeID: tr.NodeID, StorageIncarnation: tr.StorageIncarnation, UploadID: "transform-upload", AttemptID: "transform-attempt"}
	if _, err := c.Transform(context.Background(), node, target); err != nil {
		t.Fatal(err)
	}
	got, err := c.Get(context.Background(), node, target)
	if err != nil || !bytes.Equal(got, encoded.Bytes()) {
		t.Fatalf("transformed read: err=%v bytes=%d", err, len(got))
	}
	unchanged, err := c.Get(context.Background(), node, tr)
	if err != nil || !bytes.Equal(unchanged, raw) {
		t.Fatalf("raw source changed: err=%v bytes=%d", err, len(unchanged))
	}
}

func TestTransformFallsBackWhenDataNodeLacksCapability(t *testing.T) {
	payload := []byte("transform capability is optional")
	tr, _, server, _ := fixture(t, payload)
	h := httptest.NewServer(server)
	defer h.Close()
	c := clientFor(t)
	encoder, err := chunk.CPUCodec("gzip")
	if err != nil {
		t.Fatal(err)
	}
	var encoded bytes.Buffer
	if _, err := encoder.Encode(context.Background(), payload, &encoded); err != nil {
		t.Fatal(err)
	}
	d, err := NewScopedDescriptor("", tr.Descriptor.RawHash, tr.Descriptor.RawSize, "gzip", encoded.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	target := Transfer{Descriptor: d, NodeID: tr.NodeID, StorageIncarnation: tr.StorageIncarnation, UploadID: "unsupported-upload", AttemptID: "unsupported-attempt"}
	if _, err := c.Transform(context.Background(), Node{tr.NodeID, []string{h.URL}}, target); !errors.Is(err, backend.ErrNotSupported) {
		t.Fatalf("unsupported transform error=%v", err)
	}
}

func TestEmptyObjectAndInputOwnership(t *testing.T) {
	tr, _, s, _ := fixture(t, nil)
	h := httptest.NewServer(s)
	defer h.Close()
	c := clientFor(t)
	node := Node{tr.NodeID, []string{h.URL}}
	body := &ownedReader{Reader: bytes.NewReader(nil)}
	if _, err := c.Put(context.Background(), node, tr, body); err != nil {
		t.Fatal(err)
	}
	if body.closed {
		t.Fatal("client closed caller input")
	}
	data, err := c.Get(context.Background(), node, tr)
	if err != nil || len(data) != 0 {
		t.Fatalf("empty object: %v", err)
	}
	if _, err := c.Put(context.Background(), node, tr, bytes.NewReader([]byte("extra"))); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("nonempty zero-size upload: %v", err)
	}
}

func TestCallerReaderOwnershipAndRejectedTruncatedResponse(t *testing.T) {
	payload := []byte("complete object bytes")
	tr, _, s, _ := fixture(t, payload)
	h := httptest.NewServer(s)
	defer h.Close()
	c := clientFor(t)
	body := &ownedReader{Reader: bytes.NewReader(payload)}
	if _, err := c.Put(context.Background(), Node{tr.NodeID, []string{h.URL}}, tr, body); err != nil {
		t.Fatal(err)
	}
	if body.closed {
		t.Fatal("HTTP transfer closed caller-owned reader")
	}
	truncated := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		meta, _ := encodeHeader(tr.Descriptor)
		w.Header().Set(DescriptorHeader, meta)
		w.Header().Set(NodeHeader, tr.NodeID)
		w.Header().Set(StorageHeader, tr.StorageIncarnation)
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		_, _ = w.Write(payload[:len(payload)-1])
	}))
	defer truncated.Close()
	if got, err := c.Get(context.Background(), Node{tr.NodeID, []string{truncated.URL}}, tr); err == nil || got != nil {
		t.Fatalf("delivered truncated object: %v %v", got, err)
	}
}

type importBackend struct {
	*backend.Local
	unsupported bool
	imports     atomic.Int32
}

func (b *importBackend) ImportFile(ctx context.Context, key string, source *os.File, size int64) error {
	b.imports.Add(1)
	if b.unsupported {
		_, _ = source.Seek(0, io.SeekEnd)
		return backend.ErrNotSupported
	}
	return b.Local.ImportFile(ctx, key, source, size)
}

func TestDurableImportAndUnsupportedFallback(t *testing.T) {
	for _, unsupported := range []bool{false, true} {
		t.Run(strconv.FormatBool(unsupported), func(t *testing.T) {
			payload := []byte("immutable imported inode")
			tr, local, _, stage := fixture(t, payload)
			b := &importBackend{Local: local, unsupported: unsupported}
			s, err := NewServer(ServerConfig{NodeID: tr.NodeID, StorageIncarnation: tr.StorageIncarnation, Backend: b, StagingDir: stage, Authorize: allow})
			if err != nil {
				t.Fatal(err)
			}
			h := httptest.NewServer(s)
			defer h.Close()
			c := clientFor(t)
			node := Node{tr.NodeID, []string{h.URL}}
			if _, err := c.Put(context.Background(), node, tr, bytes.NewReader(payload)); err != nil {
				t.Fatal(err)
			}
			got, err := c.Get(context.Background(), node, tr)
			if err != nil || !bytes.Equal(got, payload) || b.imports.Load() != 1 {
				t.Fatalf("import/fallback: %v", err)
			}
			entries, _ := os.ReadDir(stage)
			if len(entries) != 0 {
				t.Fatal("import retained source staging name")
			}
		})
	}
}

type ownedReader struct {
	io.Reader
	closed bool
}

func (r *ownedReader) Close() error { r.closed = true; return nil }

type countedReader struct {
	reads int
	io.Reader
}

func (r *countedReader) Read(p []byte) (int, error) { r.reads++; return r.Reader.Read(p) }

func TestRejectBeforePublishAndBeforeUnauthorizedBody(t *testing.T) {
	payload := []byte("valid bytes")
	tr, b, s, stage := fixture(t, payload)
	for _, body := range [][]byte{[]byte("wrong bytes"), []byte("short")} {
		r := httptest.NewRequest(http.MethodPut, "/v1/data/"+tr.Descriptor.ObjectID, bytes.NewReader(body))
		r.ContentLength = tr.Descriptor.EncodedSize
		r.Header.Set("Content-Type", "application/octet-stream")
		if err := SetTransfer(r, tr); err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != http.StatusUnprocessableEntity {
			t.Fatalf("status=%d", w.Code)
		}
		if _, err := b.Stat(context.Background(), ObjectKey(tr.Descriptor)); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("published rejected data: %v", err)
		}
	}
	s.cfg.Authorize = func(*http.Request, Operation, Transfer) error { return errors.New("denied") }
	body := &countedReader{Reader: bytes.NewReader(payload)}
	r := httptest.NewRequest(http.MethodPut, "/v1/data/"+tr.Descriptor.ObjectID, body)
	r.ContentLength = int64(len(payload))
	r.Header.Set("Content-Type", "application/octet-stream")
	_ = SetTransfer(r, tr)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	if w.Code != http.StatusForbidden || body.reads != 0 {
		t.Fatalf("unauthorized status=%d body reads=%d", w.Code, body.reads)
	}
	entries, _ := os.ReadDir(stage)
	if len(entries) != 0 {
		t.Fatal("rejected upload leaked temporary file")
	}
}

func TestGetHedgeCancelsLoserAndRetriesCorruptWinner(t *testing.T) {
	payload := bytes.Repeat([]byte("hedge"), 1000)
	tr, _, s, _ := fixture(t, payload)
	good := httptest.NewServer(s)
	defer good.Close()
	c := clientFor(t)
	if _, err := c.Put(context.Background(), Node{tr.NodeID, []string{good.URL}}, tr, bytes.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	canceled := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { close(started); <-r.Context().Done(); close(canceled) }))
	defer slow.Close()
	// Wait for the slow path to enter before permitting the good response.
	fast := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-started; s.ServeHTTP(w, r) }))
	defer fast.Close()
	got, err := c.Get(context.Background(), Node{tr.NodeID, []string{slow.URL, fast.URL}}, tr)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("hedge: %v", err)
	}
	select {
	case <-canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("loser not canceled")
	}
	var alternateCalls atomic.Int32
	alternate := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if alternateCalls.Add(1) == 1 {
			<-r.Context().Done()
			return
		}
		s.ServeHTTP(w, r)
	}))
	defer alternate.Close()
	corrupt := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for alternateCalls.Load() == 0 {
			time.Sleep(time.Millisecond)
		}
		meta, _ := encodeHeader(tr.Descriptor)
		w.Header().Set(DescriptorHeader, meta)
		w.Header().Set(NodeHeader, tr.NodeID)
		w.Header().Set(StorageHeader, tr.StorageIncarnation)
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		_, _ = w.Write(bytes.Repeat([]byte("x"), len(payload)))
	}))
	defer corrupt.Close()
	got, err = c.Get(context.Background(), Node{tr.NodeID, []string{corrupt.URL, alternate.URL}}, tr)
	if err != nil || !bytes.Equal(got, payload) || alternateCalls.Load() != 2 {
		t.Fatalf("corrupt fallback calls=%d err=%v", alternateCalls.Load(), err)
	}
}

func TestCancellationAndSingleWriteEndpoint(t *testing.T) {
	payload := []byte("data")
	tr, _, s, _ := fixture(t, payload)
	good := httptest.NewServer(s)
	defer good.Close()
	var second atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { second.Add(1); http.Error(w, "unexpected", 500) }))
	defer other.Close()
	c := clientFor(t)
	if _, err := c.Put(context.Background(), Node{tr.NodeID, []string{good.URL, other.URL}}, tr, bytes.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	if second.Load() != 0 {
		t.Fatal("PUT raced alternative endpoint")
	}
	started := make(chan struct{})
	blocked := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { close(started); <-r.Context().Done() }))
	defer blocked.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, err := c.Get(ctx, Node{tr.NodeID, []string{blocked.URL}}, tr); done <- err }()
	<-started
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled GET stuck")
	}
	if len(c.slots) != 0 {
		t.Fatal("canceled GET retained slot")
	}
}

func TestForwardRoundTripApprovedNodeOnly(t *testing.T) {
	payload := []byte("forwarded immutable payload")
	tr, _, s, _ := fixture(t, payload)
	data := httptest.NewServer(s)
	defer data.Close()
	f, err := NewForwarder(ForwardConfig{Resolve: func(id string) (Node, error) {
		if id != tr.NodeID {
			return Node{}, errors.New("unknown node")
		}
		return Node{tr.NodeID, []string{data.URL}}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gateway := httptest.NewServer(f)
	defer gateway.Close()
	node := Node{tr.NodeID, []string{gateway.URL + "/nodes/" + tr.NodeID}}
	c := clientFor(t)
	if _, err := c.Put(context.Background(), node, tr, bytes.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	got, err := c.Get(context.Background(), node, tr)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("forward GET: %v", err)
	}
	bad := tr
	bad.NodeID = "unregistered"
	if _, err := c.Get(context.Background(), Node{bad.NodeID, []string{gateway.URL + "/nodes/" + bad.NodeID}}, bad); err == nil {
		t.Fatal("forwarded unregistered node")
	}
}

func BenchmarkClientLocalHTTPGet(b *testing.B) {
	payload := bytes.Repeat([]byte("benchmark transfer"), 1<<15)
	tr, _, s, _ := fixture(b, payload)
	h := httptest.NewServer(s)
	defer h.Close()
	c := clientFor(b)
	node := Node{tr.NodeID, []string{h.URL}}
	if _, err := c.Put(context.Background(), node, tr, bytes.NewReader(payload)); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := c.Get(context.Background(), node, tr); err != nil {
			b.Fatal(err)
		}
	}
}
