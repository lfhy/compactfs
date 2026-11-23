package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

func requirePermissionDenied(t *testing.T, err error) {
	t.Helper()
	var rpcErr *cluster.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodePermissionDenied {
		t.Fatalf("expected permission denied, got %v", err)
	}
}

func TestControlExtensionRPCsRouteToOwningHandler(t *testing.T) {
	var got string
	server := &Server{cfg: ServerConfig{Other: func(_ context.Context, _ cluster.Principal, method string, _ json.RawMessage) (any, error) {
		got = method
		return "ok", nil
	}}}
	for _, method := range []string{"node.register", "authority.prepare", "backup.create", "writerlease.revoke"} {
		got = ""
		value, err := server.handle(context.Background(), cluster.Principal{Roles: []string{"client"}}, method, nil)
		if err != nil || value != "ok" || got != method {
			t.Fatalf("route %s: value=%v error=%v", method, value, err)
		}
	}
}

func TestServerGateWaitDoesNotHoldStateMutex(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	entered := make(chan struct{})
	release := make(chan struct{})
	f.server.cfg.Gate = func(ctx context.Context) error {
		close(entered)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	body, err := json.Marshal(request{Session: "gate-wait"})
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := f.server.handle(context.Background(), cluster.Principal{ID: "writer", Roles: []string{"client"}}, "heartbeat", body)
		result <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("gate was not entered")
	}
	couldLock := f.server.mu.TryLock()
	if couldLock {
		f.server.mu.Unlock()
	}
	close(release)
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("gated request: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("gated request did not finish")
	}
	if !couldLock {
		t.Fatal("authority gate held the namespace state mutex")
	}
}

func TestStateReadsDoNotSerializeBehindDirectoryRead(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := f.dial("writer", nil)
	ctx := context.Background()
	if _, err := writer.Create(ctx, 1, "concurrent-lookup", meta.KindFile, 0o600, 0, 0); err != nil {
		t.Fatal(err)
	}
	blocked := &blockingDirectoryAccess{
		Access:  f.server.cfg.FileSystem,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	f.server.cfg.FileSystem = blocked

	type result struct {
		err error
	}
	readdirDone := make(chan result, 1)
	go func() {
		_, err := writer.ReadDirectory(ctx, 1, "", 16)
		readdirDone <- result{err: err}
	}()
	select {
	case <-blocked.entered:
	case <-time.After(5 * time.Second):
		close(blocked.release)
		t.Fatal("readdir did not enter the namespace")
	}

	lookupDone := make(chan result, 1)
	go func() {
		_, err := writer.Lookup(ctx, 1, "concurrent-lookup")
		lookupDone <- result{err: err}
	}()
	select {
	case got := <-lookupDone:
		if got.err != nil {
			close(blocked.release)
			t.Fatalf("concurrent lookup: %v", got.err)
		}
	case <-time.After(2 * time.Second):
		close(blocked.release)
		select {
		case <-readdirDone:
		case <-time.After(5 * time.Second):
		}
		t.Fatal("lookup serialized behind a blocked directory read")
	}
	close(blocked.release)
	select {
	case got := <-readdirDone:
		if got.err != nil {
			t.Fatalf("readdir: %v", got.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("readdir did not finish after release")
	}
}

type blockingDirectoryAccess struct {
	core.Access
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (a *blockingDirectoryAccess) ReadDirectory(ctx context.Context, parent uint64, cursor string, limit int) ([]meta.Entry, error) {
	a.once.Do(func() { close(a.entered) })
	select {
	case <-a.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return a.Access.ReadDirectory(ctx, parent, cursor, limit)
}

func TestReaderIdentityAndHandleSessionIsolation(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer, peer, reader := f.dial("writer", nil), f.dial("writer", nil), f.dial("reader", nil)
	ctx := context.Background()
	file, err := writer.CreateData(ctx, 1, "restricted", 0)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("a reader can observe but cannot mutate")
	if _, err := file.WriteAt(ctx, data, 0); err != nil {
		t.Fatal(err)
	}
	readFile, err := reader.OpenData(ctx, file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(data))
	if _, err := readFile.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("reader read: %v", err)
	}
	_, err = reader.Create(ctx, 1, "forbidden", meta.KindFile, 0o600, 0, 0)
	requirePermissionDenied(t, err)
	_, err = readFile.WriteAt(ctx, []byte("bad"), 0)
	requirePermissionDenied(t, err)
	requirePermissionDenied(t, readFile.Truncate(ctx, 1))
	requirePermissionDenied(t, readFile.Discard(ctx, 0, 1))
	requirePermissionDenied(t, reader.Remove(ctx, file.Inode()))
	requirePermissionDenied(t, reader.Rename(ctx, file.Inode(), 1, "stolen"))
	// Even the same offline principal cannot reuse a different session's handle.
	_, err = peer.call(ctx, "file.stat", request{Handle: file.(*File).id})
	if !errors.Is(err, syscall.EBADF) {
		t.Fatalf("foreign session handle accepted: %v", err)
	}
	if err := readFile.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

type alteredTransport struct {
	base http.RoundTripper
	mode atomic.Int32
}

func (t *alteredTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	mode := t.mode.Load()
	if strings.HasPrefix(req.URL.Path, "/v1/files/") && req.Method == http.MethodPut && mode == 3 {
		body, err := io.ReadAll(req.Body)
		_ = req.Body.Close()
		if err != nil {
			return nil, err
		}
		body[0] ^= 0xff
		clone := req.Clone(req.Context())
		clone.Body = io.NopCloser(bytes.NewReader(body))
		req = clone
	}
	resp, err := t.base.RoundTrip(req)
	if err != nil || !strings.HasPrefix(req.URL.Path, "/v1/files/") || req.Method != http.MethodGet || mode == 0 {
		return resp, err
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return nil, err
	}
	switch mode {
	case 1:
		body[0] ^= 0xff
	case 2:
		body = body[:len(body)-1]
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	return resp, nil
}

func TestTransferIntegrityDoesNotDeliverOrPublishCorruptBytes(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	transport := &alteredTransport{base: http.DefaultTransport.(*http.Transport).Clone()}
	c := f.dial("writer", &http.Client{Transport: transport})
	ctx := context.Background()
	file, err := c.CreateData(ctx, 1, "integrity", 0)
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte("checksummed content"), 4096)
	if _, err := file.WriteAt(ctx, want, 0); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []int32{1, 2} {
		transport.mode.Store(mode)
		got := bytes.Repeat([]byte{0xaa}, len(want))
		before := bytes.Clone(got)
		if n, err := file.ReadAt(ctx, got, 0); err == nil || n != 0 || !bytes.Equal(got, before) {
			t.Fatalf("corrupted read mode=%d: n=%d err=%v delivered=%t", mode, n, err, !bytes.Equal(got, before))
		}
	}
	transport.mode.Store(3)
	if n, err := file.WriteAt(ctx, bytes.Repeat([]byte("X"), len(want)), 0); err == nil || n != 0 {
		t.Fatalf("corrupted write: n=%d err=%v", n, err)
	}
	transport.mode.Store(0)
	got := make([]byte, len(want))
	if _, err := file.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("failed write changed committed content: %v", err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestCanceledPartialUploadPreservesDataAndSessionCloseReleasesPlans(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	c := f.dial("writer", nil)
	ctx := context.Background()
	file, err := c.CreateData(ctx, 1, "cancel", 0)
	if err != nil {
		t.Fatal(err)
	}
	want := []byte("keep the complete original")
	if _, err := file.WriteAt(ctx, want, 0); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("overwrite"), 8192)
	planReply, err := file.(*File).call(ctx, "write.plan", request{Size: int64(len(payload)), Hash: chunk.Hash(payload)})
	if err != nil {
		t.Fatal(err)
	}
	pipeReader, pipeWriter := io.Pipe()
	uploadCtx, cancel := context.WithCancel(ctx)
	req, err := http.NewRequestWithContext(uploadCtx, http.MethodPut, f.http.URL+"/v1/files/"+planReply.Plan.ID, pipeReader)
	if err != nil {
		t.Fatal(err)
	}
	req.ContentLength = int64(len(payload))
	p := planReply.Plan
	if err := cluster.SignRequest(req, p.Credentials, cluster.RequestScope{TargetNodeID: p.NodeID, Operation: p.Operation, Object: p.Object, RequestID: "cancel-partial"}); err != nil {
		t.Fatal(err)
	}
	finished := make(chan error, 1)
	go func() {
		resp, err := c.http.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		finished <- err
	}()
	if _, err := pipeWriter.Write(payload[:4096]); err != nil {
		t.Fatal(err)
	}
	cancel()
	_ = pipeWriter.CloseWithError(context.Canceled)
	select {
	case err := <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel upload: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("canceled HTTP upload hung")
	}
	got := make([]byte, len(want))
	if _, err := file.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("partial upload changed content: %v", err)
	}
	// Leave a read snapshot and open handle for explicit session cleanup.
	if _, err := file.(*File).call(ctx, "read.plan", request{Size: int64(len(want))}); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	f.server.mu.Lock()
	handles, plans, sessions := len(f.server.handles), len(f.server.plans), len(f.server.sessions)
	f.server.mu.Unlock()
	if handles != 0 || plans != 0 || sessions != 0 {
		t.Fatalf("session retained resources: handles=%d plans=%d sessions=%d", handles, plans, sessions)
	}
	peer := f.dial("writer", nil)
	reopened, err := peer.OpenData(ctx, file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reopened.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("close session lost data: %v", err)
	}
	if err := reopened.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestReleaseThenReopenKeepsPendingTail(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprint(staged), func(t *testing.T) {
			f := newIntegrationFixture(t, t.TempDir(), staged, 64<<10)
			c := f.dial("writer", nil)
			ctx := context.Background()
			file, err := c.CreateData(ctx, 1, "released", 0)
			if err != nil {
				t.Fatal(err)
			}
			want := []byte("tail queued before FUSE release")
			if _, err := file.WriteAt(ctx, want, 8192); err != nil {
				t.Fatal(err)
			}
			if status := file.Release(ctx); status != 0 {
				t.Fatal(status)
			}
			peer := f.dial("writer", nil)
			reopened, err := peer.OpenData(ctx, file.Inode())
			if err != nil {
				t.Fatal(err)
			}
			got := make([]byte, 8192+len(want))
			if _, err := reopened.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got[:8192], make([]byte, 8192)) || !bytes.Equal(got[8192:], want) {
				t.Fatalf("release lost sparse tail: %v", err)
			}
			if err := reopened.Close(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestTransferRejectsBadSignatureAndExpiredPlan(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	c := f.dial("writer", nil)
	ctx := context.Background()
	file, err := c.CreateData(ctx, 1, "credentials", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(ctx, []byte("protected read"), 0); err != nil {
		t.Fatal(err)
	}
	signedRead := func() (*http.Request, *plan) {
		t.Helper()
		r, err := file.(*File).call(ctx, "read.plan", request{Size: 14})
		if err != nil {
			t.Fatal(err)
		}
		p := r.Plan
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, f.http.URL+"/v1/files/"+p.ID, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := cluster.SignRequest(req, p.Credentials, cluster.RequestScope{TargetNodeID: p.NodeID, Operation: p.Operation, Object: p.Object, RequestID: "guarded-read"}); err != nil {
			t.Fatal(err)
		}
		return req, p
	}
	bad, _ := signedRead()
	bad.Header.Set(cluster.HeaderSignature, strings.Repeat("0", 64))
	resp, err := c.http.Do(bad)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("bad signature status=%d", resp.StatusCode)
	}
	f.server.mu.Lock()
	f.server.cfg.PlanTTL = 30 * time.Millisecond
	f.server.mu.Unlock()
	expired, p := signedRead()
	time.Sleep(time.Until(p.Expires.Add(5 * time.Millisecond)))
	resp, err = c.http.Do(expired)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expired plan status=%d", resp.StatusCode)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
