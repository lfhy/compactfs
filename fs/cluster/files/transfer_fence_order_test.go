package files

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/core"
)

type orderedUploadResult struct {
	status int
	body   []byte
	err    error
}

// startOrderedUpload sends a signed HTTP request and holds back all but one
// byte. Holding the plan mutex confirms that the server actually admitted the
// transfer before the caller changes the competing ownership state.
func startOrderedUpload(t *testing.T, f *directFixture, p *plan, data []byte) (*io.PipeWriter, <-chan orderedUploadResult) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	r, w := io.Pipe()
	t.Cleanup(func() { _ = r.Close(); _ = w.Close() })
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, f.client.base+"/v1/files/"+p.ID, r)
	if err != nil {
		t.Fatal(err)
	}
	req.ContentLength = int64(len(data))
	if err := cluster.SignRequest(req, p.Credentials, cluster.RequestScope{TargetNodeID: p.NodeID, Operation: p.Operation, Object: p.Object, RequestID: "ordered-http"}); err != nil {
		t.Fatal(err)
	}
	result := make(chan orderedUploadResult, 1)
	go func() {
		resp, err := f.client.http.Do(req)
		if err != nil {
			result <- orderedUploadResult{err: err}
			return
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<10))
		_ = resp.Body.Close()
		result <- orderedUploadResult{status: resp.StatusCode, body: body, err: err}
	}()
	if _, err := w.Write(data[:1]); err != nil {
		t.Fatal(err)
	}
	f.server.mu.Lock()
	active := f.server.plans[p.ID]
	f.server.mu.Unlock()
	if active == nil {
		t.Fatal("upload plan disappeared before admission")
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if !active.mu.TryLock() {
			break
		}
		active.mu.Unlock()
		if time.Now().After(deadline) {
			t.Fatal("HTTP handler did not admit the partial body")
		}
		time.Sleep(time.Millisecond)
	}
	return w, result
}

func finishOrderedUpload(t *testing.T, w *io.PipeWriter, result <-chan orderedUploadResult, data []byte) orderedUploadResult {
	t.Helper()
	if _, err := w.Write(data[1:]); err != nil {
		t.Fatalf("finish request body: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-result:
		if got.err != nil {
			t.Fatalf("HTTP transfer failed: %v", got.err)
		}
		return got
	case <-time.After(10 * time.Second):
		t.Fatal("HTTP transfer did not finish")
		return orderedUploadResult{}
	}
}

func TestHTTPWritePlanRechecksDirectLeaseAfterPartialBody(t *testing.T) {
	for _, activeLease := range []bool{true, false} {
		name := "released-before-body-completes"
		if activeLease {
			name = "active-at-commit"
		}
		t.Run(name, func(t *testing.T) {
			f := newDirectFixture(t, false, "raw")
			ctx := context.Background()
			data, err := f.client.CreateData(ctx, 1, "lease-during-http", 0600)
			if err != nil {
				t.Fatal(err)
			}
			old := []byte("original-before-http-body")
			if _, err := data.WriteAt(ctx, old, 0); err != nil {
				t.Fatal(err)
			}
			peerData, err := f.peer.OpenData(ctx, data.Inode())
			if err != nil {
				t.Fatal(err)
			}
			peer := peerData.(*File)
			payload := []byte("replacement-from-http-put")
			planned, err := data.(*File).call(ctx, "write.plan", request{Size: int64(len(payload)), Hash: chunk.Hash(payload)})
			if err != nil || planned.Plan == nil {
				t.Fatalf("write.plan: plan present=%t err=%v", planned.Plan != nil, err)
			}
			writer, result := startOrderedUpload(t, f, planned.Plan, payload)
			lease, err := peer.call(ctx, "direct.begin", request{Size: int64(len(payload))})
			if err != nil || lease.Direct == nil {
				t.Fatalf("direct.begin during partial body: lease present=%t err=%v", lease.Direct != nil, err)
			}
			abort := func() {
				t.Helper()
				if _, err := peer.call(ctx, "direct.abort", request{Lease: lease.Direct.ID}); err != nil {
					t.Fatalf("direct.abort: %v", err)
				}
			}
			if !activeLease {
				abort()
			}
			got := finishOrderedUpload(t, writer, result, payload)
			if got.status != http.StatusGone {
				t.Fatalf("new direct lease allowed older HTTP commit: status=%d", got.status)
			}
			if activeLease {
				abort()
			}
			read := make([]byte, len(old))
			if n, err := peer.ReadAt(ctx, read, 0); err != nil || n != len(old) || !bytes.Equal(read, old) {
				t.Fatalf("peer readback n=%d err=%v equal=%t", n, err, bytes.Equal(read, old))
			}
		})
	}
}

type orderedBlockingWriteFile struct {
	core.DataFile
	externalFile
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *orderedBlockingWriteFile) WriteAt(ctx context.Context, p []byte, off int64) (int, error) {
	f.once.Do(func() { close(f.entered) })
	select {
	case <-f.release:
		return f.DataFile.WriteAt(ctx, p, off)
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func TestHTTPWriteOwnsFileBeforeCompetingDirectLease(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	ctx := context.Background()
	data, err := f.client.CreateData(ctx, 1, "http-before-lease", 0600)
	if err != nil {
		t.Fatal(err)
	}
	old := []byte("original-before-http-body")
	if _, err := data.WriteAt(ctx, old, 0); err != nil {
		t.Fatal(err)
	}
	peerData, err := f.peer.OpenData(ctx, data.Inode())
	if err != nil {
		t.Fatal(err)
	}
	peer := peerData.(*File)
	payload := []byte("replacement-from-http-put")
	planned, err := data.(*File).call(ctx, "write.plan", request{Size: int64(len(payload)), Hash: chunk.Hash(payload)})
	if err != nil || planned.Plan == nil {
		t.Fatalf("write.plan: plan present=%t err=%v", planned.Plan != nil, err)
	}
	f.server.mu.Lock()
	shared := f.server.files[data.Inode()]
	external, ok := shared.file.(externalFile)
	if !ok {
		f.server.mu.Unlock()
		t.Fatal("direct fixture file does not provide external operations")
	}
	blocked := &orderedBlockingWriteFile{DataFile: shared.file, externalFile: external, entered: make(chan struct{}), release: make(chan struct{})}
	shared.file = blocked
	f.server.mu.Unlock()
	requestStarted := make(chan struct{})
	var admitted sync.Once
	f.server.cfg.BeginPrincipal = func(context.Context, cluster.Principal) (func(), error) {
		admitted.Do(func() { close(requestStarted) })
		return func() {}, nil
	}
	var unblockOnce sync.Once
	unblock := func() { unblockOnce.Do(func() { close(blocked.release) }) }
	defer unblock()

	uploadDone := make(chan error, 1)
	go func() {
		body, err := f.client.transfer(ctx, *planned.Plan, payload)
		if err == nil {
			var ack reply
			err = json.Unmarshal(body, &ack)
			if err == nil {
				err = ack.err()
				if err == nil && ack.N != len(payload) {
					err = io.ErrShortWrite
				}
			}
		}
		uploadDone <- err
	}()
	select {
	case <-blocked.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("HTTP write did not acquire the file lock")
	}
	f.server.mu.Lock()
	beforeBegin := f.server.sessions[f.peer.session].touched
	f.server.mu.Unlock()
	leaseDone := make(chan struct {
		reply reply
		err   error
	}, 1)
	go func() {
		r, err := peer.call(ctx, "direct.begin", request{Size: int64(len(payload))})
		leaseDone <- struct {
			reply reply
			err   error
		}{r, err}
	}()
	select {
	case <-requestStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("direct.begin did not reach server admission")
	}
	// Wait until the real begin has refreshed its peer session at the file
	// gate twice. A single background heartbeat cannot satisfy this bounded
	// observation. Waiting for the already admitted HTTP owner leaves namespace
	// state available, and cannot publish a lease before owning the file gate.
	deadline := time.Now().Add(5 * time.Second)
	advances := 0
	for {
		if f.server.mu.TryLock() {
			touched := f.server.sessions[f.peer.session].touched
			active := len(f.server.leases) != 0
			f.server.mu.Unlock()
			if active {
				t.Fatal("direct lease published before the HTTP write released its file")
			}
			if touched.After(beforeBegin) {
				advances++
				beforeBegin = touched
			}
			if advances >= 2 {
				break
			}
		}
		select {
		case got := <-leaseDone:
			t.Fatalf("direct lease overtook HTTP write: %v", got.err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("direct.begin did not reach the file lock")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case got := <-leaseDone:
		t.Fatalf("direct lease returned while HTTP write held the file: %v", got.err)
	default:
	}
	unblock()
	var acquired reply
	select {
	case got := <-leaseDone:
		if got.err != nil || got.reply.Direct == nil {
			t.Fatalf("direct.begin after HTTP write: lease present=%t err=%v", got.reply.Direct != nil, got.err)
		}
		acquired = got.reply
	case <-time.After(10 * time.Second):
		t.Fatal("direct.begin remained blocked after HTTP write")
	}
	select {
	case err := <-uploadDone:
		if err != nil {
			t.Fatalf("HTTP write admitted before lease failed: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("HTTP acknowledgement did not finish")
	}
	expected, err := f.core.Namespace().Get(data.Inode())
	if err != nil {
		t.Fatal(err)
	}
	if acquired.Direct.Version != core.ExternalVersion(expected) || acquired.Direct.Size != expected.Size {
		t.Fatal("direct snapshot did not include the HTTP write that owned the file first")
	}
	// CreateData's final argument is logical size, so this original fixture
	// starts with an EOF of 0600 (384), not a mode. HTTP overwrites its prefix
	// and preserves the sparse zero tail.
	full := make([]byte, 0600)
	copy(full, payload)
	if expected.Size != int64(len(full)) || acquired.Direct.Index != 0 || len(expected.Chunks) != 1 || expected.Chunks[0].Hash != chunk.Hash(full) || expected.Chunks[0].RawSize != int64(len(full)) || acquired.Direct.Ref.ref() != expected.Chunks[0] {
		t.Fatalf("direct plan preimage size=%d index=%d ref=%+v chunks=%+v", expected.Size, acquired.Direct.Index, acquired.Direct.Ref.ref(), expected.Chunks)
	}
	if _, err := peer.call(ctx, "direct.abort", request{Lease: acquired.Direct.ID}); err != nil {
		t.Fatal(err)
	}
	read := make([]byte, len(payload))
	if n, err := peer.ReadAt(ctx, read, 0); err != nil || n != len(payload) || !bytes.Equal(read, payload) {
		t.Fatalf("peer readback n=%d err=%v equal=%t", n, err, bytes.Equal(read, payload))
	}
	read = make([]byte, len(full))
	if n, err := peer.ReadAt(ctx, read, 0); err != nil || n != len(full) || !bytes.Equal(read, full) {
		t.Fatalf("full HTTP preimage n=%d err=%v equal=%t", n, err, bytes.Equal(read, full))
	}
}
