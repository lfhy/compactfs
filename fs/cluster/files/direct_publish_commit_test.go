package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

type publishCommitHook func(context.Context, string, json.RawMessage, func() (any, error)) (any, error)

type publishCommitCalls struct {
	mu      sync.Mutex
	methods map[string]int
}

func (c *publishCommitCalls) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.methods = make(map[string]int)
}

func (c *publishCommitCalls) requireDirect(t *testing.T, want map[string]int) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	got := make(map[string]int)
	for method, count := range c.methods {
		if strings.HasPrefix(method, "direct.") {
			got[method] = count
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("direct RPCs=%v, want %v", got, want)
	}
}

func (c *publishCommitCalls) count(method string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.methods[method]
}

// The wrapper preserves the production authenticated WebSocket protocol and
// real server handler, placement DB, core and RF3 HTTP uploads. Only the hook
// can alter a control request/reply or withhold an already committed ACK.
func newPublishCommitClient(t *testing.T, f *directFixture, oldPeer bool, hook publishCommitHook) (*Client, *publishCommitCalls) {
	t.Helper()
	counts := &publishCommitCalls{methods: make(map[string]int)}
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: "direct", NodeID: "meta", Keys: f.server.cfg.Keys,
		MaxMessageBytes: controlMessageBytes,
		Handler: func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
			counts.mu.Lock()
			counts.methods[method]++
			counts.mu.Unlock()
			next := func() (any, error) {
				result, err := f.server.handle(ctx, p, method, raw)
				if method == "volume" && err == nil && oldPeer {
					r := result.(reply)
					v := *r.Volume
					v.PublishCommit = false
					r.Volume = &v
					result = r
				}
				return result, err
			}
			if hook != nil {
				return hook(ctx, method, raw, next)
			}
			return next()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	h := httptest.NewServer(rpc)
	c, err := Dial(t.Context(), ClientConfig{Server: h.URL, ClusterID: "direct", NodeID: "meta", AccessKeyID: "writer", SecretAccessKey: integrationSecret})
	if err != nil {
		h.Close()
		_ = rpc.Close(context.Background())
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = c.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rpc.Close(ctx)
		h.Close()
	})
	return c, counts
}

func publishCommitFile(t *testing.T, c *Client, name string) *File {
	t.Helper()
	file, err := c.CreateData(t.Context(), 1, name, 0)
	if err != nil {
		t.Fatal(err)
	}
	return file.(*File)
}

func publishCommitSnapshot(t *testing.T, f *directFixture, inode uint64) meta.Entry {
	t.Helper()
	local, err := f.core.OpenData(t.Context(), inode)
	if err != nil {
		t.Fatal(err)
	}
	defer local.CloseLocal(context.Background())
	entry, err := local.(externalFile).ExternalSnapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return entry
}

func publishCommitReadback(t *testing.T, f *directFixture, inode uint64, want []byte) {
	t.Helper()
	file, err := f.peer.OpenData(t.Context(), inode)
	if err != nil {
		t.Fatal(err)
	}
	defer file.CloseLocal(context.Background())
	got := make([]byte, len(want))
	if n, err := file.ReadAt(t.Context(), got, 0); err != nil || n != len(want) || !bytes.Equal(got, want) {
		t.Fatalf("readback n=%d err=%v equal=%t", n, err, bytes.Equal(got, want))
	}
}

func preparePublishCommit(t *testing.T, remote *File, body []byte) (directPlan, directObject, []clusterdata.Receipt) {
	t.Helper()
	begin, err := remote.call(t.Context(), "direct.begin", request{Size: int64(len(body))})
	if err != nil || begin.Direct == nil {
		t.Fatalf("begin=%+v err=%v", begin.Direct, err)
	}
	dp := *begin.Direct
	obj, receipts, err := remote.uploadLeaf(t.Context(), &dp, body, chunk.Hash(body), directObject{})
	if err != nil || obj.ID == "" || obj.Existing || len(receipts) != 3 {
		t.Fatalf("upload obj=%+v receipts=%d err=%v", obj, len(receipts), err)
	}
	return dp, obj, receipts
}

func TestDirectWriteSkipsRedundantSyncAfterDurableCommit(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	client, calls := newPublishCommitClient(t, f, false, nil)
	file := publishCommitFile(t, client, "sync-generation")
	body := bytes.Repeat([]byte{'s'}, 64<<10)
	calls.reset()
	if n, err := file.WriteAt(t.Context(), body, 0); err != nil || n != len(body) {
		t.Fatalf("write n=%d err=%v", n, err)
	}
	if err := file.Sync(t.Context(), true); err != nil {
		t.Fatalf("durable sync after direct commit: %v", err)
	}
	if got := calls.count("file.sync"); got != 0 {
		t.Fatalf("direct durable sync issued %d file.sync RPCs, want 0", got)
	}
	if errno := file.Fsync(t.Context()); errno != 0 {
		t.Fatalf("durable fsync after direct commit: %v", errno)
	}
	if got := calls.count("file.fsync"); got != 0 {
		t.Fatalf("direct durable fsync issued %d file.fsync RPCs, want 0", got)
	}
	if err := file.Close(t.Context()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := file.Sync(t.Context(), true); !errors.Is(err, syscall.EBADF) {
		t.Fatalf("sync on closed durable handle = %v, want EBADF", err)
	}
	if errno := file.Fsync(t.Context()); errno != syscall.EBADF {
		t.Fatalf("fsync on closed durable handle = %v, want EBADF", errno)
	}

	file = publishCommitFile(t, client, "sync-generation-metadata")
	calls.reset()
	if n, err := file.WriteAt(t.Context(), body, 0); err != nil || n != len(body) {
		t.Fatalf("metadata test write n=%d err=%v", n, err)
	}
	mode := uint32(0o640)
	if _, err := file.SetAttr(t.Context(), core.AttrUpdate{Mode: &mode}); err != nil {
		t.Fatalf("setattr: %v", err)
	}
	if err := file.Sync(t.Context(), true); err != nil {
		t.Fatalf("sync after metadata mutation: %v", err)
	}
	if got := calls.count("file.sync"); got != 1 {
		t.Fatalf("sync after metadata mutation issued %d file.sync RPCs, want 1", got)
	}
}

func TestDirectWriteInvalidatesDurableSyncAfterTruncate(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	client, calls := newPublishCommitClient(t, f, false, nil)
	file := publishCommitFile(t, client, "sync-generation-truncate")
	body := bytes.Repeat([]byte{'t'}, 64<<10)
	if n, err := file.WriteAt(t.Context(), body, 0); err != nil || n != len(body) {
		t.Fatalf("write n=%d err=%v", n, err)
	}
	calls.reset()
	if err := file.Truncate(t.Context(), 1); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	if err := file.Sync(t.Context(), true); err != nil {
		t.Fatalf("sync after truncate: %v", err)
	}
	if got := calls.count("file.truncate"); got != 1 {
		t.Fatalf("truncate issued %d file.truncate RPCs, want 1", got)
	}
	if got := calls.count("file.sync"); got != 1 {
		t.Fatalf("sync after truncate issued %d file.sync RPCs, want 1", got)
	}
	if errno := file.Fsync(t.Context()); errno != 0 {
		t.Fatalf("fsync after truncate sync: %v", errno)
	}
	if got := calls.count("file.fsync"); got != 1 {
		t.Fatalf("fsync after truncate issued %d file.fsync RPCs, want 1", got)
	}
}

func TestDirectPublishCommitRawMissAndExistingPeerCompatibility(t *testing.T) {
	for _, oldPeer := range []bool{false, true} {
		name := "new-peer"
		if oldPeer {
			name = "old-peer"
		}
		t.Run(name, func(t *testing.T) {
			f := newDirectFixture(t, false, "raw")
			client, calls := newPublishCommitClient(t, f, oldPeer, nil)
			if client.info.PublishCommit == oldPeer {
				t.Fatalf("negotiated publish_commit=%t oldPeer=%t", client.info.PublishCommit, oldPeer)
			}
			file := publishCommitFile(t, client, "raw-counts")
			body := bytes.Repeat([]byte{'p'}, 64<<10)
			calls.reset()
			if n, err := file.WriteAt(t.Context(), body, 0); err != nil || n != len(body) {
				t.Fatalf("write n=%d err=%v", n, err)
			}
			want := map[string]int{"direct.begin": 1, "direct.prepare": 1, "direct.publish_commit": 1}
			if oldPeer {
				want = map[string]int{"direct.begin": 1, "direct.prepare": 1, "direct.publish": 1, "direct.commit": 1}
			}
			calls.requireDirect(t, want)
			publishCommitReadback(t, f, file.Inode(), body)
			calls.reset()
			before := f.calls.Load()
			if n, err := file.WriteAt(t.Context(), body, 0); err != nil || n != len(body) {
				t.Fatalf("existing write n=%d err=%v", n, err)
			}
			calls.requireDirect(t, map[string]int{"direct.begin": 1, "direct.prepare": 1, "direct.commit": 1})
			if got := f.calls.Load() - before; got != 0 {
				t.Fatalf("existing content issued %d Data requests", got)
			}
		})
	}
}

func TestDirectPublishCommitKeepsNonRawCDCAndAppendLanes(t *testing.T) {
	for _, test := range []struct {
		name, encoder string
		cdc, append   bool
	}{
		{"gzip", "gzip", false, false},
		{"cdc", "raw", true, false},
		{"append", "raw", false, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newDirectFixture(t, test.cdc, test.encoder)
			client, calls := newPublishCommitClient(t, f, false, nil)
			file := publishCommitFile(t, client, "old-lane")
			before := publishCommitSnapshot(t, f, file.Inode())
			body := bytes.Repeat([]byte("old lane"), 1024)
			calls.reset()
			if test.append {
				if off, n, err := file.Append(t.Context(), body); err != nil || off != before.Size || n != len(body) {
					t.Fatalf("append offset=%d n=%d err=%v", off, n, err)
				}
			} else if n, err := file.WriteAt(t.Context(), body, 0); err != nil || n != len(body) {
				t.Fatalf("write n=%d err=%v", n, err)
			}
			calls.mu.Lock()
			combined, publish, commit := calls.methods["direct.publish_commit"], calls.methods["direct.publish"], calls.methods["direct.commit"]
			calls.mu.Unlock()
			if combined != 0 || publish < 1 || commit != 1 {
				t.Fatalf("old lane combined=%d publish=%d commit=%d", combined, publish, commit)
			}
			publishCommitReadback(t, f, file.Inode(), body)
		})
	}
}

func TestDirectPublishCommitRejectsBadReceiptsAndCallerReferences(t *testing.T) {
	for _, test := range []struct {
		name string
		edit func(*request)
		want error
	}{
		{"bad signature", func(q *request) { q.Receipts[0].Signature = "bad" }, syscall.EACCES},
		{"missing replica", func(q *request) { q.Receipts = q.Receipts[:2] }, syscall.EINVAL},
		{"caller reference", func(q *request) {
			q.Reference = toWire(chunk.Ref{Hash: strings.Repeat("a", 32), RawSize: 1, StoredSize: 1, Codec: "raw"})
		}, syscall.EINVAL},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newDirectFixture(t, false, "raw")
			client, _ := newPublishCommitClient(t, f, false, nil)
			file := publishCommitFile(t, client, "reject-before-publication")
			before := publishCommitSnapshot(t, f, file.Inode())
			body := []byte("strict RF3 receipt and server canonical reference")
			dp, obj, receipts := preparePublishCommit(t, file, body)
			q := request{Lease: dp.ID, ObjectID: obj.ID, Receipts: append([]clusterdata.Receipt(nil), receipts...)}
			test.edit(&q)
			if _, err := file.call(t.Context(), "direct.publish_commit", q); !errors.Is(err, test.want) {
				t.Fatalf("reject error=%v, want %v", err, test.want)
			}
			if _, err := f.server.cfg.Store.ResolveChunkReference(t.Context(), chunk.Hash(body), int64(len(body))); !errors.Is(err, backend.ErrNotFound) {
				t.Fatalf("invalid request published placement: %v", err)
			}
			entry := publishCommitSnapshot(t, f, file.Inode())
			if core.ExternalVersion(entry) != core.ExternalVersion(before) {
				t.Fatalf("invalid request changed inode: before=%+v after=%+v", before, entry)
			}
			ack, err := file.call(t.Context(), "direct.publish_commit", request{Lease: dp.ID, ObjectID: obj.ID, Receipts: receipts})
			if err != nil || ack.Object == nil {
				t.Fatalf("explicit corrected request ack=%+v err=%v", ack.Object, err)
			}
			publishCommitReadback(t, f, file.Inode(), body)
		})
	}
}

func TestDirectPublishCommitDoesNotFallbackAfterRejection(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	client, calls := newPublishCommitClient(t, f, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		if method == "direct.publish_commit" {
			return failure(syscall.ENOSYS), nil
		}
		return next()
	})
	file := publishCommitFile(t, client, "no-fallback")
	calls.reset()
	if n, err := file.WriteAt(t.Context(), []byte("never silently replay a mutation"), 0); !errors.Is(err, syscall.ENOSYS) || n != 0 {
		t.Fatalf("rejected write n=%d err=%v", n, err)
	}
	calls.requireDirect(t, map[string]int{"direct.begin": 1, "direct.prepare": 1, "direct.publish_commit": 1, "direct.abort": 1})
}

func TestDirectPublishCommitCanonicalWinnerIsCommitted(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	body := bytes.Repeat([]byte("canonical compressed winner"), 512)
	winner := make(chan chunk.Ref, 1)
	client, _ := newPublishCommitClient(t, f, false, func(ctx context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		if method == "direct.publish_commit" {
			encoder, err := chunk.CPUCodec("gzip")
			if err != nil {
				return nil, err
			}
			store := &chunk.Store{Backend: f.server.cfg.Store, Codec: encoder}
			ref, err := store.Put(ctx, body)
			if err != nil {
				return nil, err
			}
			winner <- ref
		}
		return next()
	})
	file := publishCommitFile(t, client, "canonical-winner")
	if n, err := file.WriteAt(t.Context(), body, 0); err != nil || n != len(body) {
		t.Fatalf("write n=%d err=%v", n, err)
	}
	var ref chunk.Ref
	select {
	case ref = <-winner:
	case <-time.After(3 * time.Second):
		t.Fatal("combined publication was never called")
	}
	entry := publishCommitSnapshot(t, f, file.Inode())
	if len(entry.Chunks) != 1 || entry.Chunks[0] != ref || ref.Codec != "gzip" || ref.DataVolumeID == "" {
		t.Fatalf("canonical mapping=%+v winner=%+v", entry.Chunks, ref)
	}
	publishCommitReadback(t, f, file.Inode(), body)
}

func TestDirectPublishCommitLostACKNeverReplays(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	committed := make(chan struct{})
	client, calls := newPublishCommitClient(t, f, false, func(ctx context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		result, err := next()
		if method == "direct.publish_commit" && err == nil && result.(reply).Errno == 0 {
			close(committed)
			<-ctx.Done() // Production already committed; only the ACK is lost.
		}
		return result, err
	})
	file := publishCommitFile(t, client, "lost-ack")
	body := []byte("this write committed before its response was lost")
	calls.reset()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := file.WriteAt(ctx, body, 0); done <- err }()
	select {
	case <-committed:
	case <-ctx.Done():
		t.Fatal("write did not commit before ACK loss")
	}
	client.connectionMu.RLock()
	rpc := client.rpc
	client.connectionMu.RUnlock()
	_ = rpc.Close()
	if err := <-done; err == nil {
		t.Fatal("lost response was reported as confirmed success")
	}
	if client.connectionGeneration() != 1 {
		t.Fatal("mutation loss triggered reconnect")
	}
	if _, err := client.GetAttr(t.Context(), file.Inode()); err != nil {
		t.Fatal(err)
	}
	calls.requireDirect(t, map[string]int{"direct.begin": 1, "direct.prepare": 1, "direct.publish_commit": 1})
	publishCommitReadback(t, f, file.Inode(), body)
}

func TestDirectPublishCommitCancellationAfterPublication(t *testing.T) {
	strict := newPublishCommitAdmissionFixture(t)
	f := strict.files
	file := publishCommitFile(t, f.client, "canceled-after-publication")
	body := []byte("cancellation preserves publication and rejects metadata")
	dp, obj, receipts := preparePublishCommit(t, file, body)
	before := publishCommitSnapshot(t, f, file.Inode())
	beforeNamespace := strict.authority.Status().DomainApplied["namespace"]
	entered := make(chan struct{})
	observedCancel := make(chan bool, 1)
	strict.afterNextPublish(func(call context.Context) error {
		close(entered)
		select {
		case <-call.Done():
			observedCancel <- true
			return nil
		case <-time.After(3 * time.Second):
			observedCancel <- false
			return errors.New("control cancellation did not reach publication owner")
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := file.call(ctx, "direct.publish_commit", request{Lease: dp.ID, ObjectID: obj.ID, Receipts: receipts})
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("post-publication cancellation boundary not reached")
	}
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("canceled commit was acknowledged")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("canceled commit did not return")
	}
	if !<-observedCancel {
		t.Fatal("RPC owner did not observe request cancellation")
	}
	// The transport can return before server cleanup. Taking the server lock
	// waits for its admitted call. An indeterminate Publish may not have marked
	// the object published in RAM, but cannot silently discard its owning lease.
	f.server.mu.Lock()
	l := f.server.leases[dp.ID]
	retained := l != nil && l.objects[obj.ID] != nil
	f.server.mu.Unlock()
	if !retained {
		t.Fatal("cancellation discarded the publication owner")
	}
	entry, err := strict.namespace.Get(file.Inode())
	if err != nil || core.ExternalVersion(entry) != core.ExternalVersion(before) || strict.authority.Status().DomainApplied["namespace"] != beforeNamespace {
		t.Fatalf("canceled commit changed namespace: size=%d err=%v", entry.Size, err)
	}
	if _, err := f.server.cfg.Store.ResolveChunkReference(t.Context(), chunk.Hash(body), int64(len(body))); err != nil {
		t.Fatalf("cancellation removed committed placement: %v", err)
	}
	if _, err := file.call(t.Context(), "direct.abort", request{Lease: dp.ID}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.server.cfg.Store.ResolveChunkReference(t.Context(), chunk.Hash(body), int64(len(body))); err != nil {
		t.Fatalf("explicit abort removed committed placement: %v", err)
	}
}

func TestDirectPublishCommitReadOnlyAndQuiesceGates(t *testing.T) {
	f := newDirectFixtureConfigured(t, false, func(cfg *ServerConfig) {
		cfg.Keys["reader"] = cluster.Identity{Principal: "reader", SecretAccessKey: integrationSecret, Roles: []string{"reader"}}
	}, "raw")
	client, _ := newPublishCommitClient(t, f, false, nil)
	file := publishCommitFile(t, client, "guarded-publication")
	body := []byte("publication remains a writer mutation under quiesce")
	dp, obj, receipts := preparePublishCommit(t, file, body)
	q := request{Handle: file.id, Lease: dp.ID, ObjectID: obj.ID, Receipts: receipts}
	reader, err := Dial(t.Context(), ClientConfig{Server: client.config.Server, ClusterID: "direct", NodeID: "meta", AccessKeyID: "reader", SecretAccessKey: integrationSecret})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if _, err := reader.call(t.Context(), "direct.publish_commit", q); !errors.Is(err, syscall.EACCES) {
		t.Fatalf("reader publication error=%v", err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	resume := func() { releaseOnce.Do(func() { close(release) }) }
	defer resume()
	barrierDone := make(chan error, 1)
	go func() {
		barrierDone <- f.server.Quiesce(t.Context(), func() error {
			close(entered)
			<-release
			return nil
		})
	}()
	select {
	case <-entered:
	case err := <-barrierDone:
		t.Fatalf("quiesce failed before capture: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("quiesce did not enter capture")
	}
	if _, err := file.call(t.Context(), "direct.publish_commit", q); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("quiescing publication error=%v", err)
	}
	if _, err := f.server.cfg.Store.ResolveChunkReference(t.Context(), chunk.Hash(body), int64(len(body))); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("denied publication changed placement: %v", err)
	}
	resume()
	if err := <-barrierDone; err != nil {
		t.Fatal(err)
	}
	if _, err := file.call(t.Context(), "direct.publish_commit", q); err != nil {
		t.Fatal(err)
	}
	publishCommitReadback(t, f, file.Inode(), body)
}

func TestDirectPublishCommitCapabilityCannotChangeOnReconnect(t *testing.T) {
	for _, initial := range []bool{false, true} {
		f := newReconnectFixture(t, func(v *VolumeInfo, _ *ClientConfig) { v.PublishCommit = initial })
		v := *f.volume.Load()
		v.PublishCommit = !initial
		f.volume.Store(&v)
		f.disconnect()
		if _, err := f.client.GetAttr(t.Context(), 1); !errors.Is(err, syscall.ESTALE) {
			t.Fatalf("capability %t->%t accepted: %v", initial, !initial, err)
		}
		if f.client.connectionGeneration() != 1 || f.client.info.PublishCommit != initial {
			t.Fatal("incompatible reconnect changed accepted connection")
		}
	}
}
