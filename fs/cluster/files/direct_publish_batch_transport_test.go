package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/option"
)

// This is the complete pre-PublishBatch VolumeInfo shape from 6799340e. It is
// intentionally independent of the new type: unknown optional capability bytes
// remain covered by the authenticated RPC payload before this old decoder runs.
type publishBatchOldVolumeInfo struct {
	NamespaceID         string                 `json:"namespace_id,omitempty"`
	Direct              bool                   `json:"direct,omitempty"`
	PublishCommit       bool                   `json:"publish_commit,omitempty"`
	AtomicAppend        bool                   `json:"atomic_append,omitempty"`
	WriterRenew         bool                   `json:"writer_renew,omitempty"`
	WriterRenewObjects  bool                   `json:"writer_renew_objects,omitempty"`
	Encoder             string                 `json:"encoder,omitempty"`
	Version             int                    `json:"version"`
	VolumeID            string                 `json:"volume_id"`
	Format              fsformat.Volume        `json:"format"`
	DirectoryPageSize   int                    `json:"directory_page_size"`
	HasWriteback        bool                   `json:"has_writeback"`
	MaxIO               int                    `json:"max_io"`
	NodeID              string                 `json:"node_id"`
	MetadataChanges     bool                   `json:"metadata_changes,omitempty"`
	EntryVersioning     bool                   `json:"entry_versioning,omitempty"`
	EntryPathVersioning bool                   `json:"entry_path_versioning,omitempty"`
	HomeEpoch           string                 `json:"home_epoch,omitempty"`
	MinSeq              uint64                 `json:"min_seq,omitempty"`
	Consistency         option.ConsistencyMode `json:"consistency,omitempty"`
}

type publishBatchOldVolumeReply struct {
	Volume *publishBatchOldVolumeInfo `json:"volume,omitempty"`
}

// All helpers here use the real authenticated WebSocket protocol. The existing
// direct fixture's Data backends are Memory and its committer is local: these
// tests establish transport/compatibility behavior, not RF3 power-loss or quorum.
func publishBatchTransportServer(t *testing.T, limit int64, handler cluster.RPCHandler) *httptest.Server {
	t.Helper()
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: "direct", NodeID: "meta", MaxMessageBytes: limit,
		Keys:    map[string]cluster.Identity{"writer": {Principal: "writer", SecretAccessKey: integrationSecret, Roles: []string{"client"}}},
		Handler: handler,
	})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(rpc)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := rpc.Close(ctx); err != nil {
			t.Error(err)
		}
		server.Close()
	})
	return server
}

func publishBatchTransportDial(t *testing.T, endpoint string, limit int64) *cluster.RPCClient {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	c, err := cluster.DialRPC(ctx, endpoint, cluster.RPCClientConfig{
		ClusterID: "direct", NodeID: "meta", AccessKeyID: "writer", SecretAccessKey: integrationSecret,
		MaxMessageBytes: limit,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func publishBatchTransportBody() []byte {
	body := make([]byte, 64<<10)
	_, _ = rand.New(rand.NewSource(48621)).Read(body)
	return body
}

func TestDirectPublishBatchTransportOldVolumeDecoderKeepsScalarLane(t *testing.T) {
	f := newPublishBatchFixture(t, nil, "raw")
	c, calls := newPublishCommitClient(t, f, false, nil)
	c.connectionMu.RLock()
	advertised := c.info.PublishBatch
	rpc, session := c.rpc, c.session
	c.connectionMu.RUnlock()
	if !advertised {
		t.Fatal("fixture did not advertise the new capability")
	}
	var old publishBatchOldVolumeReply
	if err := rpc.Call(t.Context(), "volume", request{Session: session}, &old); err != nil || old.Volume == nil {
		t.Fatalf("old typed decoder could not read authenticated new volume: %+v %v", old, err)
	}
	encoded, err := json.Marshal(old.Volume)
	if err != nil || bytes.Contains(encoded, []byte("publish_batch")) {
		t.Fatalf("old type learned a new optional field: %s %v", encoded, err)
	}
	var oldView VolumeInfo
	if err := json.Unmarshal(encoded, &oldView); err != nil {
		t.Fatal(err)
	}
	if oldView.PublishBatch || oldView.VolumeID != c.VolumeID() || oldView.Format != c.Format() || !oldView.Direct {
		t.Fatal("old decoder lost the existing identity/format or enabled a new capability")
	}
	// Feed only the old decoder's information to the unchanged scalar lane.
	// This is not an independently linked old SDK binary.
	c.connectionMu.Lock()
	c.info = oldView
	c.connectionMu.Unlock()
	file := publishCommitFile(t, c, "old-volume-decoder")
	defer file.Close(context.Background())
	calls.reset()
	body := publishBatchTransportBody()
	if n, err := file.WriteAt(t.Context(), body, 0); err != nil || n != len(body) {
		t.Fatalf("old scalar write: n=%d err=%v", n, err)
	}
	if calls.count("direct.publish_batch") != 0 || calls.count("direct.publish") < 2 || calls.count("direct.commit") != 1 {
		t.Fatalf("old typed view changed its lane: batch=%d scalar=%d mapping=%d", calls.count("direct.publish_batch"), calls.count("direct.publish"), calls.count("direct.commit"))
	}
	publishCommitReadback(t, f, file.Inode(), body)
}

// Forward existing frames, changing only the optional capability literal in a
// server response. The signature is left byte-for-byte intact. Both upgraded
// connections and both forwarding goroutines are explicitly joined.
func publishBatchCapabilityTamperProxy(t *testing.T, upstream string) (string, *atomic.Int64) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	var mu sync.Mutex
	var conns []*websocket.Conn
	var handlers sync.WaitGroup
	tampered := &atomic.Int64{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlers.Add(1)
		defer handlers.Done()
		down, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer down.CloseNow()
		up, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(upstream, "http"), nil)
		if err != nil {
			return
		}
		defer up.CloseNow()
		mu.Lock()
		conns = append(conns, down, up)
		mu.Unlock()
		life, stop := context.WithCancel(ctx)
		defer stop()
		done := make(chan struct{}, 2)
		copyFrames := func(source, target *websocket.Conn, change bool) {
			defer func() { done <- struct{}{} }()
			for {
				kind, frame, err := source.Read(life)
				if err != nil {
					return
				}
				if change && bytes.Contains(frame, []byte(`"publish_batch":true`)) {
					frame = bytes.Replace(frame, []byte(`"publish_batch":true`), []byte(`"publish_batch":false`), 1)
					tampered.Add(1)
				}
				if err := target.Write(life, kind, frame); err != nil {
					return
				}
			}
		}
		go copyFrames(down, up, false)
		go copyFrames(up, down, true)
		<-done
		stop()
		_ = down.CloseNow()
		_ = up.CloseNow()
		<-done
	}))
	t.Cleanup(func() {
		cancel()
		server.Close()
		mu.Lock()
		for _, conn := range conns {
			_ = conn.CloseNow()
		}
		mu.Unlock()
		handlers.Wait()
	})
	return server.URL, tampered
}

func TestDirectPublishBatchTransportUnknownCapabilityStillCoveredByFrameMAC(t *testing.T) {
	format, err := fsformat.New(64 << 10)
	if err != nil {
		t.Fatal(err)
	}
	volume := VolumeInfo{Version: Version, VolumeID: "authenticated-volume", Format: format, MaxIO: DefaultMaxIO, PublishBatch: true}
	upstream := publishBatchTransportServer(t, controlMessageBytes, func(_ context.Context, p cluster.Principal, method string, _ json.RawMessage) (any, error) {
		if p.ID != "writer" || p.AccessKeyID != "writer" || method != "volume" {
			return nil, cluster.Error(cluster.CodePermissionDenied, "unexpected authenticated caller")
		}
		return reply{Volume: &volume}, nil
	})
	// Positive: unknown capability decoding works after the real MAC check.
	clean := publishBatchTransportDial(t, upstream.URL, controlMessageBytes)
	var old publishBatchOldVolumeReply
	if err := clean.Call(t.Context(), "volume", request{Session: "old-decoder"}, &old); err != nil || old.Volume == nil || old.Volume.VolumeID != volume.VolumeID {
		t.Fatalf("unmodified old decoder response: %+v %v", old, err)
	}
	endpoint, tampered := publishBatchCapabilityTamperProxy(t, upstream.URL)
	bad := publishBatchTransportDial(t, endpoint, controlMessageBytes)
	old = publishBatchOldVolumeReply{}
	err = bad.Call(t.Context(), "volume", request{Session: "old-decoder"}, &old)
	var rpcError *cluster.RPCError
	if !errors.As(err, &rpcError) || rpcError.Code != cluster.CodeUnauthenticated || tampered.Load() != 1 || old.Volume != nil {
		t.Fatalf("changed unknown capability bypassed MAC: old=%+v changes=%d err=%v", old, tampered.Load(), err)
	}
}

func TestDirectPublishBatchTransportLowerFrameLimitNeverReplaysPublication(t *testing.T) {
	f := newPublishBatchFixture(t, nil, "raw")
	const limit = 64 << 10 // Less than the 256 KiB publication payload bound.
	calls := &publishCommitCalls{methods: make(map[string]int)}
	var accepted atomic.Int64
	var published []chunk.Ref // Read after this request's terminal response.
	server := publishBatchTransportServer(t, limit, func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		calls.mu.Lock()
		calls.methods[method]++
		calls.mu.Unlock()
		result, err := f.server.handle(ctx, p, method, raw)
		if method != "direct.publish_batch" || err != nil {
			return result, err
		}
		r, ok := result.(reply)
		if !ok || r.Errno != 0 || len(r.Objects) < 2 {
			return nil, fmt.Errorf("publication fixture did not confirm a complete page: %#v", result)
		}
		for _, object := range r.Objects {
			published = append(published, object.Ref.ref())
		}
		accepted.Add(1)
		// The handler has completed placement publication. The existing RPC
		// layer must reject this response's full envelope without replaying it.
		return map[string]any{"objects": r.Objects, "padding": strings.Repeat("x", limit)}, nil
	})
	c, err := Dial(t.Context(), ClientConfig{Server: server.URL, ClusterID: "direct", NodeID: "meta", AccessKeyID: "writer", SecretAccessKey: integrationSecret})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	file := publishCommitFile(t, c, "response-too-large")
	defer file.Close(context.Background())
	body := publishBatchTransportBody()
	_, err = file.WriteAt(t.Context(), body, 0)
	var rpcError *cluster.RPCError
	if !errors.As(err, &rpcError) || rpcError.Code != cluster.CodeResourceExhausted {
		t.Fatalf("real lower-limit response did not fail boundedly: %v", err)
	}
	if accepted.Load() != 1 || calls.count("direct.publish_batch") != 1 || calls.count("direct.publish") != 0 || calls.count("direct.commit") != 0 {
		t.Fatalf("ambiguous terminal response replayed/fell back/mapped: accepted=%d batch=%d scalar=%d mapping=%d", accepted.Load(), calls.count("direct.publish_batch"), calls.count("direct.publish"), calls.count("direct.commit"))
	}
	if entry := publishCommitSnapshot(t, f, file.Inode()); entry.Size != 0 || len(entry.Chunks) != 0 {
		t.Fatalf("response failure published a file mapping: %+v", entry)
	}
	for _, ref := range published {
		key, err := chunk.Key(ref.Hash)
		if err != nil {
			t.Fatal(err)
		}
		canonical, err := f.server.cfg.Store.Lookup(t.Context(), key)
		if err != nil || canonical.Reference() != ref {
			t.Fatalf("test did not leave an actual accepted placement publication: %+v %v", canonical, err)
		}
	}
}

func TestDirectPublishBatchTransportPayloadAndFullFrameLimitsDiffer(t *testing.T) {
	const limit = 1024
	var calls atomic.Int64
	server := publishBatchTransportServer(t, limit, func(_ context.Context, p cluster.Principal, method string, _ json.RawMessage) (any, error) {
		if p.ID != "writer" || p.AccessKeyID != "writer" || method != "direct.publish_batch" {
			return nil, cluster.Error(cluster.CodePermissionDenied, "unexpected authenticated caller")
		}
		calls.Add(1)
		return struct {
			OK bool `json:"ok"`
		}{true}, nil
	})
	c := publishBatchTransportDial(t, server.URL, limit)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	request := func(n int) map[string]string {
		return map[string]string{"session": "bounded-session", "padding": strings.Repeat("x", n)}
	}
	var result struct {
		OK bool `json:"ok"`
	}
	if err := c.Call(ctx, "direct.publish_batch", request(256), &result); err != nil || !result.OK {
		t.Fatalf("small request on real 1 KiB WebSocket: %+v %v", result, err)
	}
	large := request(850)
	payload, err := json.Marshal(large)
	if err != nil || len(payload) >= limit || len(payload) >= 256<<10 {
		t.Fatalf("fixture payload is not below both payload limits: %d %v", len(payload), err)
	}
	before := calls.Load()
	err = c.Call(ctx, "direct.publish_batch", large, &result)
	var rpcError *cluster.RPCError
	if !errors.As(err, &rpcError) || rpcError.Code != cluster.CodeResourceExhausted || calls.Load() != before {
		t.Fatalf("full authenticated frame bypassed preflight or reached handler: payload=%d calls=%d/%d err=%v", len(payload), calls.Load(), before, err)
	}
	// A definite local frame-bound rejection must leave this actual connection
	// usable; the generic RPC layer never weakens its bound to fit a payload cap.
	result.OK = false
	if err := c.Call(ctx, "direct.publish_batch", request(256), &result); err != nil || !result.OK || calls.Load() != before+1 {
		t.Fatalf("bounded rejection damaged or replayed the connection: %+v calls=%d err=%v", result, calls.Load(), err)
	}
}
