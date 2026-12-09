package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

func newWholeFileServer(t testing.TB, f *directFixture, oldPeer bool, hook publishCommitHook) (*httptest.Server, *cluster.RPCServer, *publishCommitCalls) {
	t.Helper()
	counts := &publishCommitCalls{methods: make(map[string]int)}
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: "direct", NodeID: "meta", Keys: f.server.cfg.Keys, MaxMessageBytes: controlMessageBytes,
		Handler: func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
			counts.mu.Lock()
			counts.methods[method]++
			counts.mu.Unlock()
			next := func() (any, error) {
				result, err := f.server.handle(ctx, p, method, raw)
				if method == "volume" && err == nil && oldPeer {
					r := result.(reply)
					v := *r.Volume
					v.WholeFileClose = false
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
	return h, rpc, counts
}

func newWholeFileClient(t testing.TB, f *directFixture, oldPeer bool, hook publishCommitHook) (*Client, *publishCommitCalls) {
	t.Helper()
	h, rpc, counts := newWholeFileServer(t, f, oldPeer, hook)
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

func TestCreateDataWriteCloseThreeVotersTwoRanges(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	receiptCount := make(chan int, 1)
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, raw json.RawMessage, next func() (any, error)) (any, error) {
		if method == "direct.publish_commit_close" {
			var q request
			if err := json.Unmarshal(raw, &q); err != nil {
				return nil, err
			}
			receiptCount <- len(q.Receipts)
		}
		return next()
	})
	if !client.HasWholeFileClose() {
		t.Fatal("whole-file capability not negotiated")
	}
	body := bytes.Repeat([]byte("whole-file-range"), 4096)
	calls.reset()
	puts := f.dataPuts.Load()
	result, err := client.CreateDataWriteClose(f.ctx, 1, "whole-file", body)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined || !result.Closed || result.File == nil || result.Object == nil || result.File.Inode() == 0 || result.Entry.Inode != result.File.Inode() {
		t.Fatalf("whole-file result=%+v", result)
	}
	want := map[string]int{"direct.create_data_with_lease_begin_prepare": 1, "direct.publish_commit_close": 1}
	got := make(map[string]int)
	calls.mu.Lock()
	for method, count := range calls.methods {
		if method == "direct.create_data_with_lease_begin_prepare" || method == "create_data_with_lease" || method == "direct.begin_prepare" || method == "direct.publish_commit_close" || method == "direct.publish_commit" || method == "file.sync" || method == "file.close" || method == "create_data" || method == "direct.begin" {
			got[method] = count
		}
	}
	calls.mu.Unlock()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("whole-file RPCs=%v want=%v", got, want)
	}
	if receipts := <-receiptCount; receipts != 3 {
		t.Fatalf("final RF3 receipts=%d", receipts)
	}
	if got := f.dataPuts.Load() - puts; got != 3 {
		t.Fatalf("whole-file Data PUTs=%d want 3", got)
	}
	groups := f.groupSnapshot()
	if len(groups) != 2 || groups[0].raftTx != 2 || groups[1].raftTx != 2 || len(groups[0].payloads) != 2 || len(groups[1].payloads) != 2 {
		t.Fatalf("whole-file ranges=%+v", groups)
	}
	entry, err := f.namespace.LookupAttr(1, "whole-file")
	if err != nil || entry.Inode != result.File.Inode() || entry.Size != int64(len(body)) {
		t.Fatalf("namespace entry=%+v err=%v", entry, err)
	}
	publishCommitReadback(t, f.files, result.File.Inode(), body)
	if err := f.wait(func() bool { return len(f.files.server.cleanupSlots) == 0 }); err != nil {
		t.Fatal(err)
	}
}

func TestCreatePrepareIsMutation(t *testing.T) {
	const method = "direct.create_data_with_lease_begin_prepare"
	if !mutation(method) || replayableQuery(method) {
		t.Fatalf("fused create/prepare classification mutation=%t replayable=%t", mutation(method), replayableQuery(method))
	}
}

func TestCreateDataWriteCloseFusedPreMutationFallbackUsesOldPath(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		if method == "direct.create_data_with_lease_begin_prepare" {
			return reply{CreateLeaseStatus: createLeaseFallback}, nil
		}
		return next()
	})
	body := []byte("fused create fallback keeps the two old requests")
	result, err := client.CreateDataWriteClose(f.ctx, 1, "fused-fallback", body)
	if err != nil || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined || !result.Closed {
		t.Fatalf("fused fallback result=%+v err=%v", result, err)
	}
	if calls.count("direct.create_data_with_lease_begin_prepare") != 1 || calls.count("create_data_with_lease") != 1 || calls.count("direct.begin_prepare") != 1 {
		t.Fatalf("fused fallback RPCs fused=%d create=%d prepare=%d", calls.count("direct.create_data_with_lease_begin_prepare"), calls.count("create_data_with_lease"), calls.count("direct.begin_prepare"))
	}
	publishCommitReadback(t, f.files, result.File.Inode(), body)
}

func TestCreateDataWriteCloseFusedBusyReusesCreatedHandle(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, func(ctx context.Context, method string, raw json.RawMessage, next func() (any, error)) (any, error) {
		if method != "direct.create_data_with_lease_begin_prepare" {
			return next()
		}
		result, err := f.files.server.handle(ctx, cluster.Principal{ID: "writer", Roles: []string{"client"}}, "create_data_with_lease", raw)
		if err != nil {
			return nil, err
		}
		created := result.(reply)
		if created.Errno != 0 || created.Handle == "" || created.Direct == nil {
			return created, nil
		}
		return reply{Handle: created.Handle, Entry: created.Entry, Direct: created.Direct, CreateDirect: created.Direct, BeginPrepareStatus: beginPrepareBusy}, nil
	})
	body := []byte("fused busy reuses its durable create handle")
	result, err := client.CreateDataWriteClose(f.ctx, 1, "fused-busy", body)
	if err != nil || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined || !result.Closed {
		t.Fatalf("fused busy result=%+v err=%v", result, err)
	}
	if calls.count("direct.create_data_with_lease_begin_prepare") != 1 || calls.count("create_data_with_lease") != 0 || calls.count("direct.begin_prepare") != 1 {
		t.Fatalf("fused busy RPCs fused=%d create=%d prepare=%d", calls.count("direct.create_data_with_lease_begin_prepare"), calls.count("create_data_with_lease"), calls.count("direct.begin_prepare"))
	}
	publishCommitReadback(t, f.files, result.File.Inode(), body)
}

func TestCreateDataWriteCloseFusedPrepareErrorRetainsHandle(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, func(ctx context.Context, method string, raw json.RawMessage, next func() (any, error)) (any, error) {
		if method != "direct.create_data_with_lease_begin_prepare" {
			return next()
		}
		result, err := f.files.server.handle(ctx, cluster.Principal{ID: "writer", Roles: []string{"client"}}, "create_data_with_lease", raw)
		if err != nil {
			return nil, err
		}
		created := result.(reply)
		r := failure(syscall.EBADF)
		r.Handle, r.Entry, r.Direct, r.CreateDirect = created.Handle, created.Entry, created.Direct, created.Direct
		return r, nil
	})
	result, err := client.CreateDataWriteClose(f.ctx, 1, "fused-prepare-error", []byte("created before prepare error"))
	if !errors.Is(err, syscall.EBADF) || result.Outcome != WholeFileCloseUnknown || result.Closed || result.File == nil || result.File.Inode() == 0 {
		t.Fatalf("fused prepare error result=%+v err=%v", result, err)
	}
	if calls.count("direct.create_data_with_lease_begin_prepare") != 1 || calls.count("create_data_with_lease") != 0 || calls.count("direct.begin_prepare") != 0 {
		t.Fatalf("fused error RPCs fused=%d create=%d prepare=%d", calls.count("direct.create_data_with_lease_begin_prepare"), calls.count("create_data_with_lease"), calls.count("direct.begin_prepare"))
	}
	if err := result.File.Close(f.ctx); err != nil {
		t.Fatalf("close retained fused handle: %v", err)
	}
}

func TestCreateDataWriteCloseFusedMalformedNeverReplays(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		if method == "direct.create_data_with_lease_begin_prepare" {
			return reply{Handle: "malformed"}, nil
		}
		return next()
	})
	result, err := client.CreateDataWriteClose(f.ctx, 1, "fused-malformed", []byte("malformed fused response"))
	if err == nil || result.Outcome != WholeFileCloseUnknown || result.Closed || result.File != nil {
		t.Fatalf("malformed fused result=%+v err=%v", result, err)
	}
	if calls.count("direct.create_data_with_lease_begin_prepare") != 1 || calls.count("create_data_with_lease") != 0 || calls.count("direct.begin_prepare") != 0 || calls.count("create_data") != 0 {
		t.Fatalf("malformed fused replayed create=%d prepare=%d scalar=%d", calls.count("create_data_with_lease"), calls.count("direct.begin_prepare"), calls.count("create_data"))
	}
}

func TestCreateDataWriteCloseFusedTransportErrorNeverReplays(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	lost := errors.New("injected fused lost ACK")
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		if method == "direct.create_data_with_lease_begin_prepare" {
			return nil, lost
		}
		return next()
	})
	result, err := client.CreateDataWriteClose(f.ctx, 1, "fused-lost", []byte("lost fused response"))
	if err == nil || result.Outcome != WholeFileCloseUnknown || result.Closed || result.File != nil {
		t.Fatalf("lost fused result=%+v err=%v", result, err)
	}
	if calls.count("direct.create_data_with_lease_begin_prepare") != 1 || calls.count("create_data_with_lease") != 0 || calls.count("direct.begin_prepare") != 0 || calls.count("create_data") != 0 {
		t.Fatalf("lost fused replayed create=%d prepare=%d scalar=%d", calls.count("create_data_with_lease"), calls.count("direct.begin_prepare"), calls.count("create_data"))
	}
	if f.namespace != nil {
		if _, lookupErr := f.namespace.LookupAttr(1, "fused-lost"); !errors.Is(lookupErr, meta.ErrNotFound) {
			t.Fatalf("lost fused hook unexpectedly created a name: %v", lookupErr)
		}
	}
}

func TestCreateDataWriteCloseFusedCommittedLostACKNeverReplays(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	lost := errors.New("injected fused committed response loss")
	var committed atomic.Bool
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		if method != "direct.create_data_with_lease_begin_prepare" {
			return next()
		}
		result, err := next()
		if err != nil {
			return nil, err
		}
		if result.(reply).Handle == "" {
			return nil, errors.New("fused committed fixture returned no handle")
		}
		committed.Store(true)
		return nil, lost
	})
	body := []byte("committed fused create with a lost response")
	result, err := client.CreateDataWriteClose(f.ctx, 1, "fused-committed-lost", body)
	if err == nil || !committed.Load() || result.Outcome != WholeFileCloseUnknown || result.Closed || result.File != nil {
		t.Fatalf("committed lost fused result=%+v err=%v committed=%t", result, err, committed.Load())
	}
	if calls.count("direct.create_data_with_lease_begin_prepare") != 1 || calls.count("create_data_with_lease") != 0 || calls.count("direct.begin_prepare") != 0 || calls.count("create_data") != 0 {
		t.Fatalf("committed lost fused replayed create=%d prepare=%d scalar=%d", calls.count("create_data_with_lease"), calls.count("direct.begin_prepare"), calls.count("create_data"))
	}
	entry, lookupErr := f.namespace.LookupAttr(1, "fused-committed-lost")
	if lookupErr != nil || entry.Size != int64(len(body)) {
		t.Fatalf("committed lost fused mapping=%+v err=%v", entry, lookupErr)
	}
	f.files.server.mu.Lock()
	handles, leases := 0, 0
	for _, h := range f.files.server.handles {
		if h.session == client.session {
			handles++
		}
	}
	for _, lease := range f.files.server.leases {
		if lease.session == client.session {
			leases++
		}
	}
	f.files.server.mu.Unlock()
	if handles != 1 || leases != 1 {
		t.Fatalf("committed lost fused retained handles=%d leases=%d", handles, leases)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("close committed lost fused session: %v", err)
	}
	f.files.server.mu.Lock()
	handles, leases, sessionPresent := 0, 0, false
	for _, h := range f.files.server.handles {
		if h.session == client.session {
			handles++
		}
	}
	for _, lease := range f.files.server.leases {
		if lease.session == client.session {
			leases++
		}
	}
	_, sessionPresent = f.files.server.sessions[client.session]
	f.files.server.mu.Unlock()
	if handles != 0 || leases != 0 || sessionPresent {
		t.Fatalf("closed committed lost fused handles=%d leases=%d session=%t", handles, leases, sessionPresent)
	}
}

func TestCreateDataWriteCloseFusedNonPreparedObjectFailsClosed(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, func(ctx context.Context, method string, raw json.RawMessage, next func() (any, error)) (any, error) {
		if method != "direct.create_data_with_lease_begin_prepare" {
			return next()
		}
		result, err := f.files.server.handle(ctx, cluster.Principal{ID: "writer", Roles: []string{"client"}}, "create_data_with_lease", raw)
		if err != nil {
			return nil, err
		}
		created := result.(reply)
		return reply{Handle: created.Handle, Entry: created.Entry, Direct: created.Direct, CreateDirect: created.Direct, BeginPrepareStatus: beginPrepareBusy, Object: &directObject{ID: "unexpected-object", Ref: toWire(chunk.Ref{Hash: chunk.Hash([]byte("unexpected")), RawSize: 1, StoredSize: 1, Codec: "raw"})}}, nil
	})
	result, err := client.CreateDataWriteClose(f.ctx, 1, "fused-busy-object", []byte("busy must not allocate"))
	if err == nil || result.Outcome != WholeFileCloseUnknown || result.Closed || result.File == nil || result.File.Inode() == 0 {
		t.Fatalf("fused non-prepared object result=%+v err=%v", result, err)
	}
	if calls.count("direct.create_data_with_lease_begin_prepare") != 1 || calls.count("create_data_with_lease") != 0 || calls.count("direct.begin_prepare") != 0 {
		t.Fatalf("non-prepared object replayed fused=%d create=%d prepare=%d", calls.count("direct.create_data_with_lease_begin_prepare"), calls.count("create_data_with_lease"), calls.count("direct.begin_prepare"))
	}
	if err := result.File.Close(f.ctx); err != nil {
		t.Fatalf("close non-prepared object handle: %v", err)
	}
}

func TestCreateDataWriteCloseFusedPreparePanicRetainsHandleAndFencesMutations(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		cfg.IssueBatchAtGeneration = func(context.Context, string, []cluster.Grant) ([]cluster.Credentials, error) {
			panic("injected prepare signer panic")
		}
	})
	client, calls := newWholeFileClient(t, f.files, false, nil)
	body := []byte("fused panic retains create ownership")
	result, err := client.CreateDataWriteClose(f.ctx, 1, "fused-panic", body)
	if err == nil || result.Outcome != WholeFileCloseUnknown || result.Closed || result.File == nil || result.File.Inode() == 0 {
		t.Fatalf("fused panic result=%+v err=%v", result, err)
	}
	if calls.count("direct.create_data_with_lease_begin_prepare") != 1 || calls.count("create_data_with_lease") != 0 || calls.count("direct.begin_prepare") != 0 {
		t.Fatalf("fused panic replayed create=%d prepare=%d", calls.count("create_data_with_lease"), calls.count("direct.begin_prepare"))
	}
	if !f.files.server.recoveryRequired {
		t.Fatal("fused prepare panic did not install the mutation barrier")
	}
	entry, lookupErr := f.namespace.LookupAttr(1, "fused-panic")
	if lookupErr != nil || entry.Inode != result.File.Inode() || entry.Size != int64(len(body)) {
		t.Fatalf("fused panic mapping=%+v err=%v", entry, lookupErr)
	}
}

func TestCreateDataWriteCloseUsesExactRangeProofLane(t *testing.T) {
	var proofCommits atomic.Int64
	var f *cdcConsensusFixture
	f = newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		cfg.Store.SetBatchWithProofCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) (*cm.PostCommitProof, error) {
			consensus := f.nodes["a"].a
			for _, node := range f.nodes {
				if node.a.Status().Role == "leader" {
					consensus = node.a
					break
				}
			}
			_, proof, err := consensus.TransactBatchWithPostCommitProof(ctx, prepare)
			if err == nil {
				if proof == nil {
					t.Error("successful whole-file range did not mint an exact proof")
				} else {
					proofCommits.Add(1)
				}
			}
			return proof, err
		})
	})
	client, calls := newWholeFileClient(t, f.files, false, nil)
	body := []byte("exact whole-file range proof")
	calls.reset()
	result, err := client.CreateDataWriteClose(f.ctx, 1, "exact-proof-final", body)
	if err != nil || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined || !result.Closed || result.File == nil {
		t.Fatalf("exact proof whole-file result=%+v err=%v", result, err)
	}
	if proofCommits.Load() != 1 {
		t.Fatalf("exact proof batch commits=%d want=1", proofCommits.Load())
	}
	if calls.count("direct.publish_commit_close") != 1 || calls.count("direct.publish_commit") != 0 {
		t.Fatalf("exact proof final/ordinary RPCs=%d/%d", calls.count("direct.publish_commit_close"), calls.count("direct.publish_commit"))
	}
	entry, err := f.namespace.LookupAttr(1, "exact-proof-final")
	if err != nil || entry.Size != int64(len(body)) {
		t.Fatalf("exact proof mapping=%+v err=%v", entry, err)
	}
	publishCommitReadback(t, f.files, result.File.Inode(), body)
}

func TestCreateDataWriteCloseUnsupportedFallsBackBeforeMutation(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, true, nil)
	if client.HasWholeFileClose() {
		t.Fatal("old peer advertised whole-file close")
	}
	calls.reset()
	result, err := client.CreateDataWriteClose(f.ctx, 1, "fallback", []byte("fallback body"))
	if err != nil || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathOrdinaryFallback || !result.Closed || result.File == nil {
		t.Fatalf("fallback result=%+v err=%v", result, err)
	}
	if calls.count("create_data_with_lease") != 1 || calls.count("direct.begin_prepare") != 1 || calls.count("direct.publish_commit") != 1 || calls.count("direct.publish_commit_close") != 0 {
		t.Fatalf("fallback RPCs lease=%d begin=%d publish=%d close=%d", calls.count("create_data_with_lease"), calls.count("direct.begin_prepare"), calls.count("direct.publish_commit"), calls.count("direct.publish_commit_close"))
	}
	if calls.count("file.sync") != 1 || calls.count("file.close") != 1 {
		t.Fatalf("fallback lifecycle sync=%d close=%d", calls.count("file.sync"), calls.count("file.close"))
	}
	publishCommitReadback(t, f.files, result.File.Inode(), []byte("fallback body"))

	calls.reset()
	if _, err := client.CreateDataWriteClose(f.ctx, 1, "empty", nil); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("empty body error=%v", err)
	}
	if _, err := client.CreateDataWriteClose(f.ctx, 1, "too-large", make([]byte, client.ChunkSize()+1)); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("oversized body error=%v", err)
	}
	if calls.count("create_data") != 0 || calls.count("create_data_with_lease") != 0 {
		t.Fatal("ineligible size mutated namespace")
	}
}

func TestCreateDataWriteCloseIneligibleFormatFallsBack(t *testing.T) {
	f := newConsensusFixture(t, true, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, nil)
	if client.HasWholeFileClose() {
		t.Fatal("FastCDC volume advertised fixed whole-file close")
	}
	calls.reset()
	result, err := client.CreateDataWriteClose(f.ctx, 1, "cdc-fallback", []byte("FastCDC remains on the ordinary path"))
	if err != nil || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathOrdinaryFallback || !result.Closed || result.File == nil {
		t.Fatalf("CDC fallback result=%+v err=%v", result, err)
	}
	if calls.count("create_data_with_lease") != 0 || calls.count("direct.publish_commit_close") != 0 {
		t.Fatalf("CDC selected whole-file path lease=%d close=%d", calls.count("create_data_with_lease"), calls.count("direct.publish_commit_close"))
	}
}

func TestCreateDataWriteCloseFallbackCloseFailureIsRetryable(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	server := f.files.server
	var shared *sharedFile
	var wrapped *wholeFileFailClose
	client, _ := newWholeFileClient(t, f.files, true, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		result, err := next()
		if method != "create_data_with_lease" || err != nil || result.(reply).Errno != 0 {
			return result, err
		}
		r := result.(reply)
		server.mu.Lock()
		if h, ok := server.handles[r.Handle]; ok {
			shared = h.file
			shared.mu.Lock()
			realFile := shared.file
			wrapped = &wholeFileFailClose{DataFile: realFile, externalFile: realFile.(externalFile), preparedDirectFile: realFile.(preparedDirectFile)}
			wrapped.failClose.Store(true)
			shared.file = wrapped
			shared.mu.Unlock()
		}
		server.mu.Unlock()
		return result, err
	})
	body := []byte("ordinary fallback mapping survives close failure")
	result, err := client.CreateDataWriteClose(f.ctx, 1, "fallback-close-failure", body)
	if !errors.Is(err, syscall.EIO) || result.Outcome != WholeFileCloseMappingCommittedClosePending || result.Closed || result.File == nil {
		t.Fatalf("fallback close failure result=%+v err=%v", result, err)
	}
	if shared == nil || wrapped == nil || wrapped.closes.Load() != 1 {
		t.Fatalf("fallback close wrapper shared=%v wrapped=%v closes=%d", shared != nil, wrapped != nil, wrapped.closes.Load())
	}
	entry, err := f.namespace.LookupAttr(1, "fallback-close-failure")
	if err != nil || entry.Size != int64(len(body)) {
		t.Fatalf("fallback mapping after close failure entry=%+v err=%v", entry, err)
	}
	wrapped.failClose.Store(false)
	if err := result.File.Close(f.ctx); err != nil {
		t.Fatalf("retry ordinary fallback close: %v", err)
	}
	if wrapped.closes.Load() != 2 {
		t.Fatalf("fallback close retry did not reach same handle: closes=%d", wrapped.closes.Load())
	}
	server.mu.Lock()
	shared.mu.Lock()
	shared.file = wrapped.DataFile
	shared.mu.Unlock()
	server.mu.Unlock()
	publishCommitReadback(t, f.files, result.File.Inode(), body)
}

func TestCreateDataWriteCloseFallbackLostCloseACKIsRetryable(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	var drop atomic.Bool
	drop.Store(true)
	client, calls := newWholeFileClient(t, f.files, true, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		result, err := next()
		if method == "file.close" && err == nil && drop.CompareAndSwap(true, false) {
			return nil, errors.New("injected lost ordinary close ACK")
		}
		return result, err
	})
	body := []byte("ordinary fallback sync survives a lost close ACK")
	result, err := client.CreateDataWriteClose(f.ctx, 1, "fallback-lost-close-ack", body)
	if err == nil || result.Outcome != WholeFileCloseMappingCommittedClosePending || result.Closed || result.File == nil {
		t.Fatalf("fallback lost close ACK result=%+v err=%v", result, err)
	}
	if calls.count("file.close") != 1 {
		t.Fatalf("fallback lost ACK close RPCs=%d", calls.count("file.close"))
	}
	if err := result.File.Close(f.ctx); err != nil {
		t.Fatalf("retry fallback close after lost ACK: %v", err)
	}
	if calls.count("file.close") != 2 {
		t.Fatalf("fallback lost ACK retry RPCs=%d", calls.count("file.close"))
	}
	publishCommitReadback(t, f.files, result.File.Inode(), body)
}

func TestCreateDataWriteCloseCreateLeaseFallbackReportsPath(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		if method == "volume" {
			result, err := next()
			if err != nil {
				return result, err
			}
			r := result.(reply)
			v := *r.Volume
			v.CreatePrepare = false
			r.Volume = &v
			return r, nil
		}
		if method != "create_data_with_lease" {
			return next()
		}
		return reply{CreateLeaseStatus: createLeaseFallback}, nil
	})
	body := []byte("create lease pre-proposal fallback")
	result, err := client.CreateDataWriteClose(f.ctx, 1, "create-lease-fallback", body)
	if err != nil || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCreateLeaseFallback || !result.Closed || result.File == nil {
		t.Fatalf("create-lease fallback result=%+v err=%v", result, err)
	}
	if calls.count("create_data_with_lease") != 1 || calls.count("create_data") != 1 || calls.count("direct.publish_commit_close") != 0 {
		t.Fatalf("create-lease fallback RPCs lease=%d scalar=%d final=%d", calls.count("create_data_with_lease"), calls.count("create_data"), calls.count("direct.publish_commit_close"))
	}
	publishCommitReadback(t, f.files, result.File.Inode(), body)
}

type wholeFileUnsupportedDirect struct{ *core.FileSystem }

func (*wholeFileUnsupportedDirect) PreparedExternalDirectSupported() bool { return false }

func TestCreateDataWriteCloseRequiresPreparedDirectCapability(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		cfg.FileSystem = &wholeFileUnsupportedDirect{FileSystem: cfg.FileSystem.(*core.FileSystem)}
	})
	client, calls := newWholeFileClient(t, f.files, false, nil)
	if client.HasWholeFileClose() {
		t.Fatal("server without prepared external direct advertised whole-file close")
	}
	calls.reset()
	result, err := client.CreateDataWriteClose(f.ctx, 1, "direct-capability-fallback", []byte("ordinary direct fallback"))
	if err != nil || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathOrdinaryFallback || !result.Closed {
		t.Fatalf("prepared-direct fallback result=%+v err=%v", result, err)
	}
	if calls.count("direct.publish_commit_close") != 0 {
		t.Fatalf("unsupported prepared-direct peer received final RPCs=%d", calls.count("direct.publish_commit_close"))
	}
}

func TestWholeFileCloseCapabilityCannotChangeOnReconnect(t *testing.T) {
	for _, initial := range []bool{false, true} {
		f := newReconnectFixture(t, func(v *VolumeInfo, _ *ClientConfig) { v.WholeFileClose = initial })
		v := *f.volume.Load()
		v.WholeFileClose = !initial
		f.volume.Store(&v)
		f.disconnect()
		if _, err := f.client.GetAttr(t.Context(), 1); !errors.Is(err, syscall.ESTALE) {
			t.Fatalf("whole-file capability %t->%t accepted: %v", initial, !initial, err)
		}
		if f.client.connectionGeneration() != 1 || f.client.info.WholeFileClose != initial {
			t.Fatal("incompatible reconnect changed accepted whole-file capability")
		}
	}
}

func TestCreatePrepareCapabilityCannotChangeOnReconnect(t *testing.T) {
	for _, initial := range []bool{false, true} {
		f := newReconnectFixture(t, func(v *VolumeInfo, _ *ClientConfig) { v.CreatePrepare = initial })
		v := *f.volume.Load()
		v.CreatePrepare = !initial
		f.volume.Store(&v)
		f.disconnect()
		if _, err := f.client.GetAttr(t.Context(), 1); !errors.Is(err, syscall.ESTALE) {
			t.Fatalf("create/prepare capability %t->%t accepted: %v", initial, !initial, err)
		}
		if f.client.connectionGeneration() != 1 || f.client.info.CreatePrepare != initial {
			t.Fatal("incompatible reconnect changed accepted create/prepare capability")
		}
	}
}

func TestWholeFileCloseUnknownFinalACKNeverReplays(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	committed := make(chan struct{})
	client, calls := newWholeFileClient(t, f.files, false, func(ctx context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		result, err := next()
		if method == "direct.publish_commit_close" && err == nil && result.(reply).Errno == 0 {
			close(committed)
			<-ctx.Done()
			return result, ctx.Err()
		}
		return result, err
	})
	body := bytes.Repeat([]byte("unknown-final"), 1024)
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	calls.reset()
	done := make(chan struct {
		result WholeFileCloseResult
		err    error
	}, 1)
	go func() {
		result, err := client.CreateDataWriteClose(ctx, 1, "unknown-final", body)
		done <- struct {
			result WholeFileCloseResult
			err    error
		}{result, err}
	}()
	select {
	case <-committed:
	case <-time.After(10 * time.Second):
		t.Fatal("whole-file final did not commit")
	}
	cancel()
	var got struct {
		result WholeFileCloseResult
		err    error
	}
	select {
	case got = <-done:
		if got.err == nil || got.result.Outcome != WholeFileCloseUnknown || got.result.Closed || got.result.File == nil {
			t.Fatalf("lost final ACK result=%+v err=%v", got.result, got.err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("lost final ACK did not return")
	}
	if calls.count("direct.publish_commit_close") != 1 {
		t.Fatalf("final RPCs=%d after lost ACK", calls.count("direct.publish_commit_close"))
	}
	if groups := f.groupSnapshot(); len(groups) != 2 {
		t.Fatalf("lost ACK replayed mapping: ranges=%d", len(groups))
	}
	entry, err := f.namespace.LookupAttr(1, "unknown-final")
	if err != nil {
		t.Fatal(err)
	}
	publishCommitReadback(t, f.files, entry.Inode, body)
	if err := got.result.File.Close(f.ctx); err != nil {
		t.Fatalf("ordinary close after unknown final ACK: %v", err)
	}
}

func TestWholeFileCloseMalformedFinalReplyIsNotSuccess(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		result, err := next()
		if method == "direct.publish_commit_close" && err == nil {
			r := result.(reply)
			r.WholeFileStatus = ""
			result = r
		}
		return result, err
	})
	body := []byte("malformed final reply cannot become success")
	calls.reset()
	result, err := client.CreateDataWriteClose(f.ctx, 1, "malformed-final", body)
	if err == nil || result.Outcome != WholeFileCloseUnknown || result.Closed || result.File == nil || result.Object == nil {
		t.Fatalf("malformed final result=%+v err=%v", result, err)
	}
	if calls.count("direct.publish_commit_close") != 1 {
		t.Fatalf("malformed final RPCs=%d", calls.count("direct.publish_commit_close"))
	}
	entry, err := f.namespace.LookupAttr(1, "malformed-final")
	if err != nil {
		t.Fatal(err)
	}
	publishCommitReadback(t, f.files, entry.Inode, body)
	if groups := f.groupSnapshot(); len(groups) != 2 {
		t.Fatalf("malformed reply replayed final: ranges=%d", len(groups))
	}
	if err := result.File.Close(f.ctx); err != nil {
		t.Fatalf("ordinary close after lost final response: %v", err)
	}
}

func TestWholeFileClosePreHandlerLeaseRejectionIsExplicit(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, raw json.RawMessage, next func() (any, error)) (any, error) {
		if method != "direct.publish_commit_close" {
			return next()
		}
		var q request
		if err := json.Unmarshal(raw, &q); err != nil {
			return nil, err
		}
		f.files.server.mu.Lock()
		if lease := f.files.server.leases[q.Lease]; lease != nil {
			lease.plan.Expires = time.Now().Add(-time.Second)
		}
		f.files.server.mu.Unlock()
		return next()
	})
	result, err := client.CreateDataWriteClose(f.ctx, 1, "pre-handler-rejected", []byte("no publication"))
	if !errors.Is(err, syscall.ESTALE) || result.Outcome != WholeFileCloseRejected || result.Closed || result.File == nil {
		t.Fatalf("pre-handler rejection result=%+v err=%v", result, err)
	}
	if calls.count("direct.publish_commit_close") != 1 {
		t.Fatalf("pre-handler rejection final RPCs=%d", calls.count("direct.publish_commit_close"))
	}
	if groups := f.groupSnapshot(); len(groups) != 1 {
		t.Fatalf("pre-handler rejection reached final publication: ranges=%d", len(groups))
	}
	if err := result.File.Close(f.ctx); err != nil {
		t.Fatalf("close rejected create handle: %v", err)
	}
}

func TestWholeFileCloseCompletedHandleRetryIsExactAndBounded(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, _ := newWholeFileClient(t, f.files, false, nil)
	result, err := client.CreateDataWriteClose(f.ctx, 1, "closed-retry", []byte("completed handle tombstone"))
	if err != nil || result.Outcome != WholeFileCloseDurableClosed || result.File == nil {
		t.Fatalf("initial whole-file result=%+v err=%v", result, err)
	}
	retry := func() *File {
		return &File{client: client, id: result.File.id, inode: result.File.Inode(), generation: client.connectionGeneration()}
	}
	if err := retry().Close(f.ctx); err != nil {
		t.Fatalf("exact file.close retry after completed final: %v", err)
	}
	if err := retry().Close(f.ctx); err != nil {
		t.Fatalf("repeated exact file.close retry: %v", err)
	}
	unknown := &File{client: client, id: "not-a-completed-handle", generation: client.connectionGeneration()}
	if err := unknown.Close(f.ctx); !errors.Is(err, syscall.EBADF) {
		t.Fatalf("unknown handle tombstone error=%v", err)
	}
	foreignClient, _ := newWholeFileClient(t, f.files, false, nil)
	foreign := &File{client: foreignClient, id: result.File.id, inode: result.File.Inode(), generation: foreignClient.connectionGeneration()}
	if err := foreign.Close(f.ctx); !errors.Is(err, syscall.EBADF) {
		t.Fatalf("foreign-session tombstone error=%v", err)
	}
}

func TestWholeFileClosedHandleTombstoneFIFOIsBounded(t *testing.T) {
	s := &Server{cfg: ServerConfig{MaxHandles: 2}, closedHandles: make(map[string]closedHandleTombstone)}
	for _, handle := range []string{"one", "two", "three"} {
		s.rememberClosedHandleLocked(handle, "writer", "session-1")
	}
	if len(s.closedHandles) != 2 || len(s.closedHandleFIFO) != 2 {
		t.Fatalf("bounded tombstones map=%d fifo=%d", len(s.closedHandles), len(s.closedHandleFIFO))
	}
	if s.closedHandleMatchesLocked("one", "writer", "session-1") ||
		!s.closedHandleMatchesLocked("two", "writer", "session-1") ||
		!s.closedHandleMatchesLocked("three", "writer", "session-1") {
		t.Fatal("tombstone FIFO did not evict only the oldest exact handle")
	}
	s.forgetSessionClosedHandlesLocked("session-1")
	if len(s.closedHandles) != 0 || len(s.closedHandleFIFO) != 0 {
		t.Fatal("session retirement retained completed-handle tombstones")
	}
}

func TestWholeFileCloseCanonicalExistingSkipsDataPUT(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	receipts := make(chan int, 2)
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, raw json.RawMessage, next func() (any, error)) (any, error) {
		if method == "direct.publish_commit_close" {
			var q request
			if err := json.Unmarshal(raw, &q); err != nil {
				return nil, err
			}
			receipts <- len(q.Receipts)
		}
		return next()
	})
	body := bytes.Repeat([]byte("canonical-whole!"), 4096)
	first, err := client.CreateDataWriteClose(f.ctx, 1, "canonical-first", body)
	if err != nil || first.Outcome != WholeFileCloseDurableClosed || !first.Closed {
		t.Fatalf("first whole-file result=%+v err=%v", first, err)
	}
	if got := <-receipts; got != 3 {
		t.Fatalf("first final receipts=%d", got)
	}
	puts := f.dataPuts.Load()
	calls.reset()
	second, err := client.CreateDataWriteClose(f.ctx, 1, "canonical-second", body)
	if err != nil || second.Outcome != WholeFileCloseDurableClosed || !second.Closed || second.File == nil || second.File.Inode() == first.File.Inode() {
		t.Fatalf("existing whole-file result=%+v err=%v", second, err)
	}
	if got := <-receipts; got != 0 {
		t.Fatalf("existing final receipts=%d", got)
	}
	if got := f.dataPuts.Load() - puts; got != 0 {
		t.Fatalf("existing canonical object issued %d Data PUTs", got)
	}
	if calls.count("direct.publish_commit_close") != 1 || calls.count("direct.publish_commit") != 0 {
		t.Fatalf("existing final RPCs close=%d publish=%d", calls.count("direct.publish_commit_close"), calls.count("direct.publish_commit"))
	}
	publishCommitReadback(t, f.files, second.File.Inode(), body)
}

func TestWholeFileCloseBadReceiptsRejectedBeforePublication(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, _ := newWholeFileClient(t, f.files, false, nil)
	file, prepared := wholeFilePrepare(t, client, "bad-receipts", []byte("strict receipt boundary"))
	bad := append([]clusterdata.Receipt(nil), prepared.receipts...)
	bad[0].Signature = "bad"
	badReply, err := file.call(f.ctx, "direct.publish_commit_close", request{Lease: prepared.plan.ID, ObjectID: prepared.object.ID, Receipts: bad})
	if !errors.Is(err, syscall.EACCES) || badReply.WholeFileStatus != wholeFileRejected {
		t.Fatalf("bad receipt error=%v", err)
	}
	if _, err := f.files.server.cfg.Store.ResolveChunkReference(f.ctx, chunk.Hash([]byte("strict receipt boundary")), int64(len("strict receipt boundary"))); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("bad receipt published placement: %v", err)
	}
	if _, err := file.call(f.ctx, "direct.publish_commit_close", request{Lease: prepared.plan.ID, ObjectID: prepared.object.ID, Receipts: prepared.receipts}); err != nil {
		t.Fatal(err)
	}
	publishCommitReadback(t, f.files, file.Inode(), []byte("strict receipt boundary"))
}

func TestWholeFileCloseRequiresCreateLeaseProvenance(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, _ := newWholeFileClient(t, f.files, false, nil)
	file := publishCommitFile(t, client, "not-create-lease")
	body := []byte("ordinary direct lease")
	dp, obj, receipts := preparePublishCommit(t, file, body)
	if _, err := file.call(f.ctx, "direct.publish_commit_close", request{Lease: dp.ID, ObjectID: obj.ID, Receipts: receipts}); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("non-create lease final error=%v", err)
	}
	if _, err := f.files.server.cfg.Store.ResolveChunkReference(f.ctx, chunk.Hash(body), int64(len(body))); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("rejected provenance published placement: %v", err)
	}
	if _, err := file.call(f.ctx, "direct.abort", request{Lease: dp.ID}); err != nil {
		t.Fatal(err)
	}
}

type wholeFileFailClose struct {
	core.DataFile
	externalFile
	preparedDirectFile
	syncs     atomic.Int32
	closes    atomic.Int32
	failSync  atomic.Bool
	failClose atomic.Bool
}

type wholeFilePostPublishFailure struct {
	core.DataFile
	externalFile
	preparedDirectFile
	directExternalFile
	calls atomic.Int32
}

var _ directExternalFile = (*wholeFilePostPublishFailure)(nil)

func (f *wholeFilePostPublishFailure) ExternalSnapshot(ctx context.Context) (meta.Entry, error) {
	return f.directExternalFile.ExternalSnapshot(ctx)
}

func (f *wholeFilePostPublishFailure) CommitExternalBeforeAdmitted(ctx context.Context, version string, size int64, patches []core.ExternalChunk, expires time.Time, admit meta.CommitAdmission) (meta.Entry, error) {
	return f.directExternalFile.CommitExternalBeforeAdmitted(ctx, version, size, patches, expires, admit)
}

func (f *wholeFilePostPublishFailure) CommitExternalWindowAdmitted(ctx context.Context, size int64, previous chunk.Ref, patch core.ExternalChunk, expires time.Time, admit meta.CommitAdmission) (meta.Entry, error) {
	return f.directExternalFile.CommitExternalWindowAdmitted(ctx, size, previous, patch, expires, admit)
}

func (f *wholeFilePostPublishFailure) CommitExternalDirectBeforeAdmitted(ctx context.Context, version string, size int64, patches []core.ExternalChunk, expires time.Time, admit meta.CommitAdmission) (meta.Entry, error) {
	f.calls.Add(1)
	_, _ = f.directExternalFile.CommitExternalDirectBeforeAdmitted(ctx, version, size, patches, expires, admit)
	return meta.Entry{}, syscall.EIO
}

func (f *wholeFilePostPublishFailure) CommitExternalWindowDirectAdmitted(ctx context.Context, version string, size int64, previous chunk.Ref, patch core.ExternalChunk, expires time.Time, admit meta.CommitAdmission) (meta.Entry, error) {
	f.calls.Add(1)
	_, _ = f.directExternalFile.CommitExternalWindowDirectAdmitted(ctx, version, size, previous, patch, expires, admit)
	return meta.Entry{}, syscall.EIO
}

func TestWholeFileCloseCanonicalPostPublicationSyncFailureIsUnknown(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, nil)
	body := bytes.Repeat([]byte("canonical-post-sync"), 512)
	first, err := client.CreateDataWriteClose(f.ctx, 1, "canonical-post-sync-first", body)
	if err != nil || first.Outcome != WholeFileCloseDurableClosed {
		t.Fatalf("seed canonical object result=%+v err=%v", first, err)
	}
	file, prepared := wholeFilePrepare(t, client, "canonical-post-sync-second", body)
	if !prepared.object.Existing {
		t.Fatal("second whole-file prepare did not hit the canonical object")
	}
	server := f.files.server
	server.mu.Lock()
	shared := server.leases[prepared.plan.ID].file
	shared.mu.Lock()
	realFile := shared.file
	wrapped := &wholeFilePostPublishFailure{
		DataFile:           realFile,
		externalFile:       realFile.(externalFile),
		preparedDirectFile: realFile.(preparedDirectFile),
		directExternalFile: realFile.(directExternalFile),
	}
	shared.file = wrapped
	shared.mu.Unlock()
	server.mu.Unlock()
	calls.reset()
	ack, err := file.call(f.ctx, "direct.publish_commit_close", request{Lease: prepared.plan.ID, ObjectID: prepared.object.ID})
	if !errors.Is(err, syscall.EIO) || ack.WholeFileStatus != wholeFileOutcomeUnknown {
		t.Fatalf("post-publication sync failure calls=%d ack=%+v err=%v", wrapped.calls.Load(), ack, err)
	}
	if calls.count("direct.publish_commit_close") != 1 {
		t.Fatalf("post-publication sync failure final RPCs=%d", calls.count("direct.publish_commit_close"))
	}
	entry, err := f.namespace.LookupAttr(1, "canonical-post-sync-second")
	if err != nil || entry.Size != int64(len(body)) {
		t.Fatalf("post-publication mapping entry=%+v err=%v", entry, err)
	}
	if err := file.Close(f.ctx); err != nil {
		t.Fatalf("ordinary close after posting-complete unknown result: %v", err)
	}
	server.mu.Lock()
	shared.mu.Lock()
	shared.file = realFile
	shared.mu.Unlock()
	server.mu.Unlock()
	publishCommitReadback(t, f.files, file.Inode(), body)
}

var _ preparedDirectFile = (*wholeFileFailClose)(nil)
var _ externalFile = (*wholeFileFailClose)(nil)

func (f *wholeFileFailClose) Sync(ctx context.Context, backend bool) error {
	f.syncs.Add(1)
	if f.failSync.Load() {
		return syscall.EIO
	}
	return f.DataFile.Sync(ctx, backend)
}

func (f *wholeFileFailClose) Close(ctx context.Context) error {
	f.closes.Add(1)
	if f.failClose.Load() {
		return syscall.EIO
	}
	return f.DataFile.Close(ctx)
}

func TestWholeFileCloseSyncFailureKeepsClosableHandle(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	body := []byte("mapping remains when close fails")
	server := f.files.server
	var shared *sharedFile
	var wrapped *wholeFileFailClose
	client, _ := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, raw json.RawMessage, next func() (any, error)) (any, error) {
		if method != "direct.publish_commit_close" {
			return next()
		}
		var q request
		if err := json.Unmarshal(raw, &q); err != nil {
			return nil, err
		}
		server.mu.Lock()
		shared = server.leases[q.Lease].file
		shared.mu.Lock()
		realFile := shared.file
		wrapped = &wholeFileFailClose{DataFile: realFile, externalFile: realFile.(externalFile), preparedDirectFile: realFile.(preparedDirectFile)}
		wrapped.failClose.Store(true)
		shared.file = wrapped
		shared.mu.Unlock()
		server.mu.Unlock()
		result, err := next()
		return result, err
	})
	result, err := client.CreateDataWriteClose(f.ctx, 1, "close-failure", body)
	if !errors.Is(err, syscall.EIO) || result.Outcome != WholeFileCloseMappingCommittedClosePending || result.Closed || result.File == nil || result.Object == nil {
		t.Fatalf("close failure result=%+v err=%v", result, err)
	}
	server.mu.Lock()
	_, handleRetained := server.handles[result.File.id]
	server.mu.Unlock()
	if !handleRetained {
		t.Fatal("close failure removed the closable handle")
	}
	entry, err := f.namespace.LookupAttr(1, "close-failure")
	if err != nil || entry.Size != int64(len(body)) {
		t.Fatalf("mapping after close failure entry=%+v err=%v", entry, err)
	}
	if wrapped == nil || wrapped.closes.Load() != 1 {
		t.Fatalf("close failure wrapper=%v closes=%d", wrapped != nil, wrapped.closes.Load())
	}
	wrapped.failClose.Store(false)
	if err := result.File.Close(f.ctx); err != nil {
		t.Fatalf("ordinary close after final failure: %v", err)
	}
	if wrapped.closes.Load() != 2 {
		t.Fatalf("close retry did not reach the retained wrapper: closes=%d", wrapped.closes.Load())
	}
	server.mu.Lock()
	shared.mu.Lock()
	shared.file = wrapped.DataFile
	shared.mu.Unlock()
	server.mu.Unlock()
	publishCommitReadback(t, f.files, result.File.Inode(), body)
}

func TestWholeFileCloseFreshSyncFailureKeepsClosableHandle(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, _ := newWholeFileClient(t, f.files, false, nil)
	body := []byte("mapping remains when fresh sync fails")
	file, prepared := wholeFilePrepare(t, client, "sync-failure", body)
	extra, err := client.OpenData(t.Context(), file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = extra.Close(context.Background()) }()
	server := f.files.server
	server.mu.Lock()
	shared := server.leases[prepared.plan.ID].file
	shared.mu.Lock()
	realFile := shared.file
	wrapped := &wholeFileFailClose{
		DataFile:           realFile,
		externalFile:       realFile.(externalFile),
		preparedDirectFile: realFile.(preparedDirectFile),
	}
	wrapped.failSync.Store(true)
	shared.file = wrapped
	shared.mu.Unlock()
	server.mu.Unlock()

	if _, err := file.call(f.ctx, "direct.publish_commit_close", request{Lease: prepared.plan.ID, ObjectID: prepared.object.ID, Receipts: prepared.receipts}); !errors.Is(err, syscall.EIO) {
		t.Fatalf("fresh sync failure error=%v", err)
	}
	if wrapped.syncs.Load() != 1 || wrapped.closes.Load() != 0 {
		t.Fatalf("fresh sync wrapper sync=%d close=%d", wrapped.syncs.Load(), wrapped.closes.Load())
	}
	server.mu.Lock()
	_, retained := server.handles[file.id]
	refs := shared.refs
	server.mu.Unlock()
	if !retained || refs != 2 {
		t.Fatalf("fresh sync failure retained handle=%t refs=%d", retained, refs)
	}
	entry, err := f.namespace.LookupAttr(1, "sync-failure")
	if err != nil || entry.Size != int64(len(body)) {
		t.Fatalf("mapping after fresh sync failure entry=%+v err=%v", entry, err)
	}
	wrapped.failSync.Store(false)
	if err := file.Close(f.ctx); err != nil {
		t.Fatalf("ordinary close after fresh sync failure: %v", err)
	}
	if wrapped.syncs.Load() != 2 || wrapped.closes.Load() != 0 {
		t.Fatalf("ordinary retry did not reach the real core: sync=%d close=%d", wrapped.syncs.Load(), wrapped.closes.Load())
	}
	if err := extra.Close(f.ctx); err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	shared.mu.Lock()
	shared.file = realFile
	shared.mu.Unlock()
	server.mu.Unlock()
	publishCommitReadback(t, f.files, file.Inode(), body)
}

func TestWholeFileCloseLateApplyInstallsRecoveryBarrier(t *testing.T) {
	var f *cdcConsensusFixture
	f = newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		cfg.Store.SetBatchCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) error {
			consensus := f.nodes["a"].a
			for _, node := range f.nodes {
				if node.a.Status().Role == "leader" {
					consensus = node.a
					break
				}
			}
			results, err := consensus.TransactBatch(ctx, prepare)
			if err != nil {
				return err
			}
			if len(results) == 0 {
				return errors.New("late final Apply returned no results")
			}
			// The ordered range and native namespace Apply are complete. Returning
			// indeterminate models the caller's local publication handoff dying
			// after the durable decision rather than a pre-proposal failure.
			return cm.ErrIndeterminate
		})
	})
	client, calls := newWholeFileClient(t, f.files, false, nil)
	body := []byte("late native Apply remains durable")
	calls.reset()
	result, err := client.CreateDataWriteClose(f.ctx, 1, "late-final", body)
	if err == nil || result.Outcome != WholeFileCloseUnknown || result.Closed || result.File == nil {
		t.Fatalf("late final result=%+v err=%v", result, err)
	}
	if calls.count("direct.publish_commit_close") != 1 {
		t.Fatalf("late final RPCs=%d", calls.count("direct.publish_commit_close"))
	}
	if !f.files.server.recoveryRequired {
		t.Fatal("late final did not install the local mutation barrier")
	}
	entry, err := f.namespace.LookupAttr(1, "late-final")
	if err != nil || entry.Size != int64(len(body)) {
		t.Fatalf("late Apply mapping=%+v err=%v", entry, err)
	}
	if _, err := f.files.server.cfg.Store.ResolveChunkReference(f.ctx, chunk.Hash(body), int64(len(body))); err != nil {
		t.Fatalf("late Apply placement: %v", err)
	}
	f.files.server.mu.Lock()
	_, handleRetained := f.files.server.handles[result.File.id]
	f.files.server.mu.Unlock()
	if !handleRetained {
		t.Fatal("late final removed its handle before any confirmed close")
	}
	if _, err := client.GetAttr(f.ctx, result.File.Inode()); err != nil {
		t.Fatalf("read after late final barrier: %v", err)
	}
}

func TestWholeFileClosePanicDoesNotConfirmSuccess(t *testing.T) {
	var f *cdcConsensusFixture
	f = newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		cfg.Store.SetBatchCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) error {
			consensus := f.nodes["a"].a
			for _, node := range f.nodes {
				if node.a.Status().Role == "leader" {
					consensus = node.a
					break
				}
			}
			results, err := consensus.TransactBatch(ctx, prepare)
			if err != nil {
				return err
			}
			if len(results) == 0 {
				return errors.New("panic final Apply returned no results")
			}
			// The ordered range is durably applied in every voter before this
			// panic. The final RPC must fail closed and install a mutation barrier.
			panic("injected final publication panic after durable proposal")
		})
	})
	client, calls := newWholeFileClient(t, f.files, false, nil)
	before := f.nodes["a"].a.Status().Last
	body := []byte("panic cannot become durable close")
	calls.reset()
	result, err := client.CreateDataWriteClose(f.ctx, 1, "panic-final", body)
	if err == nil || result.Outcome != WholeFileCloseUnknown || result.Closed || result.File == nil {
		t.Fatalf("panic final result=%+v err=%v", result, err)
	}
	if calls.count("direct.publish_commit_close") != 1 {
		t.Fatalf("panic final RPCs=%d", calls.count("direct.publish_commit_close"))
	}
	if !f.files.server.recoveryRequired {
		t.Fatal("panic final did not install the local mutation barrier")
	}
	entry, lookupErr := f.namespace.LookupAttr(1, "panic-final")
	if lookupErr != nil || entry.Size != int64(len(body)) {
		t.Fatalf("panic-final mapping=%+v err=%v", entry, lookupErr)
	}
	if f.nodes["a"].a.Status().Last <= before {
		t.Fatalf("panic test did not reach a durable proposal: %d -> %d", before, f.nodes["a"].a.Status().Last)
	}
	if _, err := f.files.server.cfg.Store.ResolveChunkReference(f.ctx, chunk.Hash(body), int64(len(body))); err != nil {
		t.Fatalf("panic-after-proposal placement: %v", err)
	}
	if _, err := client.GetAttr(f.ctx, result.File.Inode()); err != nil {
		t.Fatalf("read after panic final barrier: %v", err)
	}
}

type preparedWholeFile struct {
	plan     directPlan
	object   directObject
	receipts []clusterdata.Receipt
}

func wholeFilePrepare(t *testing.T, client *Client, name string, body []byte) (*File, preparedWholeFile) {
	t.Helper()
	created, err := client.CreateDataWithLease(t.Context(), 1, name, int64(len(body)))
	if err != nil {
		t.Fatal(err)
	}
	file := created.(*File)
	r, err := file.beginPrepare(t.Context(), body)
	if err != nil || r.BeginPrepareStatus != beginPreparePrepared || r.Direct == nil || r.Object == nil {
		t.Fatalf("begin prepared=%+v err=%v", r, err)
	}
	plan, object := *r.Direct, *r.Object
	var receipts []clusterdata.Receipt
	if !object.Existing {
		object, receipts, err = file.uploadPreparedObject(t.Context(), &plan, body, object)
		if err != nil {
			t.Fatal(err)
		}
	}
	return file, preparedWholeFile{plan: plan, object: object, receipts: receipts}
}

func TestWholeFileCloseCancelBeforeProposalPublishesNothing(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	entered := make(chan struct{})
	client, _ := newWholeFileClient(t, f.files, false, func(ctx context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		if method == "direct.publish_commit_close" {
			close(entered)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return next()
	})
	body := []byte("cancel before publication")
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := client.CreateDataWriteClose(ctx, 1, "cancel-before", body); done <- err }()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("final did not enter")
	}
	cancel()
	if err := <-done; err == nil {
		t.Fatal("canceled final was acknowledged")
	}
	if _, err := f.namespace.LookupAttr(1, "cancel-before"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.files.server.cfg.Store.ResolveChunkReference(f.ctx, chunk.Hash(body), int64(len(body))); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("canceled final published placement: %v", err)
	}
}

func TestWholeFileCloseRejectsLeaseAndSessionCompetition(t *testing.T) {
	t.Run("expired", func(t *testing.T) {
		f := newConsensusFixture(t, false, true, true, nil)
		client, _ := newWholeFileClient(t, f.files, false, nil)
		body := []byte("expired create lease")
		file, prepared := wholeFilePrepare(t, client, "expired-lease", body)
		server := f.files.server
		server.mu.Lock()
		server.leases[prepared.plan.ID].plan.Expires = time.Now().Add(-time.Second)
		server.mu.Unlock()
		if _, err := file.call(f.ctx, "direct.publish_commit_close", request{Lease: prepared.plan.ID, ObjectID: prepared.object.ID, Receipts: prepared.receipts}); !errors.Is(err, syscall.ESTALE) {
			t.Fatalf("expired lease error=%v", err)
		}
		if _, err := f.files.server.cfg.Store.ResolveChunkReference(f.ctx, chunk.Hash(body), int64(len(body))); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("expired lease published placement: %v", err)
		}
	})
	t.Run("closing session", func(t *testing.T) {
		f := newConsensusFixture(t, false, true, true, nil)
		client, _ := newWholeFileClient(t, f.files, false, nil)
		body := []byte("closing session")
		file, prepared := wholeFilePrepare(t, client, "closing-session", body)
		server := f.files.server
		server.mu.Lock()
		session := server.sessions[client.session]
		session.closing = true
		server.sessions[client.session] = session
		server.mu.Unlock()
		defer func() {
			server.mu.Lock()
			session.closing = false
			server.sessions[client.session] = session
			server.mu.Unlock()
		}()
		if _, err := file.call(f.ctx, "direct.publish_commit_close", request{Lease: prepared.plan.ID, ObjectID: prepared.object.ID, Receipts: prepared.receipts}); !errors.Is(err, syscall.EBADF) {
			t.Fatalf("closing session error=%v", err)
		}
		if _, err := f.files.server.cfg.Store.ResolveChunkReference(f.ctx, chunk.Hash(body), int64(len(body))); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("closing session published placement: %v", err)
		}
	})
	t.Run("durable fence", func(t *testing.T) {
		f := newConsensusFixture(t, false, true, true, nil)
		client, _ := newWholeFileClient(t, f.files, false, nil)
		body := []byte("fenced create lease")
		file, prepared := wholeFilePrepare(t, client, "fenced-lease", body)
		if _, err := f.nodes["a"].leases.FenceAll(f.ctx, "whole-file negative control"); err != nil {
			t.Fatal(err)
		}
		reply, err := file.call(f.ctx, "direct.publish_commit_close", request{Lease: prepared.plan.ID, ObjectID: prepared.object.ID, Receipts: prepared.receipts})
		if !errors.Is(err, syscall.ESTALE) || reply.WholeFileStatus != wholeFileRejected {
			t.Fatalf("fenced lease error=%v", err)
		}
		if _, err := f.files.server.cfg.Store.ResolveChunkReference(f.ctx, chunk.Hash(body), int64(len(body))); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("fenced lease published placement: %v", err)
		}
	})
}

func TestWholeFileCloseQuiesceGateBeforePublication(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, _ := newWholeFileClient(t, f.files, false, nil)
	body := []byte("quiesce before final publication")
	file, prepared := wholeFilePrepare(t, client, "quiesce-final", body)
	entered, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- f.files.server.Quiesce(f.ctx, func() error {
			close(entered)
			<-release
			return nil
		})
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("quiesce did not enter")
	}
	if _, err := file.call(f.ctx, "direct.publish_commit_close", request{Lease: prepared.plan.ID, ObjectID: prepared.object.ID, Receipts: prepared.receipts}); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("quiescing final error=%v", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err := file.call(f.ctx, "direct.publish_commit_close", request{Lease: prepared.plan.ID, ObjectID: prepared.object.ID, Receipts: prepared.receipts}); err != nil {
		t.Fatal(err)
	}
	publishCommitReadback(t, f.files, file.Inode(), body)
}
