package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
)

func TestCreateDataWriteCloseBatchThreeFilesTwoRanges(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, raw json.RawMessage, next func() (any, error)) (any, error) {
		if method == publishCloseBatchMethod {
			var wire publishCloseBatchRequest
			if err := json.Unmarshal(raw, &wire); err != nil {
				return nil, err
			}
			if len(wire.Items) != 3 {
				t.Errorf("batch final items=%d want 3", len(wire.Items))
			}
			for index, item := range wire.Items {
				if item.Handle == "" || item.Lease == "" || item.ObjectID == "" || len(item.Receipts) != 3 {
					t.Errorf("batch item %d=%+v", index, item)
				}
			}
		}
		return next()
	})
	if !client.HasWholeFileCloseBatch() {
		t.Fatal("whole-file batch capability not negotiated")
	}
	items := []WholeFileWriteItem{
		{Name: "batch-close-a", Body: bytes.Repeat([]byte("a"), 4096)},
		{Name: "batch-close-b", Body: bytes.Repeat([]byte("b"), 4096)},
		{Name: "batch-close-c", Body: bytes.Repeat([]byte("c"), 4096)},
	}
	calls.reset()
	puts := f.dataPuts.Load()
	results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, items)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != len(items) {
		t.Fatalf("results=%d", len(results))
	}
	for index, result := range results {
		if result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined || !result.Closed ||
			result.File == nil || result.Object == nil || result.File.Inode() == 0 || result.Entry.Inode != result.File.Inode() {
			t.Fatalf("result %d=%+v", index, result)
		}
	}
	want := map[string]int{"create_data_with_lease_batch": 1, "direct.begin_prepare_batch": 1, publishCloseBatchMethod: 1}
	got := make(map[string]int)
	calls.mu.Lock()
	for method, count := range calls.methods {
		switch method {
		case "create_data_with_lease_batch", "direct.begin_prepare", "direct.begin_prepare_batch", publishCloseBatchMethod,
			"direct.publish_commit_close", "direct.publish_commit", "create_data_with_lease", "create_data":
			got[method] = count
		}
	}
	calls.mu.Unlock()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("batch RPCs=%v want=%v", got, want)
	}
	if got := f.dataPuts.Load() - puts; got != 9 {
		t.Fatalf("batch Data PUTs=%d want 9", got)
	}
	groups := f.groupSnapshot()
	if len(groups) != 2 || groups[0].raftTx != 2 || groups[1].raftTx != 2 ||
		len(groups[0].payloads) != 4 || len(groups[1].payloads) != 4 {
		t.Fatalf("batch ranges=%+v", groups)
	}
	for index, item := range items {
		entry, err := f.namespace.LookupAttr(1, item.Name)
		if err != nil || entry.Inode != results[index].File.Inode() || entry.Size != int64(len(item.Body)) {
			t.Fatalf("entry %q=%+v err=%v", item.Name, entry, err)
		}
		publishCommitReadback(t, f.files, results[index].File.Inode(), item.Body)
	}
	if err := f.wait(func() bool { return len(f.files.server.cleanupSlots) == 0 }); err != nil {
		t.Fatal(err)
	}
}

func TestCreateDataWriteCloseBatchRejectsDuplicateBeforeRange(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, _ := newWholeFileClient(t, f.files, false, nil)
	items := []WholeFileWriteItem{
		{Name: "duplicate", Body: []byte("a")},
		{Name: "duplicate", Body: []byte("b")},
	}
	if results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, items); err == nil || results == nil {
		t.Fatalf("duplicate batch results=%v err=%v", results, err)
	}
	if groups := f.groupSnapshot(); len(groups) != 0 {
		t.Fatalf("duplicate batch proposed ranges: %+v", groups)
	}
}

func TestCreateDataWriteCloseBatchCreateFallbackSkipsFinalRange(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		switch method {
		case "create_data_with_lease_batch":
			return reply{CreateBatchStatus: createLeaseFallback}, nil
		case "create_data_with_lease":
			return reply{CreateLeaseStatus: createLeaseFallback}, nil
		default:
			return next()
		}
	})
	items := []WholeFileWriteItem{
		{Name: "batch-fallback-a", Body: []byte("fallback a")},
		{Name: "batch-fallback-b", Body: []byte("fallback b")},
	}
	results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, items)
	if err != nil {
		t.Fatal(err)
	}
	for index, result := range results {
		if !result.Closed || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCreateLeaseFallback {
			t.Fatalf("fallback result %d=%+v", index, result)
		}
		publishCommitReadback(t, f.files, result.File.Inode(), items[index].Body)
	}
	if calls.count(publishCloseBatchMethod) != 0 || calls.count("create_data") != len(items) {
		t.Fatalf("fallback RPCs=%v", calls.methods)
	}
}

func TestCreateDataWriteCloseBatchMixedFallbackSendsOnlyLeasedItems(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, raw json.RawMessage, next func() (any, error)) (any, error) {
		switch method {
		case "create_data_with_lease_batch":
			return reply{CreateBatchStatus: createLeaseFallback}, nil
		case "create_data_with_lease":
			var q request
			if err := json.Unmarshal(raw, &q); err != nil {
				return nil, err
			}
			if q.Name == "mixed-fallback" {
				return reply{CreateLeaseStatus: createLeaseFallback}, nil
			}
			return next()
		case publishCloseBatchMethod:
			var wire publishCloseBatchRequest
			if err := json.Unmarshal(raw, &wire); err != nil {
				return nil, err
			}
			if len(wire.Items) != 1 {
				t.Fatalf("mixed final request carried %d items, want one leased item", len(wire.Items))
			}
			return next()
		default:
			return next()
		}
	})
	items := []WholeFileWriteItem{
		{Name: "mixed-fallback", Body: []byte("fallback")},
		{Name: "mixed-leased", Body: []byte("leased")},
	}
	results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, items)
	if err != nil {
		t.Fatal(err)
	}
	if results[0].Path != WholeFileClosePathCreateLeaseFallback || !results[0].Closed || results[0].Outcome != WholeFileCloseDurableClosed {
		t.Fatalf("fallback item=%+v", results[0])
	}
	if results[1].Path != WholeFileClosePathCombined || !results[1].Closed || results[1].Outcome != WholeFileCloseDurableClosed {
		t.Fatalf("leased item=%+v", results[1])
	}
	if calls.count(publishCloseBatchMethod) != 1 || calls.count("create_data") != 1 {
		t.Fatalf("mixed RPCs=%v", calls.methods)
	}
	for index, item := range items {
		publishCommitReadback(t, f.files, results[index].File.Inode(), item.Body)
	}
}

func TestPublishCloseBatchRejectsExpectedGenerationMismatch(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		if method == publishCloseBatchMethod {
			t.Fatal("stale generation sent the batch")
		}
		return next()
	})
	staleGeneration := client.connectionGeneration() + 1
	_, err := client.publishCloseBatchCall(f.ctx, []publishCloseBatchItemRequest{{Handle: "h", Lease: "l", ObjectID: "o"}}, staleGeneration)
	if err == nil || !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("stale batch err=%v", err)
	}
	if calls.count(publishCloseBatchMethod) != 0 {
		t.Fatalf("stale batch RPC count=%d", calls.count(publishCloseBatchMethod))
	}
}

func TestPublishCloseBatchUnknownSessionIsDefinite(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	raw, err := json.Marshal(publishCloseBatchRequest{Session: "missing-session", Items: []publishCloseBatchItemRequest{{Handle: "h", Lease: "l", ObjectID: "o"}}})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var result any
	go func() {
		defer close(done)
		result, _ = f.files.server.handle(f.ctx, cluster.Principal{ID: "writer", Roles: []string{"client"}}, publishCloseBatchMethod, raw)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("unknown session retried instead of returning a definite error")
	}
	reply, ok := result.(publishCloseBatchReply)
	if !ok || len(reply.Items) != 1 || reply.Items[0].Errno != uint32(syscall.EBADF) {
		t.Fatalf("unknown session reply=%+v", result)
	}
}

func TestCreateDataWriteCloseBatchPreparesFilesConcurrently(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	var begins atomic.Int32
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		if method == "direct.begin_prepare_batch" {
			begins.Add(1)
			time.Sleep(150 * time.Millisecond)
		}
		return next()
	})
	items := make([]WholeFileWriteItem, maxWholeFileWriteBatch)
	for index := range items {
		items[index] = WholeFileWriteItem{Name: fmt.Sprintf("concurrent-%d", index), Body: bytes.Repeat([]byte{byte('a' + index)}, 4096)}
	}
	started := time.Now()
	results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, items)
	elapsed := time.Since(started)
	if err != nil {
		t.Fatal(err)
	}
	if begins.Load() != 1 {
		t.Fatalf("begin_prepare_batch calls=%d want 1", begins.Load())
	}
	if elapsed >= time.Second {
		t.Fatalf("%d 150ms preparations took %s; they did not overlap", len(items), elapsed)
	}
	if calls.count(publishCloseBatchMethod) != 1 {
		t.Fatalf("concurrent batch final RPCs=%v", calls.methods)
	}
	for index, result := range results {
		if !result.Closed || result.Outcome != WholeFileCloseDurableClosed {
			t.Fatalf("concurrent result %d=%+v", index, result)
		}
		publishCommitReadback(t, f.files, result.File.Inode(), items[index].Body)
	}
}

func TestPublishCloseBatchMalformedRequestsAreDefinite(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, _ := newWholeFileClient(t, f.files, false, nil)
	principal := cluster.Principal{ID: "writer", Roles: []string{"client"}}

	body, err := json.Marshal(map[string]any{
		"session": "session",
		"items":   []publishCloseBatchItemRequest{{Handle: "h", Lease: "l", ObjectID: "o"}},
		"bogus":   1,
	})
	if err != nil {
		t.Fatal(err)
	}
	result, _ := f.files.server.handle(f.ctx, principal, publishCloseBatchMethod, body)
	if wire, ok := result.(reply); !ok || wire.Errno != uint32(syscall.EINVAL) {
		t.Fatalf("unknown-field request reply=%+v", result)
	}
	body, err = json.Marshal(publishCloseBatchRequest{Session: "session"})
	if err != nil {
		t.Fatal(err)
	}
	result, _ = f.files.server.handle(f.ctx, principal, publishCloseBatchMethod, body)
	wire, ok := result.(publishCloseBatchReply)
	if !ok || len(wire.Items) != 0 || wire.Items == nil {
		t.Fatalf("empty request reply=%+v", result)
	}
	items := make([]WholeFileWriteItem, maxWholeFileWriteBatch+1)
	for index := range items {
		items[index] = WholeFileWriteItem{Name: fmt.Sprintf("over-limit-%d", index), Body: []byte("x")}
	}
	if results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, items); !errors.Is(err, syscall.EINVAL) || len(results) != len(items) {
		t.Fatalf("over-limit results=%d err=%v", len(results), err)
	}
}

func TestPublishCloseBatchMalformedReplyIsRejected(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		if method == publishCloseBatchMethod {
			return publishCloseBatchReply{Items: []publishCloseBatchItemResult{{Status: wholeFileDurableClosed}}}, nil
		}
		return next()
	})
	items := []WholeFileWriteItem{
		{Name: "malformed-reply-a", Body: []byte("a")},
		{Name: "malformed-reply-b", Body: []byte("b")},
	}
	results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, items)
	if err == nil || !strings.Contains(err.Error(), "unexpected item count") {
		t.Fatalf("malformed reply results=%+v err=%v", results, err)
	}
	for index := range results {
		if results[index].Outcome != WholeFileCloseUnknown {
			t.Fatalf("malformed reply item %d outcome=%s", index, results[index].Outcome)
		}
	}
	if calls.count(publishCloseBatchMethod) != 1 {
		t.Fatalf("malformed reply retried: %v", calls.methods)
	}
}

func TestPublishCloseBatchLockContentionRetriesOnceLocked(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		if method != publishCloseBatchMethod {
			return next()
		}
		f.files.server.mu.Lock()
		var locked *sharedFile
		for _, handle := range f.files.server.handles {
			if handle.file != nil {
				locked = handle.file
				break
			}
		}
		f.files.server.mu.Unlock()
		if locked == nil {
			t.Fatal("no shared file available for lock contention")
		}
		locked.mu.Lock()
		go func() {
			time.Sleep(25 * time.Millisecond)
			locked.mu.Unlock()
		}()
		return next()
	})
	items := []WholeFileWriteItem{{Name: "contended-lock", Body: []byte("contended")}}
	results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, items)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0].Outcome != WholeFileCloseDurableClosed || !results[0].Closed {
		t.Fatalf("contended result=%+v", results)
	}
	if calls.count(publishCloseBatchMethod) != 1 {
		t.Fatalf("contended batch RPCs=%v", calls.methods)
	}
	publishCommitReadback(t, f.files, results[0].File.Inode(), items[0].Body)
}

func TestPublishCloseBatchLostAckDoesNotReplayOrInventSuccess(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		if method == publishCloseBatchMethod {
			if _, err := next(); err != nil {
				return nil, err
			}
			return nil, errors.New("response lost after native commit")
		}
		return next()
	})
	items := []WholeFileWriteItem{
		{Name: "lost-ack-a", Body: []byte("lost ack a")},
		{Name: "lost-ack-b", Body: []byte("lost ack b")},
	}
	results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, items)
	if err == nil || !strings.Contains(err.Error(), "response lost") {
		t.Fatalf("lost ack results=%+v err=%v", results, err)
	}
	for index := range results {
		if results[index].Closed || results[index].Outcome != WholeFileCloseUnknown {
			t.Fatalf("lost ack item %d=%+v", index, results[index])
		}
	}
	if calls.count(publishCloseBatchMethod) != 1 {
		t.Fatalf("lost ack replay count=%v", calls.methods)
	}
	for _, item := range items {
		entry, lookupErr := f.namespace.LookupAttr(1, item.Name)
		if lookupErr != nil || entry.Size != int64(len(item.Body)) {
			t.Fatalf("lost ack durable mapping %q=%+v err=%v", item.Name, entry, lookupErr)
		}
	}
}

func TestPublishCloseBatchStaleIdentityIsDefinite(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, _ := newWholeFileClient(t, f.files, false, nil)
	client.connectionMu.RLock()
	session := client.session
	client.connectionMu.RUnlock()
	if session == "" {
		t.Fatal("client session missing")
	}
	cases := []struct {
		name      string
		principal cluster.Principal
		request   publishCloseBatchRequest
		errno     syscall.Errno
	}{
		{
			name:      "unknown-handle",
			principal: cluster.Principal{ID: "writer", Roles: []string{"client"}},
			request: publishCloseBatchRequest{Session: session,
				Items: []publishCloseBatchItemRequest{{Handle: "missing", Lease: "missing", ObjectID: "missing"}}},
			errno: syscall.EBADF,
		},
		{
			name:      "principal-mismatch",
			principal: cluster.Principal{ID: "other", Roles: []string{"client"}},
			request: publishCloseBatchRequest{Session: session,
				Items: []publishCloseBatchItemRequest{{Handle: "h", Lease: "l", ObjectID: "o"}}},
			errno: syscall.EACCES,
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			body, err := json.Marshal(test.request)
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan struct{})
			var result any
			go func() {
				defer close(done)
				result, _ = f.files.server.handle(f.ctx, test.principal, publishCloseBatchMethod, body)
			}()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("identity refusal waited instead of returning")
			}
			wire, ok := result.(publishCloseBatchReply)
			if !ok || len(wire.Items) != 1 || wire.Items[0].Errno != uint32(test.errno) {
				t.Fatalf("reply=%+v want errno=%d", result, test.errno)
			}
		})
	}
}

type wholeFileBatchProofEngine struct {
	*replica.Engine
	confirms atomic.Int64
	accepted atomic.Int64
	syncs    atomic.Int64
}

func (e *wholeFileBatchProofEngine) ConfirmPostCommitRange(ctx context.Context, proof meta.PostCommitRangeProof, sequence uint64) (bool, error) {
	e.confirms.Add(1)
	used, err := e.Engine.ConfirmPostCommitRange(ctx, proof, sequence)
	if used && err == nil {
		e.accepted.Add(1)
	}
	return used, err
}

func (e *wholeFileBatchProofEngine) Sync(ctx context.Context) error {
	e.syncs.Add(1)
	return e.Engine.Sync(ctx)
}

func TestCreateDataWriteCloseBatchUsesExactRangeProofLane(t *testing.T) {
	for _, nilProof := range []bool{false, true} {
		t.Run(fmt.Sprintf("nil-proof-%t", nilProof), func(t *testing.T) {
			var proofCommits, syncsAtRange atomic.Int64
			var f *cdcConsensusFixture
			var observed *wholeFileBatchProofEngine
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
							t.Error("successful whole-file batch range did not mint an exact proof")
						} else {
							proofCommits.Add(1)
						}
					}
					syncsAtRange.Store(observed.syncs.Load())
					if nilProof {
						proof.Revoke()
						return nil, err
					}
					return proof, err
				})
			})
			observed = &wholeFileBatchProofEngine{Engine: f.nodes["a"].engine}
			f.namespace.Store().Engine = observed
			client, _ := newWholeFileClient(t, f.files, false, nil)
			items := make([]WholeFileWriteItem, 3)
			for index := range items {
				items[index] = WholeFileWriteItem{Name: fmt.Sprintf("exact-batch-%d", index), Body: bytes.Repeat([]byte{byte('a' + index)}, 4096)}
			}
			results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, items)
			if err != nil {
				t.Fatal(err)
			}
			if proofCommits.Load() != 1 {
				t.Fatalf("exact proof batch commits=%d want=1", proofCommits.Load())
			}
			wantConfirms, wantSyncs := int64(1), int64(0)
			if nilProof {
				wantConfirms, wantSyncs = 0, 1
			}
			if gotSyncs := observed.syncs.Load() - syncsAtRange.Load(); observed.confirms.Load() != wantConfirms || observed.accepted.Load() != wantConfirms || gotSyncs != wantSyncs {
				t.Fatalf("post-range confirms/accepted/Sync=%d/%d/%d want=%d/%d/%d", observed.confirms.Load(), observed.accepted.Load(), gotSyncs, wantConfirms, wantConfirms, wantSyncs)
			}
			for index, result := range results {
				if !result.Closed || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined {
					t.Fatalf("exact proof result %d=%+v", index, result)
				}
				publishCommitReadback(t, f.files, result.File.Inode(), items[index].Body)
			}
		})
	}
}

func TestCreateDataWriteCloseBatchBounds(t *testing.T) {
	for _, count := range []int{1, maxWholeFileWriteBatch} {
		t.Run(fmt.Sprintf("k%d", count), func(t *testing.T) {
			f := newConsensusFixture(t, false, true, true, nil)
			client, _ := newWholeFileClient(t, f.files, false, nil)
			items := make([]WholeFileWriteItem, count)
			for index := range items {
				items[index] = WholeFileWriteItem{Name: fmt.Sprintf("bounded-%d", index), Body: bytes.Repeat([]byte{byte('a' + index)}, 1024)}
			}
			results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, items)
			if err != nil {
				t.Fatal(err)
			}
			for index, result := range results {
				if !result.Closed || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined {
					t.Fatalf("result %d=%+v", index, result)
				}
				publishCommitReadback(t, f.files, result.File.Inode(), items[index].Body)
			}
			groups := f.groupSnapshot()
			if len(groups) != 2 || len(groups[1].payloads) != count+1 {
				t.Fatalf("k=%d groups=%+v", count, groups)
			}
		})
	}
}
