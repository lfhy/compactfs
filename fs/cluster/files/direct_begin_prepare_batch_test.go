package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"syscall"
	"testing"
)

func TestDirectBeginPrepareBatchStrictWire(t *testing.T) {
	valid := `{"session":"s","items":[]}`
	if _, err := decodeDirectBeginPrepareBatchRequest(json.RawMessage(valid)); err != nil {
		t.Fatalf("valid request: %v", err)
	}
	for _, raw := range []string{
		`{"session":"s","items":[],"bogus":1}`,
		`{"session":"s","items":[]}{}`,
		`{"session":"s","session":"other","items":[]}`,
	} {
		if _, err := decodeDirectBeginPrepareBatchRequest(json.RawMessage(raw)); err == nil {
			t.Fatalf("strict request accepted %s", raw)
		}
	}
	if _, err := decodeDirectBeginPrepareBatchReply(json.RawMessage(`{"items":[],"bogus":1}`)); err == nil {
		t.Fatal("strict reply accepted unknown field")
	}
}

func TestDirectBeginPrepareBatchCapabilityAndOldPeerFallback(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, _ := newWholeFileClient(t, f.files, false, nil)
	if !client.HasWholeFileBeginPrepareBatch() {
		t.Fatal("whole-file begin/prepare batch capability not advertised")
	}
	old, _ := newWholeFileClient(t, f.files, true, nil)
	if old.HasWholeFileBeginPrepareBatch() {
		t.Fatal("old peer retained begin/prepare batch capability")
	}
}

func TestDirectBeginPrepareBatchCapabilityCannotChangeOnReconnect(t *testing.T) {
	for _, initial := range []bool{false, true} {
		f := newReconnectFixture(t, func(v *VolumeInfo, _ *ClientConfig) {
			v.BeginPrepareBatch = initial
		})
		v := *f.volume.Load()
		v.BeginPrepareBatch = !initial
		f.volume.Store(&v)
		f.disconnect()
		if _, err := f.client.GetAttr(t.Context(), 1); !errors.Is(err, syscall.ESTALE) {
			t.Fatalf("begin/prepare batch capability %t->%t accepted: %v", initial, !initial, err)
		}
		if f.client.connectionGeneration() != 1 || f.client.info.BeginPrepareBatch != initial {
			t.Fatal("incompatible reconnect changed accepted begin/prepare batch capability")
		}
	}
}

func TestCreateDataWriteCloseBatchBeginPrepareUnknownNeverReplays(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, func(ctx context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		if method == "direct.begin_prepare_batch" {
			if _, err := next(); err != nil {
				return nil, err
			}
			return nil, errors.New("begin/prepare batch response lost")
		}
		return next()
	})
	items := []WholeFileWriteItem{{Name: "unknown-begin-a", Body: bytes.Repeat([]byte("a"), 1024)}, {Name: "unknown-begin-b", Body: bytes.Repeat([]byte("b"), 1024)}}
	results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, items)
	if err == nil || !strings.Contains(err.Error(), "response lost") {
		t.Fatalf("unknown begin/prepare results=%+v err=%v", results, err)
	}
	for index, result := range results {
		if result.Outcome != WholeFileCloseUnknown || result.Closed {
			t.Fatalf("unknown item %d=%+v", index, result)
		}
	}
	if calls.count("direct.begin_prepare_batch") != 1 || calls.count("direct.begin_prepare") != 0 || calls.count(publishCloseBatchMethod) != 0 {
		t.Fatalf("unknown begin/prepare replayed calls=%v", calls.methods)
	}
}

func TestCreateDataWriteCloseBatchBeginPrepareCleanFallback(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		if method == "direct.begin_prepare_batch" {
			return directBeginPrepareBatchReply{Items: []directBeginPrepareBatchItemReply{
				{Status: beginPrepareFallback}, {Status: beginPrepareFallback},
			}}, nil
		}
		return next()
	})
	items := []WholeFileWriteItem{{Name: "clean-fallback-a", Body: []byte("a")}, {Name: "clean-fallback-b", Body: []byte("b")}}
	results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, items)
	if err != nil {
		t.Fatal(err)
	}
	for index, result := range results {
		if !result.Closed || result.Outcome != WholeFileCloseDurableClosed {
			t.Fatalf("fallback item %d=%+v", index, result)
		}
	}
	if calls.count("direct.begin_prepare_batch") != 1 || calls.count("direct.begin_prepare") != len(items) || calls.count(publishCloseBatchMethod) != 1 {
		t.Fatalf("clean fallback calls=%v", calls.methods)
	}
}

func TestCreateDataWriteCloseBatchBeginPrepareBusyRetriesWithoutScalarReplay(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	first := true
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		if method == "direct.begin_prepare_batch" && first {
			first = false
			return directBeginPrepareBatchReply{Items: []directBeginPrepareBatchItemReply{
				{Status: beginPrepareBusy}, {Status: beginPrepareBusy},
			}}, nil
		}
		return next()
	})
	items := []WholeFileWriteItem{{Name: "busy-retry-a", Body: bytes.Repeat([]byte("a"), 1024)}, {Name: "busy-retry-b", Body: bytes.Repeat([]byte("b"), 1024)}}
	results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, items)
	if err != nil {
		t.Fatal(err)
	}
	for index, result := range results {
		if !result.Closed || result.Outcome != WholeFileCloseDurableClosed {
			t.Fatalf("busy retry item %d=%+v", index, result)
		}
	}
	if calls.count("direct.begin_prepare_batch") != 2 || calls.count("direct.begin_prepare") != 0 || calls.count(publishCloseBatchMethod) != 1 {
		t.Fatalf("busy retry replay/fallback calls=%v", calls.methods)
	}
}

func TestCreateDataWriteCloseBatchBeginPreparePartialPreparedAbortsKnownPlans(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		if method != "direct.begin_prepare_batch" {
			return next()
		}
		result, err := next()
		if err != nil {
			return result, err
		}
		batch := result.(directBeginPrepareBatchReply)
		if len(batch.Items) != 2 || batch.Items[1].Direct == nil {
			return result, nil
		}
		// Contradictory busy + allocated plan must fail closed; the client
		// knows both exact IDs and aborts both without replaying the batch.
		batch.Items[1].Status = beginPrepareBusy
		return batch, nil
	})
	items := []WholeFileWriteItem{{Name: "partial-a", Body: []byte("a")}, {Name: "partial-b", Body: []byte("b")}}
	results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, items)
	if err == nil {
		t.Fatalf("partial prepared unexpectedly succeeded: %+v", results)
	}
	if calls.count("direct.begin_prepare_batch") != 1 || calls.count(publishCloseBatchMethod) != 0 {
		t.Fatalf("partial prepared replay/final calls=%v", calls.methods)
	}
	if calls.count("direct.abort") != 2 {
		t.Fatalf("partial prepared known plans not aborted: %v", calls.methods)
	}
	f.files.server.mu.Lock()
	remaining := len(f.files.server.leases)
	f.files.server.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("partial prepared leaked %d leases", remaining)
	}
	if errors.Is(err, syscall.EAGAIN) {
		// Busy is deliberately not retried as a whole batch; this assertion
		// documents the no-replay boundary while allowing the exact wrapped
		// validation error to evolve.
		return
	}
}
