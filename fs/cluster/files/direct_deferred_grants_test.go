package files

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestDirectBeginPrepareBatchSignsAllGrantsInOneGenerationView(t *testing.T) {
	var fixture *cdcConsensusFixture
	var issuerCalls, issuerGrants, viewCalls atomic.Int64
	fixture = newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		cfg.IssueBatchAtGeneration = func(ctx context.Context, principal string, grants []cluster.Grant) ([]cluster.Credentials, error) {
			issuerCalls.Add(1)
			issuerGrants.Add(int64(len(grants)))
			var leader *cdcConsensusNode
			for _, node := range fixture.nodes {
				if node.a.Status().Role == "leader" {
					leader = node
					break
				}
			}
			if leader == nil {
				return nil, errors.New("test generation issuer has no leader")
			}
			viewCalls.Add(1)
			if err := leader.a.ViewBarrier(ctx, func(status cm.Status) error {
				if status.Role != "leader" || !status.Active || !status.Ready {
					return errors.New("test generation view is not an active ready leader")
				}
				return nil
			}); err != nil {
				return nil, err
			}
			credentials := make([]cluster.Credentials, len(grants))
			for index, grant := range grants {
				var err error
				credentials[index], err = cfg.Authority.Issue(principal, grant)
				if err != nil {
					return nil, err
				}
			}
			return credentials, nil
		}
	})
	client, _ := newWholeFileClient(t, fixture.files, false, nil)
	items := make([]WholeFileWriteItem, maxWholeFileWriteBatch)
	for index := range items {
		body := bytes.Repeat([]byte("g"), 4096)
		copy(body, []byte{byte('a' + index)})
		items[index] = WholeFileWriteItem{Name: "deferred-grant-" + string(rune('a'+index)), Body: body}
	}
	results, err := client.CreateDataWriteCloseBatch(fixture.ctx, 1, items)
	if err != nil {
		t.Fatal(err)
	}
	for index, result := range results {
		if !result.Closed || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined {
			t.Fatalf("deferred grant item %d=%+v", index, result)
		}
	}
	if got := issuerCalls.Load(); got != 1 {
		t.Fatalf("generation issuer calls=%d want 1 for the whole batch", got)
	}
	if got := viewCalls.Load(); got != 1 {
		t.Fatalf("generation view calls=%d want 1 for the whole batch", got)
	}
	if got := issuerGrants.Load(); got != int64(len(items)*3) {
		t.Fatalf("signed grants=%d want %d", got, len(items)*3)
	}
	fixture.files.server.mu.Lock()
	leases, pending, reserved := len(fixture.files.server.leases), fixture.files.server.pendingBegins, fixture.files.server.pendingBatchSlots
	fixture.files.server.mu.Unlock()
	if leases != 0 || pending != 0 || reserved != 0 {
		t.Fatalf("successful deferred batch leaked leases=%d pending=%d reserved=%d", leases, pending, reserved)
	}
}

func TestDirectBeginPrepareBatchDefiniteGenerationFailureDropsEveryPlan(t *testing.T) {
	var issuerCalls atomic.Int64
	fixture := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		cfg.IssueBatchAtGeneration = func(context.Context, string, []cluster.Grant) ([]cluster.Credentials, error) {
			issuerCalls.Add(1)
			return nil, errors.New("injected generation refusal")
		}
	})
	client, calls := newWholeFileClient(t, fixture.files, false, nil)
	items := make([]WholeFileWriteItem, 4)
	for index := range items {
		items[index] = WholeFileWriteItem{Name: "deferred-fail-" + string(rune('a'+index)), Body: bytes.Repeat([]byte("f"), 1024)}
	}
	results, err := client.CreateDataWriteCloseBatch(fixture.ctx, 1, items)
	if err == nil {
		t.Fatalf("generation refusal unexpectedly succeeded: %+v", results)
	}
	if issuerCalls.Load() != 1 {
		t.Fatalf("generation issuer calls=%d want 1", issuerCalls.Load())
	}
	if calls.count(publishCloseBatchMethod) != 0 {
		t.Fatalf("generation refusal reached final publication: %v", calls.methods)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		fixture.files.server.mu.Lock()
		leases, pending, reserved, permits := len(fixture.files.server.leases), fixture.files.server.pendingBegins, fixture.files.server.pendingBatchSlots, len(fixture.files.server.cleanupSlots)
		fixture.files.server.mu.Unlock()
		if leases == 0 && pending == 0 && reserved == 0 && permits == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("generation refusal leaked leases=%d pending=%d reserved=%d permits=%d", leases, pending, reserved, permits)
		}
		time.Sleep(time.Millisecond)
	}
}
