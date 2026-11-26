package authority

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	hclog "github.com/hashicorp/go-hclog"
)

// Actual HashiCorp Node.Close cancels the FSM's lifecycle while Stage retains
// its RAM owner. Start's context is deliberately not used as a substitute for
// that lifecycle. The journal keeps the committed pending command; a normal
// reopen reconciles RAM before upstream replays the still-unwatermarked log.
// This is a real local single-voter runtime boundary, not three-node failover,
// physical power loss, or a writer RPC confirmation test.
func TestWALOnlyHashiCorpLifecycleRecoveryRequiresRetrySafeOriginalApply(t *testing.T) {
	for _, strict := range []bool{false, true} {
		name := "idempotent-original"
		if strict {
			name = "strict-original-negative"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			address := listener.Addr().String()
			if err = listener.Close(); err != nil {
				t.Fatal(err)
			}
			cfg := hashicorpMarkerConfig(t, filepath.Join(t.TempDir(), "authority"))
			cfg.Role, cfg.ReplicationTimeout = Leader, 2*time.Second
			cfg.Hashicorp.Bind, cfg.Hashicorp.Advertise, cfg.Hashicorp.Members[0].Address = address, address, address
			cfg.Hashicorp.Heartbeat, cfg.Hashicorp.Election, cfg.Hashicorp.LeaderLease = 100*time.Millisecond, 100*time.Millisecond, 50*time.Millisecond
			cfg.Hashicorp.Logger = hclog.NewNullLogger()
			initial, err := Open(cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = initial.Close() })
			original := &walOnlyTestDomain{}
			closeResult := make(chan error, 1)
			var lifecycleCancelled atomic.Bool
			original.afterStage = func(applyCtx context.Context) {
				runtime, runtimeErr := initial.hashicorpRuntime()
				if runtimeErr != nil {
					t.Fatal(runtimeErr)
				}
				go func() { closeResult <- runtime.node.Close() }()
				select {
				case <-applyCtx.Done():
					lifecycleCancelled.Store(true)
				case <-ctx.Done():
					t.Fatal("Node.Close did not cancel the actual FSM lifecycle")
				}
			}
			if err = initial.RegisterWALOnly("wal-memory", original.apply, original.stage); err != nil {
				t.Fatal(err)
			}
			if err = initial.RegisterWatermark("wal-memory", original.watermark); err != nil {
				t.Fatal(err)
			}
			if err = initial.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil }); err != nil {
				t.Fatal(err)
			}
			walOnlyWaitRuntime(t, ctx, initial, func(a *Authority) bool { return a.Status().Active }, "initial activation")
			before, err := initial.readRaftWatermark()
			if err != nil {
				t.Fatal(err)
			}
			entry := walOnlyEntry(t, initial, "real-lifecycle-pending")
			if _, err = initial.Commit(ctx, entry.Domain, entry.Payload); err == nil {
				t.Fatal("closed FSM lifecycle returned a successful commit")
			}
			walOnlyWaitRuntime(t, ctx, initial, func(a *Authority) bool {
				s := a.journalStatus()
				return s.Committed == 1 && s.Applied == 0 && s.Pending
			}, "durable committed pending command")
			select {
			case err = <-closeResult:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("real HashiCorp Node.Close did not complete")
			}
			if !lifecycleCancelled.Load() || original.discards.Load() != 1 || original.publishes.Load() != 0 || original.state().Sequence != 0 {
				t.Fatal("actual lifecycle cancellation did not discard unpublished RAM")
			}
			after, err := initial.readRaftWatermark()
			if err != nil || after != before {
				t.Fatalf("failed stage advanced FSM watermark: before=%+v after=%+v err=%v", before, after, err)
			}
			stored, err := initial.getEntry(1)
			if err != nil || stored.Hash != entry.Hash || stored.Decision != "commit" {
				t.Fatalf("pending WAL identity missing: %+v err=%v", stored, err)
			}
			if err = initial.Close(); err != nil {
				t.Fatal(err)
			}

			reopened, err := Open(cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = reopened.Close() })
			rebuilt := &walOnlyTestDomain{}
			duplicateErr := errors.New("strict original Apply rejected an already rebuilt sequence")
			var rejected atomic.Uint64
			apply := rebuilt.apply
			if strict {
				apply = func(call context.Context, sequence uint64, payload []byte) error {
					if sequence <= rebuilt.state().Sequence {
						rebuilt.applyCalls.Add(1)
						rejected.Add(1)
						return duplicateErr
					}
					return rebuilt.apply(call, sequence, payload)
				}
			}
			if err = reopened.RegisterWALOnly("wal-memory", apply, rebuilt.stage); err != nil {
				t.Fatal(err)
			}
			if err = reopened.RegisterWatermark("wal-memory", rebuilt.watermark); err != nil {
				t.Fatal(err)
			}
			// Start performs its production reconcile, then starts the real
			// upstream engine against the retained HashiCorp store and identity.
			if err = reopened.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil }); err != nil {
				t.Fatal(err)
			}
			walOnlyWaitRuntime(t, ctx, reopened, func(a *Authority) bool {
				if strict {
					a.mu.RLock()
					runtime := a.hashicorp
					a.mu.RUnlock()
					return runtime != nil && errors.Is(runtime.poisoned(), duplicateErr)
				}
				return a.Status().Active
			}, "upstream replay after RAM reconciliation")
			if rebuilt.state().Sequence != 1 || rebuilt.applyCalls.Load() < 2 || rebuilt.stages.Load() != 0 || reopened.journalStatus().Applied != 1 {
				t.Fatalf("did not exercise reconcile then duplicate original Apply: state=%+v original_calls=%d stages=%d status=%+v", rebuilt.state(), rebuilt.applyCalls.Load(), rebuilt.stages.Load(), reopened.journalStatus())
			}
			if strict {
				if rejected.Load() == 0 || reopened.Status().Active || reopened.Check(ctx) == nil {
					t.Fatal("non-idempotent original Apply was silently admitted")
				}
				t.Log("negative fixture: already rebuilt verified command reached strict original Apply; runtime poisoned and admission rejected")
			} else {
				walOnlyAssertComplete(t, reopened, rebuilt, entry)
				watermark, err := reopened.readRaftWatermark()
				if err != nil || watermark.Index <= before.Index || watermark.Sequence != 1 || watermark.HeadHash != entry.Hash {
					t.Fatalf("retained command watermark was not repaired: %+v err=%v", watermark, err)
				}
				if err = reopened.Check(ctx); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func walOnlyWaitRuntime(t *testing.T, ctx context.Context, a *Authority, predicate func(*Authority) bool, boundary string) {
	t.Helper()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for !predicate(a) {
		select {
		case <-ctx.Done():
			t.Fatalf("did not reach %s: %v status=%+v", boundary, ctx.Err(), a.Status())
		case <-ticker.C:
		}
	}
}
