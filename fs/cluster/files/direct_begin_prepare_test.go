package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/writerlease"
)

// Use the real authenticated control and RF3 fixture. The old publication
// tests hide the optional capability; these tests explicitly negotiate it.
func newBeginPrepareClient(t *testing.T, f *directFixture, hook publishCommitHook) (*Client, *publishCommitCalls) {
	t.Helper()
	return newPublishCommitClient(t, f, false, func(ctx context.Context, method string, raw json.RawMessage, next func() (any, error)) (any, error) {
		if method == "volume" {
			result, err := next()
			if err == nil {
				r := result.(reply)
				v := *r.Volume
				v.BeginPrepare = true
				r.Volume = &v
				result = r
			}
			return result, err
		}
		if hook != nil {
			return hook(ctx, method, raw, next)
		}
		return next()
	})
}

func TestDirectBeginPrepareFullRawWindowsAndFallback(t *testing.T) {
	for _, test := range []struct {
		name       string
		oldSize    int
		offset     int64
		wantStatus string
	}{
		{name: "first-write", wantStatus: "prepared"},
		{name: "equal-size", oldSize: 256, wantStatus: "prepared"},
		{name: "growth", oldSize: 128, wantStatus: "prepared"},
		{name: "longer-old-image", oldSize: 512, wantStatus: "fallback"},
		{name: "nonzero-offset", oldSize: 512, offset: 64},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newDirectFixture(t, false, "raw")
			var statuses []string
			var statusMu sync.Mutex
			client, calls := newBeginPrepareClient(t, f, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
				result, err := next()
				if method == "direct.begin_prepare" && err == nil {
					r := result.(reply)
					statusMu.Lock()
					statuses = append(statuses, r.BeginPrepareStatus)
					statusMu.Unlock()
					if r.Errno == 0 && (r.BeginPrepareStatus == "prepared") != (r.Direct != nil && r.Object != nil) {
						t.Error("combined status does not bind its plan and prepared object")
					}
				}
				return result, err
			})
			file := publishCommitFile(t, client, "complete-raw-window")
			old := bytes.Repeat([]byte{'o'}, test.oldSize)
			if len(old) != 0 {
				seedBeginData(t, f, file, old)
			}
			body := bytes.Repeat([]byte{'n'}, 256)
			wantSize := max(len(old), int(test.offset)+len(body))
			want := make([]byte, wantSize)
			copy(want, old)
			copy(want[int(test.offset):], body)
			calls.reset()
			before := f.calls.Load()
			if n, err := file.WriteAt(t.Context(), body, test.offset); err != nil || n != len(body) {
				t.Fatalf("write n=%d err=%v", n, err)
			}
			methods := map[string]int{"direct.publish_commit": 1}
			if test.wantStatus != "" {
				methods["direct.begin_prepare"] = 1
			}
			if test.wantStatus != "prepared" {
				methods["direct.begin"] = 1
				methods["direct.prepare"] = 1
			}
			calls.requireDirect(t, methods)
			statusMu.Lock()
			gotStatuses := append([]string(nil), statuses...)
			statusMu.Unlock()
			var wantStatuses []string
			if test.wantStatus != "" {
				wantStatuses = []string{test.wantStatus}
			}
			if !reflect.DeepEqual(gotStatuses, wantStatuses) {
				t.Fatalf("statuses=%v want=%v", gotStatuses, wantStatuses)
			}
			wantRequests := int64(3)
			if test.wantStatus != "prepared" {
				wantRequests++ // One authenticated GET preserves the old tail.
			}
			if got := f.calls.Load() - before; got != wantRequests {
				t.Fatalf("Data requests=%d want=%d", got, wantRequests)
			}
			publishCommitReadback(t, f, file.Inode(), want)
		})
	}
}

func TestDirectBeginPrepareRetriesOnlyExplicitPreAcquireBusy(t *testing.T) {
	for _, errno := range []syscall.Errno{0, syscall.EAGAIN} {
		t.Run(errno.Error(), func(t *testing.T) {
			f := newDirectFixture(t, false, "raw")
			var attempts atomic.Int32
			client, calls := newBeginPrepareClient(t, f, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
				if method == "direct.begin_prepare" && attempts.Add(1) == 1 {
					// No server handler ran for this explicit pre-Acquire reply.
					return reply{BeginPrepareStatus: "busy", Errno: uint32(errno)}, nil
				}
				return next()
			})
			file := publishCommitFile(t, client, "explicit-busy-only")
			calls.reset()
			before := f.calls.Load()
			body := []byte("only an error-free busy status authorizes another begin")
			n, err := file.WriteAt(t.Context(), body, 0)
			if errno != 0 {
				if n != 0 || !errors.Is(err, errno) {
					t.Fatalf("errno reply n=%d err=%v", n, err)
				}
				calls.requireDirect(t, map[string]int{"direct.begin_prepare": 1})
				if got := f.calls.Load() - before; got != 0 {
					t.Fatalf("errno reply issued %d Data requests", got)
				}
				return
			}
			if n != len(body) || err != nil {
				t.Fatalf("explicit busy retry n=%d err=%v", n, err)
			}
			calls.requireDirect(t, map[string]int{"direct.begin_prepare": 2, "direct.publish_commit": 1})
			publishCommitReadback(t, f, file.Inode(), body)
		})
	}
}

func TestDirectBeginPrepareExistingCanonicalUsesCommit(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	client, calls := newBeginPrepareClient(t, f, nil)
	file := publishCommitFile(t, client, "combined-existing")
	body := bytes.Repeat([]byte{'e'}, 256)
	if n, err := file.WriteAt(t.Context(), body, 0); err != nil || n != len(body) {
		t.Fatalf("seed n=%d err=%v", n, err)
	}
	calls.reset()
	before := f.calls.Load()
	if n, err := file.WriteAt(t.Context(), body, 0); err != nil || n != len(body) {
		t.Fatalf("existing write n=%d err=%v", n, err)
	}
	calls.requireDirect(t, map[string]int{"direct.begin_prepare": 1, "direct.commit": 1})
	if got := f.calls.Load() - before; got != 0 {
		t.Fatalf("canonical hit issued %d Data requests", got)
	}
	publishCommitReadback(t, f, file.Inode(), body)
}

func TestDirectBeginPrepareSecondGateFailureNeverRetries(t *testing.T) {
	// The lease double controls exact local ownership and cleanup only. Real
	// placement, authenticated RPCs and RF3 are retained; this is not consensus.
	leases := newBeginBlockedLeases(false)
	var armed atomic.Bool
	var gateCalls atomic.Int32
	var unlocked atomic.Bool
	wantCleanup := make(chan writerlease.Record, 1)
	var server *Server
	f := newDirectFixtureConfigured(t, false, func(cfg *ServerConfig) {
		cfg.Leases, cfg.MaxPlans = leases, 1
		cfg.Gate = func(context.Context) error {
			if !armed.Load() {
				return nil
			}
			if gateCalls.Add(1) != 2 {
				return nil
			}
			if server.mu.TryLock() {
				unlocked.Store(true)
				server.mu.Unlock()
			}
			leases.mu.Lock()
			if len(leases.records) == 1 {
				for _, record := range leases.records {
					wantCleanup <- record
				}
			}
			leases.mu.Unlock()
			return syscall.EAGAIN
		}
	}, "raw")
	server = f.server
	t.Cleanup(leases.resume)
	t.Cleanup(leases.resumeAcquire)
	client, calls := newBeginPrepareClient(t, f, nil)
	file := publishCommitFile(t, client, "second-fresh-gate")
	calls.reset()
	before := f.calls.Load()
	armed.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if n, err := file.WriteAt(ctx, []byte("late EAGAIN is not a safe begin retry"), 0); !errors.Is(err, syscall.EAGAIN) || n != 0 {
		t.Fatalf("second Gate failure n=%d err=%v", n, err)
	}
	armed.Store(false)
	if gateCalls.Load() != 2 || !unlocked.Load() {
		t.Fatalf("fresh Gates=%d state-unlocked=%t", gateCalls.Load(), unlocked.Load())
	}
	if leases.calls.Load() != 1 {
		t.Fatalf("late EAGAIN performed %d Acquire calls", leases.calls.Load())
	}
	calls.requireDirect(t, map[string]int{"direct.begin_prepare": 1})
	if got := f.calls.Load() - before; got != 0 {
		t.Fatalf("denied second Gate issued %d Data requests", got)
	}
	var want writerlease.Record
	select {
	case want = <-wantCleanup:
	default:
		t.Fatal("second fresh Gate did not observe the one acquired lease")
	}
	cleanup := nextCleanupBatch(t, leases.cleanupBatchLeases)
	if len(cleanup.records) != 1 || !reflect.DeepEqual(cleanup.records[0], want) {
		t.Fatalf("cleanup changed acquired token: got=%+v want=%+v", cleanup.records, want)
	}
	waitCleanupTasks(t, server)
	assertBeginDrained(t, server)
	server.mu.Lock()
	remaining, permits := len(server.leases), len(server.cleanupSlots)
	server.mu.Unlock()
	if remaining != 0 || permits != 0 || leases.scalars.Load() != 0 {
		t.Fatalf("failed combined ownership leaked: leases=%d permits=%d scalar=%d", remaining, permits, leases.scalars.Load())
	}
	select {
	case <-leases.cleanupBatchLeases.calls:
		t.Fatal("failed combined RPC submitted cleanup twice")
	default:
	}
	if entry := publishCommitSnapshot(t, f, file.Inode()); entry.Size != 0 || len(entry.Chunks) != 0 {
		t.Fatalf("denied second Gate changed namespace: size=%d chunks=%d", entry.Size, len(entry.Chunks))
	}
}

func TestDirectBeginPrepareLostACKNeverReplays(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	prepared := make(chan struct{})
	var once sync.Once
	client, calls := newBeginPrepareClient(t, f, func(ctx context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		result, err := next()
		if method == "direct.begin_prepare" && err == nil {
			r := result.(reply)
			if r.Errno == 0 && r.BeginPrepareStatus == "prepared" && r.Direct != nil && r.Object != nil {
				once.Do(func() { close(prepared) })
				<-ctx.Done() // Lease and object exist; only their ACK is lost.
			}
		}
		return result, err
	})
	file := publishCommitFile(t, client, "lost-combined-ack")
	calls.reset()
	before := f.calls.Load()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := file.WriteAt(ctx, []byte("never repeat a lost begin and prepare"), 0); done <- err }()
	select {
	case <-prepared:
	case <-ctx.Done():
		t.Fatal("combined RPC did not prepare before ACK loss")
	}
	client.connectionMu.RLock()
	rpc := client.rpc
	client.connectionMu.RUnlock()
	_ = rpc.Close()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("lost combined ACK was reported as confirmed success")
		}
	case <-ctx.Done():
		t.Fatal("lost combined ACK did not return")
	}
	if client.connectionGeneration() != 1 {
		t.Fatal("lost combined mutation triggered reconnect")
	}
	if _, err := client.GetAttr(t.Context(), file.Inode()); err != nil {
		t.Fatal(err)
	}
	calls.requireDirect(t, map[string]int{"direct.begin_prepare": 1})
	if got := f.calls.Load() - before; got != 0 {
		t.Fatalf("lost preparation ACK issued %d Data requests", got)
	}
	if entry := publishCommitSnapshot(t, f, file.Inode()); entry.Size != 0 || len(entry.Chunks) != 0 {
		t.Fatalf("unacknowledged preparation changed namespace: size=%d chunks=%d", entry.Size, len(entry.Chunks))
	}
}

func TestDirectBeginPrepareCapabilityCannotChangeOnReconnect(t *testing.T) {
	for _, initial := range []bool{false, true} {
		f := newReconnectFixture(t, func(v *VolumeInfo, _ *ClientConfig) { v.BeginPrepare = initial })
		v := *f.volume.Load()
		v.BeginPrepare = !initial
		f.volume.Store(&v)
		f.disconnect()
		if _, err := f.client.GetAttr(t.Context(), 1); !errors.Is(err, syscall.ESTALE) {
			t.Fatalf("begin_prepare capability %t->%t accepted: %v", initial, !initial, err)
		}
		if f.client.connectionGeneration() != 1 || f.client.info.BeginPrepare != initial {
			t.Fatal("incompatible reconnect changed accepted begin_prepare capability")
		}
	}
}
