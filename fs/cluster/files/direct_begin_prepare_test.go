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

	"github.com/lfhy/compactfs/fs/cluster"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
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
				v.BeginPrepareFullWindow = true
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

func TestDirectBeginPrepareFusesAlignedSubsequentChunk(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	client, calls := newBeginPrepareClient(t, f, nil)
	file := publishCommitFile(t, client, "aligned-subsequent-window")
	chunkSize := f.client.ChunkSize()
	first := bytes.Repeat([]byte{'a'}, chunkSize)
	second := bytes.Repeat([]byte{'b'}, chunkSize)
	if n, err := file.WriteAt(t.Context(), first, 0); err != nil || n != len(first) {
		t.Fatalf("first write n=%d err=%v", n, err)
	}
	calls.reset()
	if n, err := file.WriteAt(t.Context(), second, int64(chunkSize)); err != nil || n != len(second) {
		t.Fatalf("second write n=%d err=%v", n, err)
	}
	calls.requireDirect(t, map[string]int{"direct.begin_prepare": 1, "direct.publish_commit": 1})
	got := make([]byte, len(second))
	if n, err := file.ReadAt(t.Context(), got, int64(chunkSize)); err != nil || n != len(got) || !bytes.Equal(got, second) {
		t.Fatalf("second readback n=%d err=%v equal=%t", n, err, bytes.Equal(got, second))
	}
}

func TestDirectBeginPrepareOldPeerKeepsAlignedWindowFallback(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	client, calls := newPublishCommitClient(t, f, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		result, err := next()
		if method == "volume" && err == nil {
			r := result.(reply)
			v := *r.Volume
			v.BeginPrepare = true
			v.BeginPrepareFullWindow = false
			r.Volume = &v
			result = r
		}
		return result, err
	})
	file := publishCommitFile(t, client, "legacy-aligned-window")
	chunkSize := f.client.ChunkSize()
	first := bytes.Repeat([]byte{'p'}, chunkSize)
	second := bytes.Repeat([]byte{'q'}, chunkSize)
	if n, err := file.WriteAt(t.Context(), first, 0); err != nil || n != len(first) {
		t.Fatalf("first write n=%d err=%v", n, err)
	}
	calls.reset()
	if n, err := file.WriteAt(t.Context(), second, int64(chunkSize)); err != nil || n != len(second) {
		t.Fatalf("second write n=%d err=%v", n, err)
	}
	calls.requireDirect(t, map[string]int{"direct.begin": 1, "direct.prepare": 1, "direct.publish_commit": 1})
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

func TestDirectBeginPrepareIssuerFailureNeverRetries(t *testing.T) {
	// The lease double controls exact local ownership and cleanup only. Real
	// placement, authenticated RPCs and RF3 are retained; this is not consensus.
	leases := newBeginBlockedLeases(false)
	var gateCalls atomic.Int32
	var signerCalls atomic.Int32
	wantCleanup := make(chan writerlease.Record, 1)
	var server *Server
	f := newDirectFixtureConfigured(t, false, func(cfg *ServerConfig) {
		cfg.Leases, cfg.MaxPlans = leases, 1
		cfg.Gate = func(context.Context) error {
			gateCalls.Add(1)
			return nil
		}
		cfg.IssueBatchAtGeneration = func(context.Context, string, []cluster.Grant) ([]cluster.Credentials, error) {
			signerCalls.Add(1)
			server.mu.Lock()
			leasesRemaining := len(server.leases)
			server.mu.Unlock()
			if leasesRemaining != 1 {
				return nil, errors.New("fresh signer did not follow the installed begin lease")
			}
			leases.mu.Lock()
			if len(leases.records) == 1 {
				for _, record := range leases.records {
					wantCleanup <- record
				}
			}
			leases.mu.Unlock()
			return nil, syscall.EAGAIN
		}
	}, "raw")
	server = f.server
	t.Cleanup(leases.resume)
	t.Cleanup(leases.resumeAcquire)
	client, calls := newBeginPrepareClient(t, f, nil)
	file := publishCommitFile(t, client, "fresh-issuer-failure")
	calls.reset()
	before := f.calls.Load()
	gateCalls.Store(0)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if n, err := file.WriteAt(ctx, []byte("late EAGAIN is not a safe begin retry"), 0); !errors.Is(err, syscall.EAGAIN) || n != 0 {
		t.Fatalf("fresh issuer failure n=%d err=%v", n, err)
	}
	if gateCalls.Load() != 1 || signerCalls.Load() != 1 {
		t.Fatalf("fresh entry Gates=%d signer calls=%d, want one each", gateCalls.Load(), signerCalls.Load())
	}
	if leases.calls.Load() != 1 {
		t.Fatalf("late EAGAIN performed %d Acquire calls", leases.calls.Load())
	}
	calls.requireDirect(t, map[string]int{"direct.begin_prepare": 1})
	if got := f.calls.Load() - before; got != 0 {
		t.Fatalf("denied fresh issuer issued %d Data requests", got)
	}
	var want writerlease.Record
	select {
	case want = <-wantCleanup:
	default:
		t.Fatal("fresh issuer did not observe the one acquired lease")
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
		t.Fatalf("denied fresh issuer changed namespace: size=%d chunks=%d", entry.Size, len(entry.Chunks))
	}
}

func TestDirectBeginPrepareWithoutBatchIssuerKeepsSecondGate(t *testing.T) {
	var gates atomic.Int32
	f := newDirectFixtureConfigured(t, false, func(cfg *ServerConfig) {
		cfg.Gate = func(context.Context) error {
			gates.Add(1)
			return nil
		}
	}, "raw")
	client, calls := newBeginPrepareClient(t, f, nil)
	file := publishCommitFile(t, client, "scalar-issuer-keeps-gate")
	defer func() {
		if err := file.Close(t.Context()); err != nil {
			t.Errorf("close scalar-issuer file: %v", err)
		}
	}()
	body := []byte("scalar signing retains its original fresh admission")
	calls.reset()
	gates.Store(0)
	prepared, err := file.beginPrepare(t.Context(), body)
	if err != nil || prepared.BeginPrepareStatus != beginPreparePrepared || prepared.Direct == nil || prepared.Object == nil {
		t.Fatalf("begin/prepare without batch issuer: reply=%+v err=%v", prepared, err)
	}
	if got := gates.Load(); got != 2 {
		t.Fatalf("scalar issuer fresh Gate calls=%d, want entry plus retained second Gate", got)
	}
	abortCleanupPlan(t, file, *prepared.Direct)
	calls.requireDirect(t, map[string]int{"direct.begin_prepare": 1, "direct.abort": 1})
}

func TestDirectBeginPrepareExistingCanonicalWithGenerationIssuerStillGates(t *testing.T) {
	var gates, signers atomic.Int32
	f := newDirectFixtureConfigured(t, false, func(cfg *ServerConfig) {
		cfg.Gate = func(context.Context) error {
			gates.Add(1)
			return nil
		}
		cfg.IssueBatchAtGeneration = func(context.Context, string, []cluster.Grant) ([]cluster.Credentials, error) {
			signers.Add(1)
			return nil, errors.New("canonical hit unexpectedly requested credentials")
		}
	}, "raw")
	client, calls := newBeginPrepareClient(t, f, nil)
	file := publishCommitFile(t, client, "canonical-generation-gate")
	defer func() {
		if err := file.Close(t.Context()); err != nil {
			t.Errorf("close canonical-generation file: %v", err)
		}
	}()
	body := bytes.Repeat([]byte{'c'}, 256)
	seedBeginData(t, f, file, body)
	gates.Store(0)
	signers.Store(0)
	calls.reset()
	prepared, err := file.beginPrepare(t.Context(), body)
	if err != nil || prepared.BeginPrepareStatus != beginPreparePrepared || prepared.Direct == nil || prepared.Object == nil || !prepared.Object.Existing {
		t.Fatalf("canonical generation-bound reply=%+v err=%v", prepared, err)
	}
	if gates.Load() != 2 || signers.Load() != 0 {
		t.Fatalf("canonical fresh gates=%d signers=%d, want entry plus post-prepare Gate and no signer", gates.Load(), signers.Load())
	}
	abortCleanupPlan(t, file, *prepared.Direct)
	calls.requireDirect(t, map[string]int{"direct.begin_prepare": 1, "direct.abort": 1})
}

func TestDirectBeginPrepareCanonicalPostGateFailureReleasesExactPlan(t *testing.T) {
	leases := newBeginBlockedLeases(false)
	var armed atomic.Bool
	var gates, signers atomic.Int32
	wantCleanup := make(chan writerlease.Record, 1)
	f := newDirectFixtureConfigs(t, false, func(cfg *ServerConfig) {
		cfg.Leases, cfg.MaxPlans = leases, 1
		cfg.Gate = func(context.Context) error {
			if !armed.Load() {
				return nil
			}
			if gates.Add(1) == 2 {
				leases.mu.Lock()
				if len(leases.records) == 1 {
					for _, record := range leases.records {
						wantCleanup <- record
					}
				}
				leases.mu.Unlock()
				return syscall.EAGAIN
			}
			return nil
		}
		cfg.IssueBatchAtGeneration = func(context.Context, string, []cluster.Grant) ([]cluster.Credentials, error) {
			signers.Add(1)
			return nil, errors.New("rejected canonical plan requested credentials")
		}
	}, func(cfg *clusterstore.Config) {
		cfg.MaxListEntries = 1
	}, "raw")
	t.Cleanup(leases.resume)
	t.Cleanup(leases.resumeAcquire)
	client, calls := newBeginPrepareClient(t, f, nil)
	file := publishCommitFile(t, client, "canonical-post-gate-failure")
	body := bytes.Repeat([]byte{'p'}, 256)
	seedBeginData(t, f, file, body)
	before := publishCommitSnapshot(t, f, file.Inode())
	calls.reset()
	dataBefore := f.calls.Load()
	gates.Store(0)
	armed.Store(true)
	if n, err := file.WriteAt(t.Context(), body, 0); !errors.Is(err, syscall.EAGAIN) || n != 0 {
		t.Fatalf("canonical post-prepare Gate n=%d err=%v", n, err)
	}
	armed.Store(false)
	if gates.Load() != 2 || signers.Load() != 0 || leases.calls.Load() != 1 {
		t.Fatalf("canonical rejected gates=%d signers=%d acquires=%d", gates.Load(), signers.Load(), leases.calls.Load())
	}
	if got := f.calls.Load() - dataBefore; got != 0 {
		t.Fatalf("canonical post-prepare Gate failure issued %d Data requests", got)
	}
	calls.requireDirect(t, map[string]int{"direct.begin_prepare": 1})
	var want writerlease.Record
	select {
	case want = <-wantCleanup:
	default:
		t.Fatal("canonical post-prepare Gate did not observe the acquired lease")
	}
	cleanup := nextCleanupBatch(t, leases.cleanupBatchLeases)
	if len(cleanup.records) != 1 || !reflect.DeepEqual(cleanup.records[0], want) {
		t.Fatalf("canonical post-prepare cleanup changed token: got=%+v want=%+v", cleanup.records, want)
	}
	waitCleanupTasks(t, f.server)
	assertBeginDrained(t, f.server)
	after := publishCommitSnapshot(t, f, file.Inode())
	if !reflect.DeepEqual(after, before) {
		t.Fatalf("canonical post-prepare Gate changed namespace: before=%+v after=%+v", before, after)
	}
	// The single-entry placement budget proves the failed private reservation
	// was released rather than merely hidden behind extra capacity.
	retried, err := file.beginPrepare(t.Context(), body)
	if err != nil || retried.BeginPrepareStatus != beginPreparePrepared || retried.Direct == nil || retried.Object == nil {
		t.Fatalf("canonical retry after Gate cleanup: reply=%+v err=%v", retried, err)
	}
	abortCleanupPlan(t, file, *retried.Direct)
}

func TestDirectBeginPreparePlainBatchIssuerKeepsSecondGate(t *testing.T) {
	var gates, signers atomic.Int32
	f := newDirectFixtureConfigured(t, false, func(cfg *ServerConfig) {
		cfg.Gate = func(context.Context) error {
			gates.Add(1)
			return nil
		}
		cfg.IssueBatch = func(_ context.Context, _ string, grants []cluster.Grant) ([]cluster.Credentials, error) {
			signers.Add(1)
			return make([]cluster.Credentials, len(grants)), nil
		}
	}, "raw")
	gates.Store(0)
	client, calls := newBeginPrepareClient(t, f, nil)
	file := publishCommitFile(t, client, "plain-batch-keeps-gate")
	gates.Store(0)
	defer func() {
		if err := file.Close(t.Context()); err != nil {
			t.Errorf("close plain-batch file: %v", err)
		}
	}()
	body := []byte("plain batch signing cannot prove the Files generation")
	prepared, err := file.beginPrepare(t.Context(), body)
	if err != nil || prepared.BeginPrepareStatus != beginPreparePrepared || prepared.Direct == nil || prepared.Object == nil {
		t.Fatalf("plain batch begin/prepare: reply=%+v err=%v", prepared, err)
	}
	if gates.Load() != 2 || signers.Load() != 1 {
		t.Fatalf("plain batch fresh gates=%d signers=%d, want historical second Gate", gates.Load(), signers.Load())
	}
	abortCleanupPlan(t, file, *prepared.Direct)
	calls.requireDirect(t, map[string]int{"direct.begin_prepare": 1, "direct.abort": 1})
}

func TestDirectBeginPreparePlainSecondGateFailureNeverRetries(t *testing.T) {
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
		cfg.IssueBatch = func(context.Context, string, []cluster.Grant) ([]cluster.Credentials, error) {
			return nil, errors.New("denied plain second Gate unexpectedly signed")
		}
	}, "raw")
	server = f.server
	t.Cleanup(leases.resume)
	t.Cleanup(leases.resumeAcquire)
	client, calls := newBeginPrepareClient(t, f, nil)
	file := publishCommitFile(t, client, "plain-second-fresh-gate")
	calls.reset()
	before := f.calls.Load()
	armed.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if n, err := file.WriteAt(ctx, []byte("late EAGAIN is not a safe begin retry"), 0); !errors.Is(err, syscall.EAGAIN) || n != 0 {
		t.Fatalf("plain second Gate failure n=%d err=%v", n, err)
	}
	armed.Store(false)
	if gateCalls.Load() != 2 || !unlocked.Load() {
		t.Fatalf("plain fresh Gates=%d state-unlocked=%t", gateCalls.Load(), unlocked.Load())
	}
	if leases.calls.Load() != 1 {
		t.Fatalf("late EAGAIN performed %d Acquire calls", leases.calls.Load())
	}
	calls.requireDirect(t, map[string]int{"direct.begin_prepare": 1})
	if got := f.calls.Load() - before; got != 0 {
		t.Fatalf("denied plain second Gate issued %d Data requests", got)
	}
	var want writerlease.Record
	select {
	case want = <-wantCleanup:
	default:
		t.Fatal("plain second fresh Gate did not observe the one acquired lease")
	}
	cleanup := nextCleanupBatch(t, leases.cleanupBatchLeases)
	if len(cleanup.records) != 1 || !reflect.DeepEqual(cleanup.records[0], want) {
		t.Fatalf("plain cleanup changed acquired token: got=%+v want=%+v", cleanup.records, want)
	}
	waitCleanupTasks(t, server)
	assertBeginDrained(t, server)
	server.mu.Lock()
	remaining, permits := len(server.leases), len(server.cleanupSlots)
	server.mu.Unlock()
	if remaining != 0 || permits != 0 || leases.scalars.Load() != 0 {
		t.Fatalf("plain failed combined ownership leaked: leases=%d permits=%d scalar=%d", remaining, permits, leases.scalars.Load())
	}
	if entry := publishCommitSnapshot(t, f, file.Inode()); entry.Size != 0 || len(entry.Chunks) != 0 {
		t.Fatalf("denied plain second Gate changed namespace: size=%d chunks=%d", entry.Size, len(entry.Chunks))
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

func TestDirectBeginPrepareFullWindowCapabilityCannotChangeOnReconnect(t *testing.T) {
	for _, initial := range []bool{false, true} {
		f := newReconnectFixture(t, func(v *VolumeInfo, _ *ClientConfig) { v.BeginPrepareFullWindow = initial })
		v := *f.volume.Load()
		v.BeginPrepareFullWindow = !initial
		f.volume.Store(&v)
		f.disconnect()
		if _, err := f.client.GetAttr(t.Context(), 1); !errors.Is(err, syscall.ESTALE) {
			t.Fatalf("begin_prepare_full_window capability %t->%t accepted: %v", initial, !initial, err)
		}
		if f.client.connectionGeneration() != 1 || f.client.info.BeginPrepareFullWindow != initial {
			t.Fatal("incompatible reconnect changed accepted aligned-window capability")
		}
	}
}
