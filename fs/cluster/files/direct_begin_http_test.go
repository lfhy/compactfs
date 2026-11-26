package files

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/core"
)

type beginHTTPContextKey struct{}

// Only the authenticated transfer request receives this context marker. RPCs
// keep using the same Gate without participating in the test's HTTP phases.
type beginHTTPGate struct {
	phase                        int32
	failWake                     bool
	calls                        atomic.Int32
	entered, proceed             chan struct{}
	woke, proceedAfterWake       chan struct{}
	proceedOnce, proceedWakeOnce sync.Once
}

func newBeginHTTPGate(phase int32, failWake bool) *beginHTTPGate {
	return &beginHTTPGate{phase: phase, failWake: failWake, entered: make(chan struct{}), proceed: make(chan struct{}), woke: make(chan struct{}), proceedAfterWake: make(chan struct{})}
}

func (g *beginHTTPGate) resume() { g.proceedOnce.Do(func() { close(g.proceed) }) }
func (g *beginHTTPGate) resumeWake() {
	g.proceedWakeOnce.Do(func() { close(g.proceedAfterWake) })
}

func (g *beginHTTPGate) check(ctx context.Context) error {
	if ctx.Value(beginHTTPContextKey{}) == nil {
		return nil
	}
	n := g.calls.Add(1)
	if n == g.phase {
		close(g.entered)
		if g.phase == 2 {
			select {
			case <-g.proceed:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	if n == g.phase+1 {
		close(g.woke)
		select {
		case <-g.proceedAfterWake:
		case <-ctx.Done():
			return ctx.Err()
		}
		if g.failWake {
			return errors.New("injected authority failure after pending begin")
		}
	}
	return nil
}

type beginHTTPWriteCounter struct {
	core.DataFile
	externalFile
	writes atomic.Int32
}

func (f *beginHTTPWriteCounter) WriteAt(ctx context.Context, p []byte, off int64) (int, error) {
	f.writes.Add(1)
	return f.DataFile.WriteAt(ctx, p, off)
}

func countBeginHTTPWrites(t *testing.T, s *Server, file *File) (*sharedFile, *beginHTTPWriteCounter) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	shared := s.files[file.Inode()]
	external, ok := shared.file.(externalFile)
	if !ok {
		t.Fatal("fixture file lacks external operations")
	}
	counter := &beginHTTPWriteCounter{DataFile: shared.file, externalFile: external}
	shared.file = counter
	return shared, counter
}

func awaitBeginHTTP(t *testing.T, done <-chan epochHTTPResult) epochHTTPResult {
	t.Helper()
	select {
	case got := <-done:
		return got
	case <-time.After(3 * time.Second):
		t.Fatal("authenticated HTTP request did not finish")
		return epochHTTPResult{}
	}
}

func awaitBeginHTTPSignal(t *testing.T, signal <-chan struct{}, message string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(3 * time.Second):
		t.Fatal(message)
	}
}

func checkBeginHTTPAck(t *testing.T, p *plan, requestID string, got epochHTTPResult, size int) {
	t.Helper()
	if got.err != nil || got.status != http.StatusOK {
		t.Fatalf("HTTP acknowledgement status=%d err=%v", got.status, got.err)
	}
	proof := []byte(p.ID + "\n" + requestID + "\n" + string(got.body))
	if err := cluster.VerifyReceipt(p.Credentials.SecretAccessKey, proof, got.header.Get("X-Compactfs-Ack")); err != nil {
		t.Fatalf("HTTP acknowledgement signature: %v", err)
	}
	var ack reply
	if err := json.Unmarshal(got.body, &ack); err != nil || ack.err() != nil || ack.N != size {
		t.Fatalf("HTTP acknowledgement n=%d err=%v parse=%v", ack.N, ack.err(), err)
	}
}

// A single already admitted, signed PUT waits through pending begin. Success
// invalidates its old epoch; failure lets that same request continue. Both
// state admissions must repeat the authority check after the pending owner.
func TestDirectBeginPendingHTTPAdmission(t *testing.T) {
	for _, phase := range []struct {
		name string
		gate int32
	}{{"first-state-gate", 1}, {"final-state-gate", 2}} {
		for _, outcome := range []string{"success", "failure", "failure-then-authority-error"} {
			t.Run(phase.name+"/"+outcome, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				gate := newBeginHTTPGate(phase.gate, outcome == "failure-then-authority-error")
				defer gate.resume()
				defer gate.resumeWake()
				leases := newBeginBlockedLeases(false)
				f := newDirectFixtureConfigured(t, false, func(cfg *ServerConfig) {
					cfg.Leases, cfg.MaxPlans, cfg.Gate = leases, 8, gate.check
				}, "raw")
				t.Cleanup(leases.resume)
				t.Cleanup(leases.resumeAcquire)
				file := beginFile(t, f.client, "pending-http")
				original, payload := []byte("base"), []byte("http")
				seedBeginData(t, f, file, original)
				p := epochWritePlan(t, ctx, file, payload)
				shared, counter := countBeginHTTPWrites(t, f.server, file)
				f.server.mu.Lock()
				oldEpoch, saved := shared.writeEpoch, f.server.plans[p.ID]
				f.server.mu.Unlock()
				var requests atomic.Int32
				h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					requests.Add(1)
					f.server.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), beginHTTPContextKey{}, true)))
				}))
				t.Cleanup(h.Close)
				done := make(chan epochHTTPResult, 1)
				startHTTP := func() {
					go func() { done <- epochHTTPUpload(ctx, f.client.http, h.URL, p, payload, "pending-http") }()
				}
				if phase.gate == 2 {
					startHTTP()
					awaitBeginHTTPSignal(t, gate.entered, "HTTP request did not reach its final authority gate")
				}
				leases.armed.Store(true)
				q := request{Size: 1}
				if outcome != "success" {
					q.GrantFormat = 999
				}
				beginDone := startBeginRPC(ctx, file, "direct.begin", q)
				awaitBeginAcquire(t, leases)
				if phase.gate == 1 {
					startHTTP()
					awaitBeginHTTPSignal(t, gate.entered, "HTTP request did not reach its initial authority gate")
				} else {
					gate.resume()
				}
				// t.mu proves that the real server admitted this request rather
				// than merely leaving a client goroutine waiting to be scheduled.
				deadline := time.Now().Add(3 * time.Second)
				for saved.mu.TryLock() {
					saved.mu.Unlock()
					if time.Now().After(deadline) {
						t.Fatal("HTTP request did not acquire its saved plan")
					}
					time.Sleep(time.Millisecond)
				}
				select {
				case got := <-done:
					t.Fatalf("pending begin prematurely completed HTTP status=%d err=%v", got.status, got.err)
				case <-time.After(50 * time.Millisecond):
				}
				if counter.writes.Load() != 0 {
					t.Fatal("HTTP wrote while the begin was still pending")
				}
				leases.resumeAcquire()
				begun := awaitBeginRPC(t, beginDone)
				if outcome == "success" {
					if begun.err != nil || begun.reply.Direct == nil {
						t.Fatalf("direct.begin publication: plan=%t err=%v", begun.reply.Direct != nil, begun.err)
					}
				} else if !errors.Is(begun.err, syscall.EPROTONOSUPPORT) {
					t.Fatalf("failed begin: %v", begun.err)
				}
				awaitBeginHTTPSignal(t, gate.woke, "HTTP request did not recheck authority after pending begin")
				assertBeginDrained(t, f.server)
				f.server.mu.Lock()
				retained, sameEpoch := f.server.plans[p.ID] == saved, shared.writeEpoch == oldEpoch
				f.server.mu.Unlock()
				if !retained || sameEpoch != (outcome != "success") {
					t.Fatalf("begin changed saved HTTP ownership: retained=%t sameEpoch=%t outcome=%s", retained, sameEpoch, outcome)
				}
				if counter.writes.Load() != 0 {
					t.Fatal("HTTP wrote before its repeated authority check completed")
				}
				gate.resumeWake()
				got := awaitBeginHTTP(t, done)
				wantStatus, wantWrites := http.StatusGone, int32(0)
				wantContents := original
				if outcome == "failure" {
					wantStatus, wantWrites, wantContents = http.StatusOK, 1, payload
					checkBeginHTTPAck(t, p, "pending-http", got, len(payload))
				} else if outcome == "failure-then-authority-error" {
					wantStatus = http.StatusServiceUnavailable
				}
				if got.err != nil || got.status != wantStatus || counter.writes.Load() != wantWrites || requests.Load() != 1 {
					t.Fatalf("single HTTP request: status=%d want=%d writes=%d want=%d requests=%d err=%v", got.status, wantStatus, counter.writes.Load(), wantWrites, requests.Load(), got.err)
				}
				f.server.mu.Lock()
				retained = f.server.plans[p.ID] == saved
				f.server.mu.Unlock()
				if retained != (outcome == "failure-then-authority-error") {
					t.Fatalf("HTTP plan retention after outcome %s: %t", outcome, retained)
				}
				if begun.reply.Direct != nil {
					abortCleanupPlan(t, file, *begun.reply.Direct)
				}
				checkEpochContents(t, ctx, file, wantContents)
			})
		}
	}
}

func TestDirectBeginPendingHTTPCompletedAckDoesNotWaitOrRewrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	leases := newBeginBlockedLeases(false)
	f := beginFixture(t, leases, 8)
	file := beginFile(t, f.client, "pending-completed-http")
	seedBeginData(t, f, file, []byte("base"))
	payload := []byte("done")
	p := epochWritePlan(t, ctx, file, payload)
	shared, counter := countBeginHTTPWrites(t, f.server, file)
	entered, release, handlerDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	stopRequest := make(chan context.CancelFunc, 1)
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	var requests atomic.Int32
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Header.Get(cluster.HeaderRequestID) != "first-pending-ack" {
			f.server.ServeHTTP(w, r)
			return
		}
		requestCtx, stop := context.WithCancel(r.Context())
		stopRequest <- stop
		defer close(handlerDone)
		defer stop()
		f.server.ServeHTTP(&heldAckWriter{ResponseWriter: w, entered: entered, release: release}, r.WithContext(requestCtx))
	}))
	t.Cleanup(h.Close)
	first := make(chan epochHTTPResult, 1)
	go func() { first <- epochHTTPUpload(ctx, f.client.http, h.URL, p, payload, "first-pending-ack") }()
	var stop context.CancelFunc
	select {
	case stop = <-stopRequest:
	case <-ctx.Done():
		t.Fatal("initial HTTP request did not reach server")
	}
	awaitBeginHTTPSignal(t, entered, "initial HTTP request did not reach completed acknowledgement")
	stop()
	unblock()
	awaitBeginHTTPSignal(t, handlerDone, "canceled HTTP acknowledgement handler did not finish")
	if got := awaitBeginHTTP(t, first); got.err == nil && got.status == http.StatusOK {
		t.Fatal("initial HTTP acknowledgement was not lost")
	}
	f.server.mu.Lock()
	saved, epoch := f.server.plans[p.ID], shared.writeEpoch
	f.server.mu.Unlock()
	if saved == nil {
		t.Fatal("canceled consume lost the completed HTTP result")
	}
	saved.mu.Lock()
	completed := saved.done
	saved.mu.Unlock()
	if !completed || counter.writes.Load() != 1 {
		t.Fatal("initial HTTP request did not complete exactly one WriteAt")
	}
	leases.armed.Store(true)
	beginDone := startBeginRPC(ctx, file, "direct.begin", request{Size: 1})
	awaitBeginAcquire(t, leases)
	replayCtx, cancelReplay := context.WithTimeout(ctx, time.Second)
	defer cancelReplay()
	got := epochHTTPUpload(replayCtx, f.client.http, h.URL, p, payload, "replay-pending-ack")
	checkBeginHTTPAck(t, p, "replay-pending-ack", got, len(payload))
	f.server.mu.Lock()
	pending := shared.pendingBegin != nil && f.server.pendingBegins == 1
	retained := f.server.plans[p.ID] == saved && shared.writeEpoch == epoch
	f.server.mu.Unlock()
	if !pending || !retained || counter.writes.Load() != 1 || requests.Load() != 2 {
		t.Fatalf("completed replay while pending: pending=%t retained=%t writes=%d requests=%d", pending, retained, counter.writes.Load(), requests.Load())
	}
	leases.resumeAcquire()
	begun := awaitBeginRPC(t, beginDone)
	if begun.err != nil || begun.reply.Direct == nil {
		t.Fatalf("direct.begin after completed replay: plan=%t err=%v", begun.reply.Direct != nil, begun.err)
	}
	assertBeginDrained(t, f.server)
	abortCleanupPlan(t, file, *begun.reply.Direct)
	checkEpochContents(t, ctx, file, payload)
}

func TestDirectBeginPendingHTTPCancelPreservesPlanForExplicitRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	leases := newBeginBlockedLeases(false)
	f := beginFixture(t, leases, 8)
	file := beginFile(t, f.client, "cancel-pending-http")
	payload := []byte("http")
	p := epochWritePlan(t, ctx, file, payload)
	shared, counter := countBeginHTTPWrites(t, f.server, file)
	f.server.mu.Lock()
	saved, epoch := f.server.plans[p.ID], shared.writeEpoch
	f.server.mu.Unlock()
	leases.armed.Store(true)
	beginDone := startBeginRPC(ctx, file, "direct.begin", request{Size: 1, GrantFormat: 999})
	acquired := awaitBeginAcquire(t, leases)
	requestDone := make(chan struct{})
	var requests atomic.Int32
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Header.Get(cluster.HeaderRequestID) == "cancel-pending-http" {
			defer close(requestDone)
		}
		f.server.ServeHTTP(w, r)
	}))
	t.Cleanup(h.Close)
	httpCtx, cancelHTTP := context.WithCancel(ctx)
	defer cancelHTTP()
	done := make(chan epochHTTPResult, 1)
	go func() { done <- epochHTTPUpload(httpCtx, f.client.http, h.URL, p, payload, "cancel-pending-http") }()
	deadline := time.Now().Add(3 * time.Second)
	for saved.mu.TryLock() {
		saved.mu.Unlock()
		if time.Now().After(deadline) {
			t.Fatal("cancelable HTTP request did not acquire its saved plan")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case got := <-done:
		t.Fatalf("pending HTTP request returned before cancellation: status=%d err=%v", got.status, got.err)
	case <-time.After(50 * time.Millisecond):
	}
	cancelHTTP()
	select {
	case got := <-done:
		if !errors.Is(got.err, context.Canceled) {
			t.Fatalf("canceled HTTP request: %v", got.err)
		}
	case <-time.After(time.Second):
		t.Fatal("HTTP cancellation waited for pending durable Acquire")
	}
	select {
	case <-requestDone:
	case <-time.After(time.Second):
		t.Fatal("server retained canceled HTTP request behind pending begin")
	}
	f.server.mu.Lock()
	retained := f.server.plans[p.ID] == saved && shared.writeEpoch == epoch
	pending := shared.pendingBegin != nil && f.server.pendingBegins == 1
	f.server.mu.Unlock()
	if !retained || !pending || counter.writes.Load() != 0 || requests.Load() != 1 {
		t.Fatalf("HTTP cancellation changed ownership: retained=%t pending=%t writes=%d requests=%d", retained, pending, counter.writes.Load(), requests.Load())
	}
	saved.mu.Lock()
	completed := saved.done
	saved.mu.Unlock()
	if completed {
		t.Fatal("canceled pending HTTP request manufactured a completed result")
	}
	leases.resumeAcquire()
	if begun := awaitBeginRPC(t, beginDone); !errors.Is(begun.err, syscall.EPROTONOSUPPORT) {
		t.Fatalf("failed begin after HTTP cancellation: %v", begun.err)
	}
	assertBeginDrained(t, f.server)
	call := nextCleanupBatch(t, leases.cleanupBatchLeases)
	if len(call.records) != 1 || call.records[0].ID != acquired.ID {
		t.Fatal("failed begin did not clean its exact durable record")
	}
	waitCleanupTasks(t, f.server)
	f.server.mu.Lock()
	retained = f.server.plans[p.ID] == saved && shared.writeEpoch == epoch
	f.server.mu.Unlock()
	if !retained || counter.writes.Load() != 0 || requests.Load() != 1 || len(f.server.cleanupSlots) != 0 {
		t.Fatal("failed begin changed the canceled HTTP plan or replayed the request")
	}
	// This is an explicit second request, using the original saved credentials;
	// neither the HTTP client nor the pending-owner wake retried the canceled PUT.
	got := epochHTTPUpload(ctx, f.client.http, h.URL, p, payload, "manual-after-pending-cancel")
	checkBeginHTTPAck(t, p, "manual-after-pending-cancel", got, len(payload))
	if counter.writes.Load() != 1 || requests.Load() != 2 {
		t.Fatalf("explicit retry writes=%d requests=%d", counter.writes.Load(), requests.Load())
	}
	checkEpochContents(t, ctx, file, payload)
}
