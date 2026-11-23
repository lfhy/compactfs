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

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
)

// A rejected uncommitted plan should not prevent a fresh plan until TTL.
// Exercise the real HTTP handler on both sides of its second authority gate.
func TestHTTPRevokedWritePlanReleasesCapacity(t *testing.T) {
	for _, atSecondGate := range []bool{false, true} {
		name := "before-second-gate"
		if atSecondGate {
			name = "after-second-gate"
		}
		t.Run(name, func(t *testing.T) {
			f := newDirectFixture(t, false, "raw")
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			data, err := f.client.CreateData(ctx, 1, "capacity", 0)
			if err != nil {
				t.Fatal(err)
			}
			old := []byte("original")
			if _, err := data.WriteAt(ctx, old, 0); err != nil {
				t.Fatal(err)
			}
			other, err := f.peer.OpenData(ctx, data.Inode())
			if err != nil {
				t.Fatal(err)
			}
			peer := other.(*File)
			f.server.mu.Lock()
			f.server.cfg.MaxPlans = 1
			f.server.mu.Unlock()
			stale := []byte("obsolete")
			p := epochWritePlan(t, ctx, data.(*File), stale)
			q := request{Size: int64(len(stale)), Hash: chunk.Hash(stale)}
			if _, err := peer.call(ctx, "write.plan", q); !errors.Is(err, syscall.EAGAIN) {
				t.Fatalf("existing plan must use the only slot: %v", err)
			}

			var bodyCloser func() orderedUploadResult
			if !atSecondGate {
				body, result := startOrderedUpload(t, f, p, stale)
				bodyCloser = func() orderedUploadResult { return finishOrderedUpload(t, body, result, stale) }
			} else {
				entered, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				unblock := func() { once.Do(func() { close(release) }) }
				defer unblock()
				var calls atomic.Int64
				f.server.cfg.Gate = func(ctx context.Context) error {
					if ctx.Value(epochGateKey{}) != nil && calls.Add(1) == 2 {
						close(entered)
						select {
						case <-release:
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					return nil
				}
				h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					f.server.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), epochGateKey{}, true)))
				}))
				t.Cleanup(h.Close)
				result := make(chan epochHTTPResult, 1)
				go func() { result <- epochHTTPUpload(ctx, f.client.http, h.URL, p, stale, "capacity-gate") }()
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal("upload did not reach the second gate")
				}
				bodyCloser = func() orderedUploadResult {
					unblock()
					select {
					case got := <-result:
						return orderedUploadResult{status: got.status, body: got.body, err: got.err}
					case <-ctx.Done():
						t.Fatal("gated upload did not return")
						return orderedUploadResult{}
					}
				}
			}

			lease, err := peer.call(ctx, "direct.begin", request{Size: int64(len(stale))})
			if err != nil || lease.Direct == nil {
				t.Fatalf("direct.begin present=%t err=%v", lease.Direct != nil, err)
			}
			if _, err := peer.call(ctx, "direct.abort", request{Lease: lease.Direct.ID}); err != nil {
				t.Fatal(err)
			}
			got := bodyCloser()
			if got.err != nil || got.status != http.StatusGone {
				t.Fatalf("revoked upload status=%d err=%v", got.status, got.err)
			}
			f.server.mu.Lock()
			_, retained := f.server.plans[p.ID]
			remaining := len(f.server.plans)
			f.server.mu.Unlock()
			if retained || remaining != 0 || f.server.pendingPlans.Load() != 0 {
				t.Fatalf("rejected plan retained capacity: present=%t plans=%d pending=%d", retained, remaining, f.server.pendingPlans.Load())
			}
			fresh, err := peer.call(ctx, "write.plan", q)
			if err != nil || fresh.Plan == nil {
				t.Fatalf("fresh write plan could not reuse slot: present=%t err=%v", fresh.Plan != nil, err)
			}
			checkEpochContents(t, ctx, peer, old)
			response, err := f.peer.transfer(ctx, *fresh.Plan, stale)
			if err != nil {
				t.Fatalf("fresh plan transfer: %v", err)
			}
			var ack reply
			if err := json.Unmarshal(response, &ack); err != nil || ack.err() != nil || ack.N != len(stale) {
				t.Fatalf("fresh plan ack n=%d err=%v parse=%v", ack.N, ack.err(), err)
			}
			checkEpochContents(t, ctx, peer, stale)
		})
	}
}

func TestHTTPRevokedWritePlanDoesNotDeleteReplacement(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	data, err := f.client.CreateData(ctx, 1, "plan-identity", 0)
	if err != nil {
		t.Fatal(err)
	}
	other, err := f.peer.OpenData(ctx, data.Inode())
	if err != nil {
		t.Fatal(err)
	}
	peer := other.(*File)
	stale := []byte("obsolete")
	p := epochWritePlan(t, ctx, data.(*File), stale)
	body, result := startOrderedUpload(t, f, p, stale)
	lease, err := peer.call(ctx, "direct.begin", request{Size: int64(len(stale))})
	if err != nil || lease.Direct == nil {
		t.Fatalf("direct.begin present=%t err=%v", lease.Direct != nil, err)
	}
	if _, err := peer.call(ctx, "direct.abort", request{Lease: lease.Direct.ID}); err != nil {
		t.Fatal(err)
	}
	f.server.mu.Lock()
	original := f.server.plans[p.ID]
	if original == nil {
		f.server.mu.Unlock()
		t.Fatal("original plan disappeared before identity substitution")
	}
	replacement := &transferPlan{plan: original.plan, file: original.file, session: original.session, handle: original.handle, writeEpoch: original.writeEpoch}
	f.server.plans[p.ID] = replacement
	f.server.mu.Unlock()
	got := finishOrderedUpload(t, body, result, stale)
	if got.status != http.StatusGone {
		t.Fatalf("replaced plan status=%d, want 410", got.status)
	}
	f.server.mu.Lock()
	kept := f.server.plans[p.ID] == replacement
	if kept {
		delete(f.server.plans, p.ID)
	}
	f.server.mu.Unlock()
	if !kept {
		t.Fatal("revoking old plan deleted the different current plan")
	}
}

// A completed write retained due to canceled consume remains replayable even
// after its epoch changes. Its slot cannot be reused at the cost of losing ACK.
func TestHTTPCompletedWritePlanKeepsCapacityForAck(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	data, err := f.client.CreateData(ctx, 1, "completed-capacity", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := data.WriteAt(ctx, []byte("base"), 0); err != nil {
		t.Fatal(err)
	}
	other, err := f.peer.OpenData(ctx, data.Inode())
	if err != nil {
		t.Fatal(err)
	}
	peer := other.(*File)
	f.server.mu.Lock()
	f.server.cfg.MaxPlans = 1
	f.server.mu.Unlock()
	oldWrite := []byte("old!")
	p := epochWritePlan(t, ctx, data.(*File), oldWrite)
	entered, release, handlerDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	stopRequest := make(chan context.CancelFunc, 1)
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(cluster.HeaderRequestID) != "capacity-lost-ack" {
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
	go func() { first <- epochHTTPUpload(ctx, f.client.http, h.URL, p, oldWrite, "capacity-lost-ack") }()
	var stop context.CancelFunc
	select {
	case stop = <-stopRequest:
	case <-ctx.Done():
		t.Fatal("HTTP request did not reach server")
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("write did not reach ACK")
	}
	stop()
	unblock()
	select {
	case <-handlerDone:
	case <-ctx.Done():
		t.Fatal("canceled HTTP handler did not finish")
	}
	select {
	case got := <-first:
		if got.err == nil && got.status == http.StatusOK {
			t.Fatal("first acknowledgement was not lost")
		}
	case <-ctx.Done():
		t.Fatal("first HTTP request did not finish")
	}
	newWrite := []byte("new!")
	if _, err := peer.WriteAt(ctx, newWrite, 0); err != nil {
		t.Fatal(err)
	}
	q := request{Size: int64(len(oldWrite)), Hash: chunk.Hash(oldWrite)}
	if _, err := peer.call(ctx, "write.plan", q); !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("completed plan lost its replay slot: %v", err)
	}
	retryID := "capacity-replay-ack"
	got := epochHTTPUpload(ctx, f.client.http, h.URL, p, oldWrite, retryID)
	if got.err != nil || got.status != http.StatusOK {
		t.Fatalf("completed ACK retry status=%d err=%v", got.status, got.err)
	}
	proof := []byte(p.ID + "\n" + retryID + "\n" + string(got.body))
	if err := cluster.VerifyReceipt(p.Credentials.SecretAccessKey, proof, got.header.Get("X-Compactfs-Ack")); err != nil {
		t.Fatalf("replayed ACK signature: %v", err)
	}
	var ack reply
	if err := json.Unmarshal(got.body, &ack); err != nil || ack.err() != nil || ack.N != len(oldWrite) {
		t.Fatalf("replayed ACK n=%d err=%v parse=%v", ack.N, ack.err(), err)
	}
	checkEpochContents(t, ctx, peer, newWrite)
}
