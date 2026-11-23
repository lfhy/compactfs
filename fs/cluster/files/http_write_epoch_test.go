package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

func epochWritePlan(t *testing.T, ctx context.Context, f *File, data []byte) *plan {
	t.Helper()
	r, err := f.call(ctx, "write.plan", request{Size: int64(len(data)), Hash: chunk.Hash(data)})
	if err != nil || r.Plan == nil {
		t.Fatalf("write.plan: present=%t err=%v", r.Plan != nil, err)
	}
	return r.Plan
}

func checkEpochContents(t *testing.T, ctx context.Context, f *File, want []byte) {
	t.Helper()
	got := make([]byte, len(want))
	if n, err := f.ReadAt(ctx, got, 0); err != nil || n != len(want) || !bytes.Equal(got, want) {
		t.Fatalf("readback n=%d err=%v got=%q want=%q", n, err, got, want)
	}
}

func TestHTTPWriteEpochRejectsCompletedDirectWriteAndAppend(t *testing.T) {
	for _, appendWrite := range []bool{false, true} {
		t.Run(fmt.Sprintf("append=%t", appendWrite), func(t *testing.T) {
			f := newDirectFixture(t, false, "raw")
			ctx := context.Background()
			data, err := f.client.CreateData(ctx, 1, "late-http", 0)
			if err != nil {
				t.Fatal(err)
			}
			initial := []byte("before-direct")
			if _, err := data.WriteAt(ctx, initial, 0); err != nil {
				t.Fatal(err)
			}
			peerData, err := f.peer.OpenData(ctx, data.Inode())
			if err != nil {
				t.Fatal(err)
			}
			peer := peerData.(*File)
			stale := []byte("stale-update!")
			p := epochWritePlan(t, ctx, data.(*File), stale)
			body, result := startOrderedUpload(t, f, p, stale)
			want := []byte("fresh--direct")
			if appendWrite {
				tail := []byte("-append")
				if off, n, err := peer.Append(ctx, tail); err != nil || off != int64(len(initial)) || n != len(tail) {
					t.Fatalf("direct append off=%d n=%d err=%v", off, n, err)
				}
				want = append(append([]byte(nil), initial...), tail...)
			} else if n, err := peer.WriteAt(ctx, want, 0); err != nil || n != len(want) {
				t.Fatalf("direct write n=%d err=%v", n, err)
			}
			f.server.mu.Lock()
			remaining := len(f.server.leases)
			f.server.mu.Unlock()
			if remaining != 0 {
				t.Fatalf("direct commit retained %d local leases", remaining)
			}
			if got := finishOrderedUpload(t, body, result, stale); got.status != http.StatusGone {
				t.Fatalf("stale HTTP upload status=%d, want 410", got.status)
			}
			checkEpochContents(t, ctx, peer, want)
		})
	}
}

func TestHTTPWriteEpochRejectsLeaseTransitionDuringSigning(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	data, err := f.client.CreateData(ctx, 1, "signing-race", 0)
	if err != nil {
		t.Fatal(err)
	}
	peerData, err := f.peer.OpenData(ctx, data.Inode())
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	issuer := f.server.cfg.Authority
	f.server.cfg.Issue = func(ctx context.Context, principal string, grant cluster.Grant) (cluster.Credentials, error) {
		if grant.Operation == "file.write" {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return cluster.Credentials{}, ctx.Err()
			}
		}
		return issuer.Issue(principal, grant)
	}
	done := make(chan error, 1)
	go func() {
		_, err := data.(*File).call(ctx, "write.plan", request{Size: 1, Hash: chunk.Hash([]byte("x"))})
		done <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("write plan did not reach signing")
	}
	peer := peerData.(*File)
	lease, err := peer.call(ctx, "direct.begin", request{Size: 1})
	if err != nil || lease.Direct == nil {
		t.Fatalf("direct.begin present=%t err=%v", lease.Direct != nil, err)
	}
	if _, err := peer.call(ctx, "direct.abort", request{Lease: lease.Direct.ID}); err != nil {
		t.Fatal(err)
	}
	unblock()
	select {
	case err := <-done:
		if !errors.Is(err, syscall.ESTALE) {
			t.Fatalf("old signer published after released lease: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("signer did not return")
	}
	f.server.mu.Lock()
	plans, leases := len(f.server.plans), len(f.server.leases)
	f.server.mu.Unlock()
	if pending := f.server.pendingPlans.Load(); pending != 0 || plans != 0 || leases != 0 {
		t.Fatalf("resources after rejected signer: pending=%d plans=%d leases=%d", pending, plans, leases)
	}
}

func TestHTTPWriteEpochUnaffectedByUnrelatedOperations(t *testing.T) {
	for _, action := range []string{"none", "direct-read", "other-inode", "failed-begin", "failed-begin-after-acquire"} {
		t.Run(action, func(t *testing.T) {
			f := newDirectFixture(t, false, "raw")
			ctx := context.Background()
			data, err := f.client.CreateData(ctx, 1, "write-plan", 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := data.WriteAt(ctx, []byte("original"), 0); err != nil {
				t.Fatal(err)
			}
			peerData, err := f.peer.OpenData(ctx, data.Inode())
			if err != nil {
				t.Fatal(err)
			}
			peer := peerData.(*File)
			payload := []byte("updated!")
			p := epochWritePlan(t, ctx, data.(*File), payload)
			switch action {
			case "direct-read":
				if r, err := peer.call(ctx, "direct.read", request{Size: 1}); err != nil || r.Direct == nil {
					t.Fatalf("direct.read present=%t err=%v", r.Direct != nil, err)
				}
			case "other-inode":
				other, err := f.peer.CreateData(ctx, 1, "unrelated", 0)
				if err != nil {
					t.Fatal(err)
				}
				lease, err := other.(*File).call(ctx, "direct.begin", request{Size: 1})
				if err != nil || lease.Direct == nil {
					t.Fatalf("other direct.begin present=%t err=%v", lease.Direct != nil, err)
				}
				if _, err := other.(*File).call(ctx, "direct.abort", request{Lease: lease.Direct.ID}); err != nil {
					t.Fatal(err)
				}
			case "failed-begin", "failed-begin-after-acquire":
				var durable *testWriterLeases
				if action == "failed-begin-after-acquire" {
					durable = newTestWriterLeases()
					f.server.mu.Lock()
					f.server.cfg.Leases = durable
					f.server.mu.Unlock()
				}
				if _, err := peer.call(ctx, "direct.begin", request{Size: 1, GrantFormat: 999}); !errors.Is(err, syscall.EPROTONOSUPPORT) {
					t.Fatalf("invalid direct grant format: %v", err)
				}
				if durable != nil {
					f.server.releaseWG.Wait()
					durable.mu.Lock()
					records, released := len(durable.records), durable.releases
					durable.mu.Unlock()
					if records != 0 || released != 1 {
						t.Fatalf("failed direct signing: durable records=%d releases=%d", records, released)
					}
				}
				f.server.mu.Lock()
				leases := len(f.server.leases)
				f.server.mu.Unlock()
				if leases != 0 {
					t.Fatalf("failed begin retained %d leases", leases)
				}
			}
			ackBody, err := f.client.transfer(ctx, *p, payload)
			if err != nil {
				t.Fatalf("unrelated operation invalidated write: %v", err)
			}
			var ack reply
			if err := json.Unmarshal(ackBody, &ack); err != nil || ack.err() != nil || ack.N != len(payload) {
				t.Fatalf("ack n=%d err=%v parse=%v", ack.N, ack.err(), err)
			}
			checkEpochContents(t, ctx, peer, payload)
		})
	}
}

func TestHTTPWriteEpochRejectsAfterDirectLeaseExpiry(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	data, err := f.client.CreateData(ctx, 1, "expired-lease", 0)
	if err != nil {
		t.Fatal(err)
	}
	want := []byte("original")
	if _, err := data.WriteAt(ctx, want, 0); err != nil {
		t.Fatal(err)
	}
	other, err := f.peer.OpenData(ctx, data.Inode())
	if err != nil {
		t.Fatal(err)
	}
	peer := other.(*File)
	stale := []byte("obsolete")
	p := epochWritePlan(t, ctx, data.(*File), stale)
	// The old HTTP credential remains valid while a subsequently created
	// direct lease uses a shorter real deadline. The state lock also orders
	// this test-only configuration change after plan publication.
	f.server.mu.Lock()
	f.server.cfg.PlanTTL = 300 * time.Millisecond
	f.server.mu.Unlock()
	lease, err := peer.call(ctx, "direct.begin", request{Size: int64(len(want))})
	if err != nil || lease.Direct == nil {
		t.Fatalf("direct.begin present=%t err=%v", lease.Direct != nil, err)
	}
	if !lease.Direct.Expires.Before(p.Expires) {
		t.Fatalf("direct deadline %s must precede HTTP plan deadline %s", lease.Direct.Expires, p.Expires)
	}
	timer := time.NewTimer(time.Until(lease.Direct.Expires) + 20*time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		t.Fatal("direct lease did not expire")
	}
	f.server.mu.Lock()
	active := f.server.liveLease(f.server.files[data.Inode()])
	_, retained := f.server.leases[lease.Direct.ID]
	f.server.mu.Unlock()
	if active || retained {
		t.Fatal("expired direct lease was not retired")
	}
	if _, err := f.client.transfer(ctx, *p, stale); err == nil || err.Error() != "file transfer HTTP 410" {
		t.Fatalf("old HTTP plan after direct expiry: %v", err)
	}
	checkEpochContents(t, ctx, peer, want)
}

func TestHTTPReadPlanSurvivesDirectLeaseTransition(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	ctx := context.Background()
	data, err := f.client.CreateData(ctx, 1, "read-snapshot", 0)
	if err != nil {
		t.Fatal(err)
	}
	want := []byte("snapshot")
	if _, err := data.WriteAt(ctx, want, 0); err != nil {
		t.Fatal(err)
	}
	r, err := data.(*File).call(ctx, "read.plan", request{Size: int64(len(want))})
	if err != nil || r.Plan == nil {
		t.Fatalf("read.plan present=%t err=%v", r.Plan != nil, err)
	}
	lease, err := data.(*File).call(ctx, "direct.begin", request{Size: 1})
	if err != nil || lease.Direct == nil {
		t.Fatalf("direct.begin present=%t err=%v", lease.Direct != nil, err)
	}
	if _, err := data.(*File).call(ctx, "direct.abort", request{Lease: lease.Direct.ID}); err != nil {
		t.Fatal(err)
	}
	got, err := f.client.transfer(ctx, *r.Plan, nil)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("read snapshot got=%q err=%v", got, err)
	}
}

func TestHTTPReadPlanSigningSurvivesDirectLeaseTransition(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	data, err := f.client.CreateData(ctx, 1, "read-signing", 0)
	if err != nil {
		t.Fatal(err)
	}
	want := []byte("snapshot")
	if _, err := data.WriteAt(ctx, want, 0); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	issuer := f.server.cfg.Authority
	f.server.cfg.Issue = func(ctx context.Context, principal string, grant cluster.Grant) (cluster.Credentials, error) {
		if grant.Operation == "file.read" {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return cluster.Credentials{}, ctx.Err()
			}
		}
		return issuer.Issue(principal, grant)
	}
	type planResult struct {
		reply reply
		err   error
	}
	done := make(chan planResult, 1)
	go func() {
		r, err := data.(*File).call(ctx, "read.plan", request{Size: int64(len(want))})
		done <- planResult{reply: r, err: err}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("read plan did not reach signing")
	}
	lease, err := data.(*File).call(ctx, "direct.begin", request{Size: int64(len(want))})
	if err != nil || lease.Direct == nil {
		t.Fatalf("direct.begin present=%t err=%v", lease.Direct != nil, err)
	}
	if _, err := data.(*File).call(ctx, "direct.abort", request{Lease: lease.Direct.ID}); err != nil {
		t.Fatal(err)
	}
	unblock()
	var result planResult
	select {
	case result = <-done:
	case <-ctx.Done():
		t.Fatal("read signer did not finish")
	}
	if result.err != nil || result.reply.Plan == nil {
		t.Fatalf("read.plan present=%t err=%v", result.reply.Plan != nil, result.err)
	}
	got, err := f.client.transfer(ctx, *result.reply.Plan, nil)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("read snapshot got=%q err=%v", got, err)
	}
}

type epochGateKey struct{}

func TestHTTPWriteEpochRechecksAfterAuthorityGate(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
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
	data, err := f.client.CreateData(ctx, 1, "gate-transition", 0)
	if err != nil {
		t.Fatal(err)
	}
	want := []byte("original")
	if _, err := data.WriteAt(ctx, want, 0); err != nil {
		t.Fatal(err)
	}
	other, err := f.peer.OpenData(ctx, data.Inode())
	if err != nil {
		t.Fatal(err)
	}
	peer := other.(*File)
	stale := []byte("obsolete")
	p := epochWritePlan(t, ctx, data.(*File), stale)
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.server.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), epochGateKey{}, true)))
	}))
	t.Cleanup(h.Close)
	done := make(chan epochHTTPResult, 1)
	go func() { done <- epochHTTPUpload(ctx, f.client.http, h.URL, p, stale, "gate-transition") }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("HTTP transfer did not reach second authority gate")
	}
	lease, err := peer.call(ctx, "direct.begin", request{Size: int64(len(want))})
	if err != nil || lease.Direct == nil {
		t.Fatalf("direct.begin present=%t err=%v", lease.Direct != nil, err)
	}
	if _, err := peer.call(ctx, "direct.abort", request{Lease: lease.Direct.ID}); err != nil {
		t.Fatal(err)
	}
	unblock()
	select {
	case got := <-done:
		if got.err != nil || got.status != http.StatusGone {
			t.Fatalf("late HTTP transfer status=%d err=%v", got.status, got.err)
		}
	case <-ctx.Done():
		t.Fatal("late HTTP transfer did not finish")
	}
	checkEpochContents(t, ctx, peer, want)
}

func TestHTTPWriteEpochCloseAndReopenInode(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	ctx := context.Background()
	data, err := f.client.CreateData(ctx, 1, "reopen-epoch", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := data.WriteAt(ctx, []byte("original"), 0); err != nil {
		t.Fatal(err)
	}
	stale := []byte("obsolete")
	p := epochWritePlan(t, ctx, data.(*File), stale)
	body, result := startOrderedUpload(t, f, p, stale)
	f.server.mu.Lock()
	previous := f.server.files[data.Inode()]
	f.server.mu.Unlock()
	if err := data.Close(ctx); err != nil {
		t.Fatal(err)
	}
	other, err := f.peer.OpenData(ctx, data.Inode())
	if err != nil {
		t.Fatal(err)
	}
	f.server.mu.Lock()
	reopened := f.server.files[data.Inode()]
	f.server.mu.Unlock()
	if previous == nil || reopened == nil || previous == reopened {
		t.Fatal("last close/reopen did not replace the shared file")
	}
	peer := other.(*File)
	want := []byte("new-data")
	if _, err := peer.WriteAt(ctx, want, 0); err != nil {
		t.Fatal(err)
	}
	if got := finishOrderedUpload(t, body, result, stale); got.status != http.StatusGone {
		t.Fatalf("closed handle upload status=%d, want 410", got.status)
	}
	checkEpochContents(t, ctx, peer, want)
	fresh := []byte("fresh!!!")
	freshPlan := epochWritePlan(t, ctx, peer, fresh)
	if _, err := f.peer.transfer(ctx, *freshPlan, fresh); err != nil {
		t.Fatalf("fresh plan after reopen: %v", err)
	}
	checkEpochContents(t, ctx, peer, fresh)
}

// heldAckWriter delays the actual HTTP response only after the transfer has
// completed its WriteAt. Unwrap preserves the server's real socket deadlines.
type heldAckWriter struct {
	http.ResponseWriter
	entered, release chan struct{}
	once             sync.Once
}

func (w *heldAckWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *heldAckWriter) Write(p []byte) (int, error) {
	w.once.Do(func() { close(w.entered) })
	<-w.release
	return w.ResponseWriter.Write(p)
}

type epochHTTPResult struct {
	status int
	body   []byte
	header http.Header
	err    error
}

func epochHTTPUpload(ctx context.Context, client *http.Client, base string, p *plan, body []byte, requestID string) epochHTTPResult {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, base+"/v1/files/"+p.ID, bytes.NewReader(body))
	if err != nil {
		return epochHTTPResult{err: err}
	}
	if err := cluster.SignRequest(req, p.Credentials, cluster.RequestScope{TargetNodeID: p.NodeID, Operation: p.Operation, Object: p.Object, RequestID: requestID}); err != nil {
		return epochHTTPResult{err: err}
	}
	resp, err := client.Do(req)
	if err != nil {
		return epochHTTPResult{err: err}
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 16<<10))
	return epochHTTPResult{status: resp.StatusCode, body: data, header: resp.Header.Clone(), err: err}
}

func TestHTTPCompletedAckSurvivesDirectLeaseWithoutRewriting(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	data, err := f.client.CreateData(ctx, 1, "lost-ack", 0)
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
	oldWrite := []byte("old!")
	p := epochWritePlan(t, ctx, data.(*File), oldWrite)
	entered, release, handlerDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	stopRequest := make(chan context.CancelFunc, 1)
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(cluster.HeaderRequestID) != "first-lost-ack" {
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
	go func() { first <- epochHTTPUpload(ctx, f.client.http, h.URL, p, oldWrite, "first-lost-ack") }()
	var stop context.CancelFunc
	select {
	case stop = <-stopRequest:
	case <-ctx.Done():
		t.Fatal("HTTP request did not reach server")
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("HTTP write did not reach acknowledgement")
	}
	stop() // WriteAt completed, but canceled consume must leave its result.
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
	f.server.mu.Lock()
	retained := f.server.plans[p.ID]
	f.server.mu.Unlock()
	if retained == nil {
		t.Fatal("canceled consume discarded the completed plan")
	}
	retained.mu.Lock()
	finished := retained.done
	retained.mu.Unlock()
	if !finished {
		t.Fatal("first write did not finish before ACK cancellation")
	}
	newWrite := []byte("new!")
	if _, err := peer.WriteAt(ctx, newWrite, 0); err != nil {
		t.Fatal(err)
	}
	retryID := "retry-completed-ack"
	got := epochHTTPUpload(ctx, f.client.http, h.URL, p, oldWrite, retryID)
	if got.err != nil || got.status != http.StatusOK {
		t.Fatalf("completed ACK retry status=%d err=%v", got.status, got.err)
	}
	proof := []byte(p.ID + "\n" + retryID + "\n" + string(got.body))
	if err := cluster.VerifyReceipt(p.Credentials.SecretAccessKey, proof, got.header.Get("X-Compactfs-Ack")); err != nil {
		t.Fatalf("retry ACK signature: %v", err)
	}
	var ack reply
	if err := json.Unmarshal(got.body, &ack); err != nil || ack.err() != nil || ack.N != len(oldWrite) {
		t.Fatalf("retry ACK n=%d err=%v parse=%v", ack.N, ack.err(), err)
	}
	checkEpochContents(t, ctx, peer, newWrite)
}
