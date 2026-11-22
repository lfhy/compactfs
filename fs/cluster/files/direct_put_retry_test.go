package files

import (
	"context"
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
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

type directDataAuth struct {
	mu        sync.Mutex
	base      func(*http.Request, clusterdata.Operation, clusterdata.Transfer) error
	remaining int32
	code      string
	failures  *atomic.Int32
}

func (a *directDataAuth) authorize(r *http.Request, op clusterdata.Operation, transfer clusterdata.Transfer) error {
	a.mu.Lock()
	fail := op == clusterdata.Write && a.remaining > 0
	if fail {
		a.remaining--
		if a.failures != nil {
			a.failures.Add(1)
		}
	}
	code := a.code
	a.mu.Unlock()
	if fail {
		return cluster.Error(code, "injected authorization failure")
	}
	return a.base(r, op, transfer)
}

func failFirstWrites(f *directFixture, count int32, code string) *atomic.Int32 {
	failures := &atomic.Int32{}
	for _, auth := range f.dataAuth {
		auth.mu.Lock()
		auth.remaining, auth.code, auth.failures = count, code, failures
		auth.mu.Unlock()
	}
	return failures
}

type directPutRecorder struct {
	base      http.RoundTripper
	mu        sync.Mutex
	transfers []clusterdata.Transfer
}

func (r *directPutRecorder) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.Method == http.MethodPut {
		if transfer, err := clusterdata.RequestTransfer(request); err == nil {
			r.mu.Lock()
			r.transfers = append(r.transfers, transfer)
			r.mu.Unlock()
		}
	}
	return r.base.RoundTrip(request)
}

func (r *directPutRecorder) snapshot() []clusterdata.Transfer {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]clusterdata.Transfer(nil), r.transfers...)
}

func recordDirectPuts(f *directFixture) *directPutRecorder {
	base := f.client.http.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	recorder := &directPutRecorder{base: base}
	f.client.http.Transport = recorder
	return recorder
}

func enableObjectRenewal(f *directFixture) {
	f.client.connectionMu.Lock()
	f.client.info.WriterRenewObjects = true
	f.client.connectionMu.Unlock()
}

func installPutProxy(t *testing.T, f *directFixture) *atomic.Int32 {
	t.Helper()
	forward, err := clusterdata.NewForwarder(clusterdata.ForwardConfig{
		Resolve: func(nodeID string) (clusterdata.Node, error) {
			for _, member := range f.server.cfg.Store.Members() {
				if member.NodeID == nodeID {
					return clusterdata.Node{NodeID: member.NodeID, Endpoints: append([]string(nil), member.Endpoints...)}, nil
				}
			}
			return clusterdata.Node{}, errors.New("missing Data member")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(forward.Close)
	var hits atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			hits.Add(1)
		}
		forward.ServeHTTP(w, r)
	}))
	t.Cleanup(proxy.Close)
	f.client.route = "proxy"
	f.client.base = proxy.URL
	return &hits
}

func TestDirectPutResignsExpiredTicketOnceWithSameUploadIdentity(t *testing.T) {
	for _, route := range []string{"direct", "proxy"} {
		t.Run(route, func(t *testing.T) {
			f := newDirectFixture(t, false, "raw")
			ctx := context.Background()
			leases := newTestWriterLeases()
			f.server.cfg.Leases = leases
			f.server.cfg.PlanTTL = 5 * time.Second
			enableObjectRenewal(f)
			failures := failFirstWrites(f, 1, cluster.CodeUnauthenticated)
			var proxyHits *atomic.Int32
			if route == "proxy" {
				proxyHits = installPutProxy(t, f)
			}
			recorder := recordDirectPuts(f)

			file, err := f.client.CreateData(ctx, 1, "put-resign-"+route, 0)
			if err != nil {
				t.Fatal(err)
			}
			cli := file.(*File)
			body := []byte("retry this exact prepared object")
			begin, err := cli.call(ctx, "direct.begin", request{Offset: 0, Size: int64(len(body))})
			if err != nil {
				t.Fatal(err)
			}
			plan := *begin.Direct
			before := f.calls.Load()
			ref, err := cli.uploadWindow(ctx, &plan, body, 0)
			if err != nil {
				t.Fatal(err)
			}
			if plan.LeaseEpoch <= begin.Direct.LeaseEpoch {
				t.Fatalf("retry did not install a newer lease epoch: before=%d after=%d", begin.Direct.LeaseEpoch, plan.LeaseEpoch)
			}
			if failures.Load() != 3 {
				t.Fatalf("injected authorization failures=%d, want one per replica", failures.Load())
			}
			if got := f.calls.Load() - before; got != 6 {
				t.Fatalf("Data PUT attempts=%d, want one failed and one successful request per replica", got)
			}
			if proxyHits != nil && proxyHits.Load() != 6 {
				t.Fatalf("proxy PUT requests=%d, want 6", proxyHits.Load())
			}
			transfers := recorder.snapshot()
			if len(transfers) != 6 {
				t.Fatalf("recorded PUT transfers=%d, want 6", len(transfers))
			}
			want := transfers[0]
			perNode := make(map[string]int)
			for _, transfer := range transfers {
				if transfer.Descriptor != want.Descriptor || transfer.UploadID != want.UploadID || transfer.AttemptID != want.AttemptID {
					t.Fatalf("re-sign changed write identity: first=%+v got=%+v", want, transfer)
				}
				perNode[transfer.NodeID+"\x00"+transfer.StorageIncarnation]++
			}
			if len(perNode) != 3 {
				t.Fatalf("re-sign changed replica scope: %v", perNode)
			}
			for node, count := range perNode {
				if count != 2 {
					t.Fatalf("replica %q PUT attempts=%d, want 2", node, count)
				}
			}
			if ref.ref().Hash != chunk.Hash(body) || ref.ref().RawSize != int64(len(body)) {
				t.Fatalf("re-signed upload ref=%+v body_hash=%s", ref.ref(), chunk.Hash(body))
			}
			f.server.mu.Lock()
			local := f.server.leases[plan.ID]
			var admission func(context.Context) error
			var durableEpoch uint64
			if local != nil && local.durable != nil {
				admission = f.server.leaseAdmission(local)
				durableEpoch = local.durable.Epoch
			}
			f.server.mu.Unlock()
			if local == nil || durableEpoch != plan.LeaseEpoch {
				t.Fatalf("client did not install the latest durable epoch: plan=%d server=%d", plan.LeaseEpoch, durableEpoch)
			}
			if err := admission(ctx); err != nil {
				t.Fatalf("latest lease failed commit admission: %v", err)
			}
			if _, err := cli.call(ctx, "direct.abort", request{Lease: plan.ID}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestDirectPutDoesNotRetryNonAuthenticationFailure(t *testing.T) {
	for _, test := range []struct {
		name string
		run  func(*directFixture)
	}{
		{name: "permission", run: func(f *directFixture) { failFirstWrites(f, 1, cluster.CodePermissionDenied) }},
		{name: "busy", run: func(f *directFixture) { f.fail.Store(true) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newDirectFixture(t, false, "raw")
			ctx := context.Background()
			leases := newTestWriterLeases()
			f.server.cfg.Leases = leases
			f.server.cfg.PlanTTL = 5 * time.Second
			enableObjectRenewal(f)
			test.run(f)

			file, err := f.client.CreateData(ctx, 1, "put-no-retry-"+test.name, 0)
			if err != nil {
				t.Fatal(err)
			}
			cli := file.(*File)
			body := []byte("do not replay this upload")
			begin, err := cli.call(ctx, "direct.begin", request{Offset: 0, Size: int64(len(body))})
			if err != nil {
				t.Fatal(err)
			}
			plan := *begin.Direct
			defer cli.abortDirect(plan.ID)
			before := f.calls.Load()
			if _, err := cli.uploadWindow(ctx, &plan, body, 0); err == nil {
				t.Fatal("non-authentication failure unexpectedly succeeded")
			}
			if got := f.calls.Load() - before; got != 3 {
				t.Fatalf("non-authentication failure issued %d Data requests, want exactly one PUT per replica", got)
			}
			if plan.LeaseEpoch != begin.Direct.LeaseEpoch {
				t.Fatalf("non-authentication failure renewed the upload: before=%d after=%d", begin.Direct.LeaseEpoch, plan.LeaseEpoch)
			}
		})
	}
}

func TestDirectPutSecondAuthenticationFailureStaysBounded(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	ctx := context.Background()
	leases := newTestWriterLeases()
	f.server.cfg.Leases = leases
	f.server.cfg.PlanTTL = 5 * time.Second
	enableObjectRenewal(f)
	failures := failFirstWrites(f, 2, cluster.CodeUnauthenticated)

	file, err := f.client.CreateData(ctx, 1, "put-second-failure", 0)
	if err != nil {
		t.Fatal(err)
	}
	cli := file.(*File)
	body := []byte("the retry also loses its ticket")
	begin, err := cli.call(ctx, "direct.begin", request{Offset: 0, Size: int64(len(body))})
	if err != nil {
		t.Fatal(err)
	}
	plan := *begin.Direct
	defer cli.abortDirect(plan.ID)
	before := f.calls.Load()
	_, err = cli.uploadWindow(ctx, &plan, body, 0)
	if !clusterdata.IsAuthenticationFailure(err) {
		t.Fatalf("second authentication failure=%v", err)
	}
	if got := f.calls.Load() - before; got != 6 {
		t.Fatalf("bounded retry issued %d Data requests, want exactly two PUTs per replica", got)
	}
	if failures.Load() != 6 {
		t.Fatalf("authorization failures=%d, want six", failures.Load())
	}
	leases.mu.Lock()
	epoch := leases.next
	leases.mu.Unlock()
	if plan.LeaseEpoch != epoch || plan.LeaseEpoch != begin.Direct.LeaseEpoch+1 {
		t.Fatalf("second failure renewed more than once: begin=%d plan=%d domain=%d", begin.Direct.LeaseEpoch, plan.LeaseEpoch, epoch)
	}
}

func TestDirectPutRejectsStaleRenewalEpochWithoutAnotherPUT(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	ctx := context.Background()
	leases := newTestWriterLeases()
	f.server.cfg.Leases = leases
	f.server.cfg.PlanTTL = 5 * time.Second
	enableObjectRenewal(f)
	failFirstWrites(f, 1, cluster.CodeUnauthenticated)

	file, err := f.client.CreateData(ctx, 1, "put-stale-renewal", 0)
	if err != nil {
		t.Fatal(err)
	}
	cli := file.(*File)
	body := []byte("the client still holds an old lease epoch")
	begin, err := cli.call(ctx, "direct.begin", request{Offset: 0, Size: int64(len(body))})
	if err != nil {
		t.Fatal(err)
	}
	plan := *begin.Direct
	defer cli.abortDirect(plan.ID)
	renewed, err := cli.call(ctx, "direct.renew", request{Lease: plan.ID, LeaseEpoch: plan.LeaseEpoch, LeaseFence: plan.LeaseFence})
	if err != nil {
		t.Fatal(err)
	}
	if renewed.Direct == nil || renewed.Direct.LeaseEpoch <= plan.LeaseEpoch {
		t.Fatalf("manual renewal did not advance epoch: %+v", renewed.Direct)
	}
	before := f.calls.Load()
	if _, err := cli.uploadWindow(ctx, &plan, body, 0); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("stale epoch upload=%v, want ESTALE", err)
	}
	if got := f.calls.Load() - before; got != 3 {
		t.Fatalf("stale epoch retried PUTs: requests=%d, want only the original three", got)
	}
	if plan.LeaseEpoch != begin.Direct.LeaseEpoch {
		t.Fatalf("failed re-sign installed an unverified epoch: before=%d after=%d", begin.Direct.LeaseEpoch, plan.LeaseEpoch)
	}
}

func TestDirectPutAuthenticationRetryClassification(t *testing.T) {
	expired := dataGrant{Credentials: cluster.Credentials{
		AccessKeyID: "ak", SecretAccessKey: "secret", SecurityToken: "token", Expiration: time.Now().Add(-time.Second),
	}}
	localExpiry := cluster.Error(cluster.CodeUnauthenticated, "missing or expired credentials")
	if !directPutAuthRetryable(expired, localExpiry) {
		t.Fatal("complete, expired local ticket was not retryable")
	}
	missing := expired
	missing.Credentials.SecurityToken = ""
	if directPutAuthRetryable(missing, localExpiry) {
		t.Fatal("incomplete credentials were treated as an expiry")
	}
	if directPutAuthRetryable(expired, errors.New("transport outcome unknown")) {
		t.Fatal("transport failure was treated as an authentication expiry")
	}
	if directPutAuthRetryable(expired, &clusterdata.HTTPStatusError{StatusCode: http.StatusServiceUnavailable}) {
		t.Fatal("busy response was treated as an authentication expiry")
	}
	if directPutAuthRetryable(expired, &clusterdata.HTTPStatusError{StatusCode: http.StatusForbidden, AuthCode: cluster.CodePermissionDenied}) {
		t.Fatal("permission failure was treated as an authentication expiry")
	}
}
