package cluster

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestForwardCancelReleasesActiveAndQueuedRequests(t *testing.T) {
	raw := []byte("small bounded payload")
	started := make(chan struct{})
	canceled := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		job, err := RequestJob(r)
		if err != nil {
			http.Error(w, "job", 400)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		if job.RequestID == "active" {
			close(started)
			<-r.Context().Done()
			close(canceled)
			return
		}
		result := Result{Version: Version, Job: job, Codec: "raw", EncodedHash: Hash(raw), EncodedSize: int64(len(raw))}
		_ = setHeader(w.Header(), ResultHeader, result)
		w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
		_, _ = w.Write(raw)
	}))
	defer upstream.Close()
	forward, err := NewForwarder(ForwardConfig{
		Authorize:     func(*http.Request, Job) error { return nil },
		Resolve:       func(Job) (string, error) { return upstream.URL, nil },
		MaxConcurrent: 1, QueueDepth: 1, Timeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer forward.Close()
	request := func(ctx context.Context, id string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/nodes/compute-a"+EncodePath, bytes.NewReader(raw)).WithContext(ctx)
		_ = SetJob(r, Job{Version: Version, Operation: EncodeOperation, NodeID: "compute-a", StorageIncarnation: "disk", RequestID: id, Algorithm: "gzip", RawHash: Hash(raw), RawSize: int64(len(raw))})
		return r
	}
	activeCtx, cancelActive := context.WithCancel(context.Background())
	defer cancelActive()
	queuedCtx, cancelQueued := context.WithCancel(context.Background())
	defer cancelQueued()
	var requests sync.WaitGroup
	requests.Add(1)
	go func() { defer requests.Done(); forward.ServeHTTP(httptest.NewRecorder(), request(activeCtx, "active")) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("forwarded request did not reach real upstream")
	}
	requests.Add(1)
	go func() { defer requests.Done(); forward.ServeHTTP(httptest.NewRecorder(), request(queuedCtx, "queued")) }()
	deadline := time.Now().Add(time.Second)
	for forward.limit.queued.Load() != 1 {
		if time.Now().After(deadline) {
			t.Fatal("forward queue did not fill")
		}
		time.Sleep(time.Millisecond)
	}
	rejected := httptest.NewRecorder()
	forward.ServeHTTP(rejected, request(context.Background(), "rejected"))
	if rejected.Code != http.StatusServiceUnavailable {
		t.Fatalf("full forwarding queue accepted another body: %d", rejected.Code)
	}
	cancelQueued()
	cancelActive()
	requests.Wait()
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("forward cancellation did not close upstream request")
	}
	if len(forward.limit.active) != 0 || len(forward.limit.admitted) != 0 || forward.limit.queued.Load() != 0 {
		t.Fatal("forward cancellation retained admission or active slots")
	}
	healthy := httptest.NewRecorder()
	forward.ServeHTTP(healthy, request(context.Background(), "healthy"))
	if healthy.Code != 200 || !bytes.Equal(healthy.Body.Bytes(), raw) {
		t.Fatalf("forward did not recover after cancellation: %d %q", healthy.Code, healthy.Body.Bytes())
	}
}

func TestForwardRoutesOnlyApprovedLogicalNodes(t *testing.T) {
	raw := []byte("immutable input")
	var resolverCalls, upstreamCalls atomic.Int64
	unapproved := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls.Add(1)
		w.WriteHeader(500)
	}))
	defer unapproved.Close()
	approved := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", unapproved.URL+EncodePath)
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer approved.Close()
	forward, err := NewForwarder(ForwardConfig{
		Authorize: func(r *http.Request, _ Job) error {
			if r.Header.Get("X-Test-Authorized") != "yes" {
				return errors.New("denied")
			}
			return nil
		},
		Resolve: func(job Job) (string, error) {
			resolverCalls.Add(1)
			switch job.RequestID {
			case "expired":
				return "", errors.New("lease expired")
			case "bad-endpoint":
				return "file:///etc/passwd", nil
			default:
				return approved.URL, nil
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer forward.Close()
	server := httptest.NewServer(forward)
	defer server.Close()
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	for _, test := range []struct {
		name, path string
		authorized bool
		status     int
		resolves   int64
	}{
		{"query", "/nodes/compute-a" + EncodePath + "?upstream=" + unapproved.URL, true, 404, 0},
		{"node-mismatch", "/nodes/compute-b" + EncodePath, true, 400, 0},
		{"extra-path", "/nodes/compute-a" + EncodePath + "/ignored", true, 404, 0},
		{"unauthorized", "/nodes/compute-a" + EncodePath, false, 403, 0},
		{"expired", "/nodes/compute-a" + EncodePath, true, 503, 1},
		{"bad-endpoint", "/nodes/compute-a" + EncodePath, true, 502, 1},
		{"redirect", "/nodes/compute-a" + EncodePath, true, 307, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			before := resolverCalls.Load()
			r, err := http.NewRequest(http.MethodPost, server.URL+test.path, bytes.NewReader(raw))
			if err != nil {
				t.Fatal(err)
			}
			_ = SetJob(r, Job{Version: Version, Operation: EncodeOperation, NodeID: "compute-a", StorageIncarnation: "disk", RequestID: test.name, Algorithm: "gzip", RawHash: Hash(raw), RawSize: int64(len(raw))})
			if test.authorized {
				r.Header.Set("X-Test-Authorized", "yes")
			}
			response, err := client.Do(r)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			_, _ = io.Copy(io.Discard, response.Body)
			if response.StatusCode != test.status || resolverCalls.Load()-before != test.resolves {
				t.Fatalf("status=%d resolver_calls=%d", response.StatusCode, resolverCalls.Load()-before)
			}
		})
	}
	if upstreamCalls.Load() != 0 {
		t.Fatal("forwarder followed an unapproved redirect")
	}
}
