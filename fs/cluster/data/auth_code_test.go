package data

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
)

// Authorization failures must stay generic at the HTTP level while preserving
// only the control-layer code. The Data service rejects before reading a PUT
// body, which is what makes a ticket-expiry retry safe.
func TestServerAuthorizationCodeBoundedFailure(t *testing.T) {
	payload := []byte("authorization header payload")
	tr, _, s, _ := fixture(t, payload)
	s.cfg.Authorize = func(*http.Request, Operation, Transfer) error {
		return cluster.Error(cluster.CodeUnauthenticated, "missing or expired credentials")
	}
	body := &countedReader{Reader: bytes.NewReader(payload)}
	r := httptest.NewRequest(http.MethodPut, "/v1/data/"+tr.Descriptor.ObjectID, body)
	r.ContentLength = int64(len(payload))
	r.Header.Set("Content-Type", "application/octet-stream")
	if err := SetTransfer(r, tr); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	if w.Code != http.StatusForbidden || w.Header().Get(AuthorizationCodeHeader) != cluster.CodeUnauthenticated {
		t.Fatalf("coded denial status=%d code=%q", w.Code, w.Header().Get(AuthorizationCodeHeader))
	}
	if body.reads != 0 {
		t.Fatalf("coded denial read %d body chunks", body.reads)
	}

	s.cfg.Authorize = func(*http.Request, Operation, Transfer) error { return errors.New("denied") }
	r = httptest.NewRequest(http.MethodPut, "/v1/data/"+tr.Descriptor.ObjectID, bytes.NewReader(payload))
	r.ContentLength = int64(len(payload))
	r.Header.Set("Content-Type", "application/octet-stream")
	if err := SetTransfer(r, tr); err != nil {
		t.Fatal(err)
	}
	w = httptest.NewRecorder()
	s.ServeHTTP(w, r)
	if w.Code != http.StatusForbidden || w.Header().Get(AuthorizationCodeHeader) != "" {
		t.Fatalf("uncoded denial status=%d code=%q", w.Code, w.Header().Get(AuthorizationCodeHeader))
	}
}

func TestClientSurfacesAuthorizationCodeWithoutRetry(t *testing.T) {
	payload := []byte("authorization client failure")
	tr, _, s, _ := fixture(t, payload)
	s.cfg.Authorize = func(*http.Request, Operation, Transfer) error {
		return cluster.Error(cluster.CodeUnauthenticated, "missing or expired credentials")
	}
	h := httptest.NewServer(s)
	defer h.Close()
	c := clientFor(t)
	node := Node{tr.NodeID, []string{h.URL}}
	_, err := c.Get(context.Background(), node, tr)
	if !IsAuthenticationFailure(err) {
		t.Fatalf("authentication failure=%v", err)
	}
	var status *HTTPStatusError
	if !errors.As(err, &status) || status.StatusCode != http.StatusForbidden || status.AuthCode != cluster.CodeUnauthenticated {
		t.Fatalf("status error=%+v", status)
	}

	s.cfg.Authorize = func(*http.Request, Operation, Transfer) error {
		return cluster.Error(cluster.CodePermissionDenied, "not allowed")
	}
	_, err = c.Get(context.Background(), node, tr)
	if IsAuthenticationFailure(err) {
		t.Fatal("permission denial was treated as an expired ticket")
	}
	s.cfg.Authorize = func(*http.Request, Operation, Transfer) error { return errors.New("denied") }
	_, err = c.Get(context.Background(), node, tr)
	if IsAuthenticationFailure(err) {
		t.Fatal("uncoded denial was treated as an expired ticket")
	}
}

func TestForwarderPropagatesAuthorizationCodeBeforeBackend(t *testing.T) {
	payload := []byte("forwarded authorization failure")
	tr, _, s, _ := fixture(t, payload)
	var hits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		s.ServeHTTP(w, r)
	}))
	defer target.Close()
	forward, err := NewForwarder(ForwardConfig{
		Resolve: func(id string) (Node, error) {
			return Node{tr.NodeID, []string{target.URL}}, nil
		},
		Authorize: func(*http.Request, Operation, Transfer) error {
			return cluster.Error(cluster.CodeUnauthenticated, "missing or expired credentials")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer forward.Close()
	gateway := httptest.NewServer(forward)
	defer gateway.Close()
	c := clientFor(t)
	node := Node{tr.NodeID, []string{gateway.URL + "/nodes/" + tr.NodeID}}
	_, err = c.Put(context.Background(), node, tr, bytes.NewReader(payload))
	if !IsAuthenticationFailure(err) {
		t.Fatalf("forwarded authentication failure=%v", err)
	}
	if hits.Load() != 0 {
		t.Fatalf("denied forward reached backend %d times", hits.Load())
	}
	forward.cfg.Authorize = nil
	if _, err := c.Put(context.Background(), node, tr, bytes.NewReader(payload)); err != nil {
		t.Fatalf("allowed forward: %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("allowed forward hits=%d", hits.Load())
	}
}
