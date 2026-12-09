package data

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

type ForwardConfig struct {
	// Resolve must return an approved node; user-supplied URLs are not accepted.
	Resolve        func(nodeID string) (Node, error)
	Authorize      func(*http.Request, Operation, Transfer) error
	HTTPClient     *http.Client
	MaxObjectBytes int64
	MaxConcurrent  int
	// AdmissionWait and AdmissionQueue mirror the Data server's bounded FIFO
	// admission. Zero uses the same defaults.
	AdmissionWait  time.Duration
	AdmissionQueue int
}

// Forwarder forwards opaque signed requests without taking ownership of
// credentials or file publication. It has a separate bounded connection pool.
type Forwarder struct {
	cfg     ForwardConfig
	http    *http.Client
	slots   chan struct{}
	waiters chan struct{}
	owned   *http.Transport
}

func NewForwarder(cfg ForwardConfig) (*Forwarder, error) {
	if cfg.Resolve == nil {
		return nil, errors.New("forwarder requires an approved-node resolver")
	}
	if cfg.MaxObjectBytes == 0 {
		cfg.MaxObjectBytes = DefaultMaxObjectBytes
	}
	if cfg.MaxObjectBytes < 1 || cfg.MaxObjectBytes > 1<<30 {
		return nil, ErrInvalid
	}
	if cfg.MaxConcurrent == 0 {
		cfg.MaxConcurrent = DefaultConcurrency
	}
	if cfg.MaxConcurrent < 1 || cfg.MaxConcurrent > 4096 {
		return nil, ErrInvalid
	}
	if cfg.AdmissionWait == 0 {
		cfg.AdmissionWait = DefaultAdmissionWait
	}
	if cfg.AdmissionWait < 0 || cfg.AdmissionWait > 30*time.Second {
		return nil, ErrInvalid
	}
	if cfg.AdmissionQueue == 0 {
		cfg.AdmissionQueue = DefaultAdmissionQueue
	}
	if cfg.AdmissionQueue < 1 || cfg.AdmissionQueue > 65536 {
		return nil, ErrInvalid
	}
	f := &Forwarder{cfg: cfg, slots: make(chan struct{}, cfg.MaxConcurrent), waiters: make(chan struct{}, cfg.AdmissionQueue)}
	if cfg.HTTPClient != nil {
		copy := *cfg.HTTPClient
		copy.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		f.http = &copy
	} else {
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.Proxy = nil
		t.DisableCompression = true
		t.MaxConnsPerHost = cfg.MaxConcurrent
		t.MaxIdleConnsPerHost = cfg.MaxConcurrent
		t.MaxIdleConns = cfg.MaxConcurrent * 2
		t.ResponseHeaderTimeout = 30 * time.Second
		t.MaxResponseHeaderBytes = maxMetadataBytes * 2
		f.owned = t
		f.http = &http.Client{Transport: t, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	return f, nil
}

func (f *Forwarder) Close() {
	if f.owned != nil {
		f.owned.CloseIdleConnections()
	}
}

func (f *Forwarder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPut && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, PUT, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/nodes/"), "/")
	if !strings.HasPrefix(r.URL.Path, "/nodes/") || len(parts) != 4 || parts[0] == "" || parts[1] != "v1" || parts[2] != "data" || r.URL.RawQuery != "" {
		http.NotFound(w, r)
		return
	}
	t, err := RequestTransfer(r)
	if err != nil || t.Descriptor.Validate(f.cfg.MaxObjectBytes) != nil || parts[0] != t.NodeID || parts[3] != t.Descriptor.ObjectID {
		http.Error(w, "invalid forwarding request", http.StatusBadRequest)
		return
	}
	op := Read
	if r.Method == http.MethodHead {
		op = Write
		if r.ContentLength != 0 {
			http.Error(w, "probe must have no body", http.StatusBadRequest)
			return
		}
	}
	if r.Method == http.MethodPut {
		op = Write
		if r.ContentLength != t.Descriptor.EncodedSize {
			http.Error(w, "invalid length", http.StatusBadRequest)
			return
		}
	}
	if f.cfg.Authorize != nil {
		if err = f.cfg.Authorize(r, op, t); err != nil {
			if code := authorizationCode(err); code != "" {
				w.Header().Set(AuthorizationCodeHeader, code)
			}
			http.Error(w, "forwarding denied", http.StatusForbidden)
			return
		}
	}
	node, err := f.cfg.Resolve(t.NodeID)
	if err != nil || validateNode(node, t) != nil {
		http.Error(w, "unavailable target", http.StatusBadGateway)
		return
	}
	release, err := acquireAdmission(r.Context(), f.slots, f.waiters, f.cfg.AdmissionWait)
	if err != nil {
		if errors.Is(err, ErrBusy) {
			w.Header().Set("Retry-After", "1")
			http.Error(w, ErrBusy.Error(), http.StatusServiceUnavailable)
		}
		return
	}
	defer release()
	u, err := endpointURL(node.Endpoints[0], t.Descriptor.ObjectID)
	if err != nil {
		http.Error(w, "invalid approved target", http.StatusBadGateway)
		return
	}
	upstream, err := http.NewRequestWithContext(r.Context(), r.Method, u, r.Body)
	if err != nil {
		http.Error(w, "forwarding failed", http.StatusBadGateway)
		return
	}
	upstream.Header = r.Header.Clone()
	removeHopHeaders(upstream.Header)
	upstream.ContentLength = r.ContentLength
	resp, err := f.http.Do(upstream)
	if err != nil {
		http.Error(w, "upstream transfer failed", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	if resp.ContentLength > f.cfg.MaxObjectBytes && resp.StatusCode == http.StatusOK {
		http.Error(w, "upstream length exceeds limit", http.StatusBadGateway)
		return
	}
	removeHopHeaders(resp.Header)
	for key, values := range resp.Header {
		w.Header()[key] = append([]string(nil), values...)
	}
	w.WriteHeader(resp.StatusCode)
	if r.Method == http.MethodHead {
		return
	}
	limit := f.cfg.MaxObjectBytes + 1
	if op == Write || resp.StatusCode != http.StatusOK {
		limit = maxMetadataBytes + 1
	}
	buf := acquireTransferBuffer()
	defer releaseTransferBuffer(buf)
	n, err := io.CopyBuffer(w, io.LimitReader(resp.Body, limit), buf)
	if err != nil || n >= limit {
		panic(http.ErrAbortHandler)
	}
}

func removeHopHeaders(h http.Header) {
	for _, token := range strings.Split(h.Get("Connection"), ",") {
		h.Del(strings.TrimSpace(token))
	}
	for _, key := range []string{"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "TE", "Trailer", "Transfer-Encoding", "Upgrade"} {
		h.Del(key)
	}
}
