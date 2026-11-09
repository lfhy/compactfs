package cluster

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

type ForwardConfig struct {
	Resolve       func(Job) (string, error)
	Authorize     func(*http.Request, Job) error
	HTTPClient    *http.Client
	MaxChunkBytes int64
	MaxConcurrent int
	QueueDepth    int
	Timeout       time.Duration
}
type Forwarder struct {
	cfg   ForwardConfig
	limit *limiter
	http  *http.Client
	owned *http.Transport
}

// NewForwarder streams only to a registry-approved compute endpoint. It accepts
// logical node routes, never a caller-provided upstream URL.
func NewForwarder(cfg ForwardConfig) (*Forwarder, error) {
	if cfg.Resolve == nil || cfg.Authorize == nil {
		return nil, errors.New("compute forwarder requires approved resolver and authorization")
	}
	if cfg.MaxChunkBytes == 0 {
		cfg.MaxChunkBytes = DefaultMaxChunkBytes
	}
	if cfg.MaxChunkBytes < 1 || cfg.MaxChunkBytes > 1<<30 {
		return nil, ErrInvalid
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 30 * time.Second
	}
	if cfg.Timeout < 0 {
		return nil, ErrInvalid
	}
	limit, err := newLimiter(cfg.MaxConcurrent, cfg.QueueDepth)
	if err != nil {
		return nil, err
	}
	f := &Forwarder{cfg: cfg, limit: limit}
	if cfg.HTTPClient != nil {
		copy := *cfg.HTTPClient
		copy.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		f.http = &copy
	} else {
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.Proxy = nil
		t.DisableCompression = true
		t.MaxResponseHeaderBytes = metadataLimit * 2
		t.ResponseHeaderTimeout = cfg.Timeout
		t.MaxConnsPerHost = cap(limit.active)
		t.MaxIdleConnsPerHost = cap(limit.active)
		f.owned = t
		f.http = &http.Client{Transport: t, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	return f, nil
}
func (f *Forwarder) Close() error {
	if f.owned != nil {
		f.owned.CloseIdleConnections()
	}
	return nil
}
func (f *Forwarder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.RawQuery != "" {
		http.NotFound(w, r)
		return
	}
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/"), "/")
	if len(parts) != 5 || parts[0] != "nodes" || "/"+strings.Join(parts[2:], "/") != EncodePath {
		http.NotFound(w, r)
		return
	}
	j, err := RequestJob(r)
	if err != nil || j.Validate(f.cfg.MaxChunkBytes) != nil || j.NodeID != parts[1] || r.ContentLength != j.RawSize {
		http.Error(w, ErrInvalid.Error(), 400)
		return
	}
	if err = f.cfg.Authorize(r, j); err != nil {
		http.Error(w, "compute forward authorization failed", 403)
		return
	}
	endpoint, err := f.cfg.Resolve(j)
	if err != nil {
		http.Error(w, "compute node unavailable", 503)
		return
	}
	target, err := endpointURL(endpoint)
	if err != nil {
		http.Error(w, "invalid approved compute endpoint", 502)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), f.cfg.Timeout)
	defer cancel()
	release, err := f.limit.acquire(ctx)
	if err != nil {
		http.Error(w, err.Error(), 503)
		return
	}
	defer release()
	upstream, err := http.NewRequestWithContext(ctx, http.MethodPost, target, r.Body)
	if err != nil {
		http.Error(w, "compute forward request failed", 502)
		return
	}
	upstream.ContentLength = r.ContentLength
	upstream.Header = r.Header.Clone()
	removeHopHeaders(upstream.Header)
	response, err := f.http.Do(upstream)
	if err != nil {
		http.Error(w, "compute upstream failed", 502)
		return
	}
	defer response.Body.Close()
	limit := int64(1024)
	if response.StatusCode == http.StatusOK {
		result, err := ResponseResult(response)
		if err != nil || result.Validate(f.cfg.MaxChunkBytes) != nil || result.Job != j || response.ContentLength != result.EncodedSize {
			http.Error(w, "invalid compute response", 502)
			return
		}
		limit = result.EncodedSize
	}
	for k, values := range response.Header {
		w.Header()[k] = append([]string(nil), values...)
	}
	removeHopHeaders(w.Header())
	w.WriteHeader(response.StatusCode)
	n, err := io.CopyBuffer(w, io.LimitReader(response.Body, limit+1), make([]byte, 64<<10))
	if err != nil || n > limit || (response.StatusCode == http.StatusOK && n != limit) {
		panic(http.ErrAbortHandler)
	}
}
func removeHopHeaders(h http.Header) {
	for _, name := range strings.Split(h.Get("Connection"), ",") {
		h.Del(strings.TrimSpace(name))
	}
	for _, name := range []string{"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade"} {
		h.Del(name)
	}
}
