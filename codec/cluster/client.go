package cluster

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/zeebo/xxh3"
)

// Member is one lease-valid compute service, supplied as an owned registry
// snapshot. Rates are scheduling estimates, in bytes/second; zero uses Config.
type Member struct {
	NodeID                string
	StorageIncarnation    string
	Endpoint              string
	Algorithms            []string
	EncodeBytesPerSecond  float64
	NetworkBytesPerSecond float64
	QueueDepth            int
	Active                int
	MaxConcurrent         int
	RoundTrip             time.Duration
}
type Config struct {
	NamespaceID           string
	Local                 codec.Codec
	Nodes                 func() []Member
	HTTPClient            *http.Client
	MaxChunkBytes         int64
	MaxConcurrent         int
	QueueDepth            int
	RemoteTimeout         time.Duration
	MinBytes              int64
	LocalBytesPerSecond   float64
	NetworkBytesPerSecond float64
	RoundTrip             time.Duration
	EstimatedRatio        float64
	ForceRemote           bool
	Authorize             func(*http.Request, Job) error
	VerifyResponse        func(*http.Response, Result) error
}

// Codec owns only its default transport and bounded admission slots. It
// borrows Local and Nodes. No caller output is written before full validation.
type Codec struct {
	cfg             Config
	algorithm       string
	http            *http.Client
	owned           *http.Transport
	limit           *limiter
	responsePool    *chunkBufferPool
	mu              sync.Mutex
	inFlight        map[string]int
	remoteAttempts  atomic.Uint64
	remoteSuccess   atomic.Uint64
	cpuFallbacks    atomic.Uint64
	localSelections atomic.Uint64
	rejected        atomic.Uint64
}
type Stats struct {
	RemoteAttempts  uint64 `json:"remote_attempts"`
	RemoteSuccess   uint64 `json:"remote_success"`
	CPUFallbacks    uint64 `json:"cpu_fallbacks"`
	LocalSelections uint64 `json:"local_selections"`
	Rejected        uint64 `json:"rejected"`
	Active          int    `json:"active"`
	QueueDepth      int64  `json:"queue_depth"`
}

func New(cfg Config) (*Codec, error) {
	if !validNamespaceID(cfg.NamespaceID) {
		return nil, ErrInvalid
	}
	if cfg.Local == nil || cfg.Nodes == nil || cfg.Authorize == nil || cfg.VerifyResponse == nil {
		return nil, errors.New("remote codec requires CPU codec, discovery, request authorization and response verification")
	}
	algorithm, ok := wireName(cfg.Local.Name())
	if !ok || algorithm != cfg.Local.Name() {
		return nil, errors.New("local fallback must be a CPU wire codec")
	}
	if cfg.MaxChunkBytes == 0 {
		cfg.MaxChunkBytes = DefaultMaxChunkBytes
	}
	if cfg.MaxChunkBytes < 1 || cfg.MaxChunkBytes > 1<<30 {
		return nil, ErrInvalid
	}
	if cfg.RemoteTimeout == 0 {
		cfg.RemoteTimeout = 10 * time.Second
	}
	if cfg.RemoteTimeout < 0 {
		return nil, ErrInvalid
	}
	if cfg.MinBytes == 0 {
		cfg.MinBytes = 64 << 10
	}
	if cfg.MinBytes < 0 {
		return nil, ErrInvalid
	}
	if cfg.LocalBytesPerSecond == 0 {
		cfg.LocalBytesPerSecond = 64 << 20
	}
	if cfg.NetworkBytesPerSecond == 0 {
		cfg.NetworkBytesPerSecond = 256 << 20
	}
	if !validRate(cfg.LocalBytesPerSecond) || !validRate(cfg.NetworkBytesPerSecond) {
		return nil, ErrInvalid
	}
	if cfg.RoundTrip == 0 {
		cfg.RoundTrip = time.Millisecond
	}
	if cfg.RoundTrip < 0 {
		return nil, ErrInvalid
	}
	if cfg.EstimatedRatio == 0 {
		cfg.EstimatedRatio = .5
	}
	if cfg.EstimatedRatio <= 0 || cfg.EstimatedRatio > 1 || math.IsNaN(cfg.EstimatedRatio) {
		return nil, ErrInvalid
	}
	limit, err := newLimiter(cfg.MaxConcurrent, cfg.QueueDepth)
	if err != nil {
		return nil, err
	}
	c := &Codec{cfg: cfg, algorithm: algorithm, limit: limit, responsePool: newChunkBufferPool(cfg.MaxChunkBytes, cap(limit.active)), inFlight: make(map[string]int)}
	if cfg.HTTPClient != nil {
		copy := *cfg.HTTPClient
		copy.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		c.http = &copy
	} else {
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.Proxy = nil
		t.DisableCompression = true
		t.MaxConnsPerHost = cap(limit.active)
		t.MaxIdleConnsPerHost = cap(limit.active)
		t.MaxIdleConns = cap(limit.active) * 4
		t.MaxResponseHeaderBytes = metadataLimit * 2
		t.ResponseHeaderTimeout = cfg.RemoteTimeout
		c.owned = t
		c.http = &http.Client{Transport: t, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	return c, nil
}
func (c *Codec) Name() string { return c.algorithm }
func (c *Codec) Close() error {
	if c.owned != nil {
		c.owned.CloseIdleConnections()
	}
	return nil
}
func (c *Codec) Stats() Stats {
	return Stats{RemoteAttempts: c.remoteAttempts.Load(), RemoteSuccess: c.remoteSuccess.Load(), CPUFallbacks: c.cpuFallbacks.Load(), LocalSelections: c.localSelections.Load(), Rejected: c.rejected.Load(), Active: len(c.limit.active), QueueDepth: c.limit.queued.Load()}
}
func validRate(rate float64) bool { return rate > 0 && !math.IsNaN(rate) && !math.IsInf(rate, 0) }

// selectMember accounts for server-reported load and outstanding requests
// issued by this scheduler before the next heartbeat can report them.
func (c *Codec) selectMember(size int64) (Member, bool) {
	if c.algorithm == "raw" || (!c.cfg.ForceRemote && size < c.cfg.MinBytes) {
		return Member{}, false
	}
	members := c.cfg.Nodes()
	localCost := float64(size) / c.cfg.LocalBytesPerSecond
	c.mu.Lock()
	defer c.mu.Unlock()
	var best Member
	bestCost := math.Inf(1)
	seen := make(map[string]bool, len(members))
	for _, m := range members {
		if m.NodeID == "" || m.StorageIncarnation == "" || seen[m.NodeID] || m.QueueDepth < 0 || m.QueueDepth > 4096 || m.Active < 0 || m.Active > 256 || m.MaxConcurrent < 0 || m.MaxConcurrent > 256 {
			continue
		}
		seen[m.NodeID] = true
		supported := false
		for _, a := range m.Algorithms {
			if a == c.algorithm {
				supported = true
				break
			}
		}
		if !supported {
			continue
		}
		if _, err := endpointURL(m.Endpoint); err != nil {
			continue
		}
		rate := m.EncodeBytesPerSecond
		if rate == 0 {
			rate = c.cfg.LocalBytesPerSecond * 4
		}
		bandwidth := m.NetworkBytesPerSecond
		if bandwidth == 0 {
			bandwidth = c.cfg.NetworkBytesPerSecond
		}
		if !validRate(rate) || !validRate(bandwidth) || m.RoundTrip < 0 {
			continue
		}
		concurrency := m.MaxConcurrent
		if concurrency <= 0 {
			concurrency = 1
		}
		waves := float64(m.QueueDepth+m.Active+c.inFlight[m.NodeID]+concurrency) / float64(concurrency)
		rtt := m.RoundTrip
		if rtt == 0 {
			rtt = c.cfg.RoundTrip
		}
		cost := waves*float64(size)/rate + float64(size)*(1+c.cfg.EstimatedRatio)/bandwidth + rtt.Seconds()
		if cost < bestCost || (cost == bestCost && m.NodeID < best.NodeID) {
			best = m
			bestCost = cost
		}
	}
	if best.NodeID == "" || (!c.cfg.ForceRemote && bestCost >= localCost) {
		return Member{}, false
	}
	c.inFlight[best.NodeID]++
	return best, true
}
func (c *Codec) releaseMember(m Member) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.inFlight[m.NodeID]--
	if c.inFlight[m.NodeID] == 0 {
		delete(c.inFlight, m.NodeID)
	}
}

func (c *Codec) Encode(ctx context.Context, raw []byte, dst io.Writer) (codec.Stats, error) {
	if int64(len(raw)) > c.cfg.MaxChunkBytes {
		return codec.Stats{}, ErrInvalid
	}
	release, err := c.limit.acquire(ctx)
	if err != nil {
		c.rejected.Add(1)
		return codec.Stats{}, err
	}
	defer release()
	rawHash := Hash(raw)
	var encoded []byte
	name := ""
	remoteErr := error(nil)
	if member, selected := c.selectMember(int64(len(raw))); selected {
		c.remoteAttempts.Add(1)
		var release func()
		encoded, name, release, remoteErr = c.remote(ctx, member, raw, rawHash)
		if release != nil {
			defer release()
		}
		c.releaseMember(member)
		if remoteErr == nil {
			c.remoteSuccess.Add(1)
		}
	} else {
		c.localSelections.Add(1)
	}
	if err = ctx.Err(); err != nil {
		return codec.Stats{}, err
	}
	if name == "" {
		if remoteErr != nil {
			c.cpuFallbacks.Add(1)
		}
		encoded, name, err = encode(ctx, c.cfg.Local, c.algorithm, raw)
		if err != nil {
			return codec.Stats{}, fmt.Errorf("CPU compression: %w", err)
		}
		result := Result{Version: Version, Job: Job{RawHash: rawHash, RawSize: int64(len(raw)), Algorithm: c.algorithm}, Codec: name, EncodedSize: int64(len(encoded)), EncodedHash: Hash(encoded)}
		if err = c.verifyBytes(ctx, result, encoded); err != nil {
			return codec.Stats{}, err
		}
	}
	if err = ctx.Err(); err != nil {
		return codec.Stats{}, err
	}
	n, err := dst.Write(encoded)
	if err == nil && n != len(encoded) {
		err = io.ErrShortWrite
	}
	return codec.Stats{Name: name, RawSize: int64(len(raw)), StoredSize: int64(n)}, err
}

func (c *Codec) remote(ctx context.Context, m Member, raw []byte, rawHash string) ([]byte, string, func(), error) {
	remoteCtx, cancel := context.WithTimeout(ctx, c.cfg.RemoteTimeout)
	defer cancel()
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, "", nil, err
	}
	j := Job{Version: Version, Operation: EncodeOperation, NodeID: m.NodeID, StorageIncarnation: m.StorageIncarnation, RequestID: hex.EncodeToString(id[:]), Algorithm: c.algorithm, RawHash: rawHash, RawSize: int64(len(raw))}
	j.NamespaceID = c.cfg.NamespaceID
	if j.NamespaceID != "" {
		j.Version = 2
	}
	u, err := endpointURL(m.Endpoint)
	if err != nil {
		return nil, "", nil, err
	}
	r, err := http.NewRequestWithContext(remoteCtx, http.MethodPost, u, bytes.NewReader(raw))
	if err != nil {
		return nil, "", nil, err
	}
	r.Header.Set("Content-Type", "application/octet-stream")
	r.Header.Set("Content-Encoding", "identity")
	if err = SetJob(r, j); err != nil {
		return nil, "", nil, err
	}
	if err = c.cfg.Authorize(r, j); err != nil {
		return nil, "", nil, err
	}
	resp, err := c.http.Do(r)
	if err != nil {
		return nil, "", nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return nil, "", nil, fmt.Errorf("compute HTTP %d: %s", resp.StatusCode, b)
	}
	result, err := ResponseResult(resp)
	if err != nil || result.Validate(c.cfg.MaxChunkBytes) != nil || result.Job != j || resp.ContentLength != result.EncodedSize || resp.Header.Get("Content-Type") != "application/octet-stream" || (resp.Header.Get("Content-Encoding") != "" && resp.Header.Get("Content-Encoding") != "identity") {
		return nil, "", nil, ErrIntegrity
	}
	if err = c.cfg.VerifyResponse(resp, result); err != nil {
		return nil, "", nil, err
	}
	encoded := c.responsePool.get(result.EncodedSize)
	release := func() { c.responsePool.put(encoded) }
	err = readExactInto(remoteCtx, resp.Body, encoded)
	if err != nil {
		release()
		return nil, "", nil, err
	}
	if err = c.verifyBytes(remoteCtx, result, encoded); err != nil {
		release()
		return nil, "", nil, err
	}
	return encoded, result.Codec, release, nil
}

// verifyBytes hashes decoder output through a writer capped at the exact raw
// size. A corrupt compressed stream cannot allocate an unbounded raw buffer or
// leak partial output into the caller's destination.
func (c *Codec) verifyBytes(ctx context.Context, result Result, encoded []byte) error {
	if int64(len(encoded)) != result.EncodedSize || Hash(encoded) != result.EncodedHash {
		return ErrIntegrity
	}
	if result.Codec == "raw" {
		if int64(len(encoded)) != result.Job.RawSize || Hash(encoded) != result.Job.RawHash {
			return ErrIntegrity
		}
		return nil
	}
	if result.Codec != c.algorithm {
		return ErrIntegrity
	}
	out := &hashWriter{ctx: ctx, limit: result.Job.RawSize, hash: xxh3.New()}
	if err := c.cfg.Local.Decode(ctx, bytes.NewReader(encoded), out); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return fmt.Errorf("%w: decode: %v", ErrIntegrity, err)
	}
	sum := out.hash.Sum128().Bytes()
	if out.n != result.Job.RawSize || hex.EncodeToString(sum[:]) != result.Job.RawHash {
		return ErrIntegrity
	}
	return ctx.Err()
}

type hashWriter struct {
	ctx      context.Context
	limit, n int64
	hash     *xxh3.Hasher
}

func (w *hashWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	if int64(len(p)) > w.limit-w.n {
		return 0, ErrIntegrity
	}
	n, err := w.hash.Write(p)
	w.n += int64(n)
	return n, err
}
func (c *Codec) Decode(ctx context.Context, src io.Reader, dst io.Writer) error {
	return c.cfg.Local.Decode(ctx, src, dst)
}

var _ codec.Codec = (*Codec)(nil)
