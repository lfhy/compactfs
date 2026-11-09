package cluster

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/codec"
)

type ServerConfig struct {
	NodeID             string
	StorageIncarnation string
	Codecs             map[string]codec.Codec
	MaxChunkBytes      int64
	MaxConcurrent      int
	QueueDepth         int
	Timeout            time.Duration
	// Guard serializes this complete request with authority/revocation updates.
	// It must retain admission until fn returns and must not recursively lock
	// operations used by Authorize/SignResponse. Static authorization may omit it.
	Guard        func(context.Context, func() error) error
	Authorize    func(*http.Request, Job) error
	SignResponse func(*http.Request, Result, http.Header) error
}
type Server struct {
	cfg          ServerConfig
	limit        *limiter
	rawPool      *chunkBufferPool
	encodedPool  *boundedBufferPool
	completed    atomic.Uint64
	failed       atomic.Uint64
	rejected     atomic.Uint64
	rawBytes     atomic.Uint64
	encodedBytes atomic.Uint64
}
type ServerStats struct {
	Active        int    `json:"active"`
	QueueDepth    int64  `json:"queue_depth"`
	MaxConcurrent int    `json:"max_concurrent"`
	Completed     uint64 `json:"completed"`
	Failed        uint64 `json:"failed"`
	Rejected      uint64 `json:"rejected"`
	RawBytes      uint64 `json:"raw_bytes"`
	EncodedBytes  uint64 `json:"encoded_bytes"`
}

func NewServer(cfg ServerConfig) (*Server, error) {
	if cfg.NodeID == "" || cfg.StorageIncarnation == "" || cfg.Authorize == nil || cfg.SignResponse == nil || len(cfg.Codecs) == 0 {
		return nil, errors.New("compute server requires identity, codecs, authorization and response signing")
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
	registered := make(map[string]codec.Codec, len(cfg.Codecs))
	for name, value := range cfg.Codecs {
		wire, ok := wireName(name)
		if !ok || wire != name || value == nil {
			return nil, ErrInvalid
		}
		actual, ok := wireName(value.Name())
		if !ok || actual != wire {
			return nil, errors.New("compute codec must produce its registered wire algorithm")
		}
		registered[name] = value
	}
	cfg.Codecs = registered
	concurrency := cap(limit.active)
	return &Server{cfg: cfg, limit: limit, rawPool: newChunkBufferPool(cfg.MaxChunkBytes, concurrency), encodedPool: newBoundedBufferPool(concurrency)}, nil
}
func (s *Server) Stats() ServerStats {
	return ServerStats{Active: len(s.limit.active), QueueDepth: s.limit.queued.Load(), MaxConcurrent: cap(s.limit.active), Completed: s.completed.Load(), Failed: s.failed.Load(), Rejected: s.rejected.Load(), RawBytes: s.rawBytes.Load(), EncodedBytes: s.encodedBytes.Load()}
}
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != EncodePath || r.URL.RawQuery != "" {
		http.NotFound(w, r)
		return
	}
	j, err := RequestJob(r)
	if err != nil || j.Validate(s.cfg.MaxChunkBytes) != nil || j.NodeID != s.cfg.NodeID || j.StorageIncarnation != s.cfg.StorageIncarnation || s.cfg.Codecs[j.Algorithm] == nil || r.ContentLength != j.RawSize || r.Header.Get("Content-Type") != "application/octet-stream" || (r.Header.Get("Content-Encoding") != "" && r.Header.Get("Content-Encoding") != "identity") {
		http.Error(w, ErrInvalid.Error(), http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.cfg.Timeout)
	defer cancel()
	r = r.WithContext(ctx)
	finishIO := boundServerIO(ctx, w)
	defer finishIO()
	serve := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		s.serveEncode(w, r, j)
		return nil
	}
	if s.cfg.Guard != nil {
		err = s.cfg.Guard(ctx, serve)
	} else {
		err = serve()
	}
	if err != nil && ctx.Err() == nil {
		http.Error(w, "compute admission failed", http.StatusForbidden)
	}
}

// HTTP owns r.Body and the underlying connection. The cancellation callback
// interrupts blocked network reads/writes; cleanup joins it before clearing the
// per-request deadlines, so a reused connection cannot inherit a stale callback.
func boundServerIO(ctx context.Context, w http.ResponseWriter) func() {
	control := http.NewResponseController(w)
	if deadline, ok := ctx.Deadline(); ok {
		_ = control.SetReadDeadline(deadline)
		_ = control.SetWriteDeadline(deadline)
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		_ = control.SetReadDeadline(time.Now())
		_ = control.SetWriteDeadline(time.Now())
	})
	return func() {
		if !stop() {
			<-done
		}
		_ = control.SetReadDeadline(time.Time{})
		_ = control.SetWriteDeadline(time.Time{})
	}
}

func (s *Server) serveEncode(w http.ResponseWriter, r *http.Request, j Job) {
	if err := s.cfg.Authorize(r, j); err != nil {
		http.Error(w, "compute authorization failed", http.StatusForbidden)
		return
	}
	ctx := r.Context()
	release, err := s.limit.acquire(ctx)
	if err != nil {
		s.rejected.Add(1)
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	defer release()
	raw := s.rawPool.get(j.RawSize)
	defer s.rawPool.put(raw)
	err = readExactInto(ctx, r.Body, raw)
	if err != nil || Hash(raw) != j.RawHash {
		s.failed.Add(1)
		http.Error(w, ErrIntegrity.Error(), http.StatusUnprocessableEntity)
		return
	}
	encoded := s.encodedPool.get()
	defer s.encodedPool.put(encoded)
	encodedBytes, name, err := encodeInto(ctx, s.cfg.Codecs[j.Algorithm], j.Algorithm, raw, encoded)
	if err != nil {
		s.failed.Add(1)
		http.Error(w, "compute encoding failed", http.StatusInternalServerError)
		return
	}
	result := Result{Version: Version, Job: j, Codec: name, EncodedHash: Hash(encodedBytes), EncodedSize: int64(len(encodedBytes))}
	if err = result.Validate(s.cfg.MaxChunkBytes); err != nil {
		s.failed.Add(1)
		http.Error(w, err.Error(), 500)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Encoding", "identity")
	w.Header().Set("Content-Length", strconv.Itoa(len(encodedBytes)))
	if err = setHeader(w.Header(), ResultHeader, result); err == nil {
		err = s.cfg.SignResponse(r, result, w.Header())
	}
	if err != nil {
		http.Error(w, "compute response signing failed", 500)
		return
	}
	if err = ctx.Err(); err != nil {
		return
	}
	if _, err = w.Write(encodedBytes); err != nil {
		s.failed.Add(1)
		panic(http.ErrAbortHandler)
	}
	// Small encoded results can otherwise remain in net/http's response buffer
	// after Write returns. Publish the complete response before Guard releases.
	if err = http.NewResponseController(w).Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
		s.failed.Add(1)
		panic(http.ErrAbortHandler)
	}
	s.completed.Add(1)
	s.rawBytes.Add(uint64(len(raw)))
	s.encodedBytes.Add(uint64(len(encodedBytes)))
}

// encode never publishes a partial encoder output. Overflow/no saving chooses
// the original raw representation; genuine encoder errors remain failures.
func encode(ctx context.Context, c codec.Codec, algorithm string, raw []byte) ([]byte, string, error) {
	// Allow ordinary frame overhead to complete. Aborting a valid FPGA stream
	// merely because it expands can trip the device's failure circuit breaker.
	// This uses the same bounded expansion allowance as the local worker.
	return encodeInto(ctx, c, algorithm, raw, new(boundedBuffer))
}

func encodeInto(ctx context.Context, c codec.Codec, algorithm string, raw []byte, out *boundedBuffer) ([]byte, string, error) {
	size := int64(len(raw))
	out.limit = size + size/8 + (1 << 20)
	stats, err := c.Encode(ctx, raw, out)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, "", ctxErr
	}
	if errors.Is(err, errOutputLimit) {
		return raw, "raw", nil
	}
	if err != nil {
		return nil, "", err
	}
	name, known := wireName(stats.Name)
	if !known || stats.RawSize != int64(len(raw)) || (name != algorithm && name != "raw") {
		return nil, "", fmt.Errorf("%w: encoder result metadata", ErrIntegrity)
	}
	if name == "raw" {
		// Existing worker codecs may return only a raw marker because their
		// caller already owns the unchanged input. Accept that representation.
		if stats.StoredSize != int64(len(raw)) || (out.Len() != 0 && !bytes.Equal(out.Bytes(), raw)) {
			return nil, "", ErrIntegrity
		}
		return raw, "raw", nil
	}
	if stats.StoredSize != int64(out.Len()) {
		return nil, "", ErrIntegrity
	}
	if out.Len() >= len(raw) {
		return raw, "raw", nil
	}
	return out.Bytes(), name, nil
}
