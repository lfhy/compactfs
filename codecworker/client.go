package codecworker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/codec"
)

type Client struct {
	socket     string
	timeout    time.Duration
	transport  *http.Transport
	http       *http.Client
	mu         sync.Mutex
	info       Info
	lastErr    error
	lastCodec  string
	fallbacks  int64
	prediction codec.PredictionMetrics
	retries    atomic.Int64
	buffers    sync.Pool
}

func NewClient(socket string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	transport := &http.Transport{MaxIdleConnsPerHost: 32, MaxConnsPerHost: 32,
		DisableCompression: true, IdleConnTimeout: time.Minute,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socket)
		}}
	return &Client{socket: socket, timeout: timeout, transport: transport,
		http:    &http.Client{Transport: transport},
		buffers: sync.Pool{New: func() any { return new(bytes.Buffer) }}}
}

func (c *Client) Close() error { c.transport.CloseIdleConnections(); return nil }

// Connect verifies protocol compatibility before a mount accepts writes.
func (c *Client) Connect(ctx context.Context) (Info, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	response, err := c.request(ctx, http.MethodGet, "/v1/info", nil)
	if err != nil {
		return Info{}, err
	}
	defer response.Body.Close()
	var info Info
	if err := json.NewDecoder(io.LimitReader(response.Body, 16<<10)).Decode(&info); err != nil {
		return Info{}, err
	}
	if info.Protocol != ProtocolVersion || info.MaxChunkBytes <= 0 || info.MaxChunkBytes > 1<<30 {
		return Info{}, fmt.Errorf("unsupported worker capabilities: %+v", info)
	}
	c.mu.Lock()
	c.info = info
	if info.Prediction != nil {
		c.prediction.Mode = info.Prediction.Mode
	}
	c.lastErr = nil
	c.mu.Unlock()
	return info, nil
}

// Codec returns a proxy with a stable on-disk encoding name. CPU and FPGA
// implementations of gzip can be updated without changing existing refs.
func (c *Client) Codec(name string) codec.Codec { return &remote{client: c, name: name} }

func (c *Client) record(response *http.Response, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastErr = err
	if response != nil {
		c.info.PID, _ = strconv.Atoi(response.Header.Get("X-Compactfs-Worker-Pid"))
		c.info.Version = response.Header.Get("X-Compactfs-Worker-Version")
		if name := response.Header.Get("X-Compactfs-Codec"); name != "" {
			c.lastCodec = name
			mode := response.Header.Get("X-Compactfs-Check-Mode")
			c.prediction.Mode = mode
			if mode == "deflate" || mode == "entropy" {
				raw, _ := strconv.ParseInt(response.Header.Get("X-Compactfs-Raw-Size"), 10, 64)
				sampled, _ := strconv.ParseInt(response.Header.Get("X-Compactfs-Check-Bytes"), 10, 64)
				nanos, _ := strconv.ParseInt(response.Header.Get("X-Compactfs-Check-Nanos"), 10, 64)
				if sampled > 0 && sampled <= raw && nanos >= 0 {
					c.prediction.Checks++
					c.prediction.RawBytes += raw
					c.prediction.SampleBytes += sampled
					c.prediction.Nanos += nanos
					if response.Header.Get("X-Compactfs-Check-Skipped") == "1" && name == "raw" {
						c.prediction.SkippedChunks++
						c.prediction.SkippedBytes += raw
					}
				}
				if response.Header.Get("X-Compactfs-Check-Error") == "1" {
					c.prediction.Errors++
				}
				for _, field := range []struct {
					header      string
					destination *float64
				}{
					{"X-Compactfs-Check-Ratio", &c.prediction.LastRatio},
					{"X-Compactfs-Check-Entropy", &c.prediction.LastEntropy},
				} {
					if value, parseErr := strconv.ParseFloat(response.Header.Get(field.header), 64); parseErr == nil && !math.IsNaN(value) && !math.IsInf(value, 0) && value >= 0 {
						*field.destination = value
					}
				}
			}
		}
		if response.Header.Get("X-Compactfs-Fallback") == "cpu-gzip" {
			c.fallbacks++
		}
	}
}

func (c *Client) request(ctx context.Context, method, path string, body []byte) (*http.Response, error) {
	backoff := 10 * time.Millisecond
	for {
		request, err := http.NewRequestWithContext(ctx, method, "http://compactfs-worker"+path, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		request.Header.Set("Content-Type", "application/octet-stream")
		response, err := c.http.Do(request)
		if err == nil && response.StatusCode == http.StatusOK {
			if response.Header.Get("X-Compactfs-Protocol") != strconv.Itoa(ProtocolVersion) {
				_ = response.Body.Close()
				return nil, errors.New("incompatible codec worker protocol")
			}
			return response, nil
		}
		if err == nil {
			data, _ := io.ReadAll(io.LimitReader(response.Body, 4<<10))
			_ = response.Body.Close()
			err = fmt.Errorf("codec worker HTTP %d: %s", response.StatusCode, strings.TrimSpace(string(data)))
			if response.StatusCode != http.StatusServiceUnavailable {
				c.record(response, err)
				return nil, err
			}
		}
		c.record(nil, err)
		if ctx.Err() != nil {
			return nil, fmt.Errorf("codec worker %s: %w", c.socket, ctx.Err())
		}
		c.retries.Add(1)
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, fmt.Errorf("codec worker %s: %w", c.socket, ctx.Err())
		case <-timer.C:
		}
		if backoff < 250*time.Millisecond {
			backoff *= 2
			if backoff > 250*time.Millisecond {
				backoff = 250 * time.Millisecond
			}
		}
	}
}

type remote struct {
	client *Client
	name   string
}

func (r *remote) Name() string { return r.name }

func (r *remote) Decoders() map[string]codec.Codec {
	r.client.mu.Lock()
	defer r.client.mu.Unlock()
	values := make(map[string]codec.Codec, len(r.client.info.Codecs))
	for _, name := range r.client.info.Codecs {
		values[name] = r.client.Codec(name)
	}
	return values
}
func (r *remote) Health() error {
	r.client.mu.Lock()
	defer r.client.mu.Unlock()
	return r.client.lastErr
}

func (r *remote) WorkerStatus() codec.WorkerStatus {
	c := r.client
	c.mu.Lock()
	defer c.mu.Unlock()
	status := codec.WorkerStatus{PID: c.info.PID, Socket: c.socket, Version: c.info.Version,
		Protocol: c.info.Protocol, Retries: c.retries.Load(), LastCodec: c.lastCodec, CPUFallbacks: c.fallbacks}
	if c.prediction.Mode != "" || c.prediction.Checks > 0 {
		prediction := c.prediction
		if prediction.Mode == "" {
			prediction.Mode = "none"
		}
		status.Prediction = &prediction
	}
	return status
}

// call buffers a complete response before publishing any bytes. A disconnected
// worker can therefore be retried without duplicating output in the caller.
func (r *remote) call(ctx context.Context, operation string, input []byte, dst io.Writer) (codec.Stats, error) {
	c := r.client
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	c.mu.Lock()
	maximum := c.info.MaxChunkBytes
	c.mu.Unlock()
	if maximum <= 0 {
		return codec.Stats{}, errors.New("codec worker client is not connected")
	}
	inputLimit := maximum
	if operation == "decode" {
		inputLimit = wireLimit(maximum)
	}
	if int64(len(input)) > inputLimit {
		return codec.Stats{}, errors.New("chunk exceeds codec worker limit")
	}
	buffer := c.buffers.Get().(*bytes.Buffer)
	defer func() { buffer.Reset(); c.buffers.Put(buffer) }()
	for {
		response, err := c.request(ctx, http.MethodPost, "/v1/"+operation+"?codec="+url.QueryEscape(r.name), input)
		if err != nil {
			return codec.Stats{}, err
		}
		limit := maximum
		if operation == "encode" {
			limit = wireLimit(maximum)
		}
		if response.ContentLength < 0 || response.ContentLength > limit {
			_ = response.Body.Close()
			return codec.Stats{}, errors.New("invalid codec worker response length")
		}
		buffer.Reset()
		_, err = io.Copy(buffer, io.LimitReader(response.Body, limit+1))
		_ = response.Body.Close()
		if err != nil {
			c.record(nil, err)
			if ctx.Err() != nil {
				return codec.Stats{}, ctx.Err()
			}
			c.retries.Add(1)
			timer := time.NewTimer(10 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return codec.Stats{}, ctx.Err()
			case <-timer.C:
			}
			continue
		}
		if int64(buffer.Len()) != response.ContentLength {
			return codec.Stats{}, errors.New("incomplete codec worker response")
		}
		stats := codec.Stats{}
		data := buffer.Bytes()
		if operation == "encode" {
			stats.Name = response.Header.Get("X-Compactfs-Codec")
			stats.RawSize, err = strconv.ParseInt(response.Header.Get("X-Compactfs-Raw-Size"), 10, 64)
			if err != nil || stats.RawSize != int64(len(input)) {
				return codec.Stats{}, errors.New("invalid worker raw size")
			}
			stats.StoredSize, err = strconv.ParseInt(response.Header.Get("X-Compactfs-Stored-Size"), 10, 64)
			if err != nil || stats.StoredSize < 0 || stats.Name == "" {
				return codec.Stats{}, errors.New("invalid worker encoding metadata")
			}
			if stats.Name == "raw" {
				if buffer.Len() != 0 || stats.StoredSize != int64(len(input)) {
					return codec.Stats{}, errors.New("invalid raw worker result")
				}
				data = input
			} else if stats.StoredSize != int64(buffer.Len()) {
				return codec.Stats{}, errors.New("invalid worker stored size")
			}
		}
		n, err := dst.Write(data)
		if err == nil && n != len(data) {
			err = io.ErrShortWrite
		}
		c.record(response, err)
		return stats, err
	}
}

func (r *remote) Encode(ctx context.Context, raw []byte, dst io.Writer) (codec.Stats, error) {
	return r.call(ctx, "encode", raw, dst)
}

func (r *remote) Decode(ctx context.Context, src io.Reader, dst io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r.client.mu.Lock()
	limit := wireLimit(r.client.info.MaxChunkBytes)
	r.client.mu.Unlock()
	data, err := io.ReadAll(io.LimitReader(src, limit+1))
	if err != nil {
		return err
	}
	if int64(len(data)) > limit {
		return errors.New("stored chunk exceeds codec worker limit")
	}
	_, err = r.call(ctx, "decode", data, dst)
	return err
}
