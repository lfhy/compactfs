package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
)

type ClientConfig struct {
	HTTPClient     *http.Client
	MaxObjectBytes int64
	MaxConcurrent  int
	Authorize      func(*http.Request, Operation, Transfer) error
	VerifyResponse func(*http.Response, Operation, Transfer) error
	VerifyReceipt  func(Receipt) error
}

// Client owns its default HTTP transport. Caller-provided clients are borrowed.
// Get returns verified, owned bytes, never an unverified live network reader.
type Client struct {
	cfg   ClientConfig
	http  *http.Client
	slots chan struct{}
	owned *http.Transport
}

func NewClient(cfg ClientConfig) (*Client, error) {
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
	c := &Client{cfg: cfg, slots: make(chan struct{}, cfg.MaxConcurrent)}
	if cfg.HTTPClient != nil {
		copy := *cfg.HTTPClient
		copy.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		c.http = &copy
	} else {
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.Proxy = nil
		t.DisableCompression = true
		t.MaxConnsPerHost = cfg.MaxConcurrent * 2
		t.MaxIdleConnsPerHost = cfg.MaxConcurrent * 2
		t.MaxIdleConns = cfg.MaxConcurrent * 4
		t.ResponseHeaderTimeout = 30 * time.Second
		t.MaxResponseHeaderBytes = maxMetadataBytes * 2
		c.owned = t
		c.http = &http.Client{Transport: t, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	return c, nil
}

func (c *Client) Close() {
	if c.owned != nil {
		c.owned.CloseIdleConnections()
	}
}
func (c *Client) acquire(ctx context.Context) error {
	select {
	case c.slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) request(ctx context.Context, method, endpoint string, t Transfer, body io.Reader) (*http.Request, error) {
	u, err := endpointURL(endpoint, t.Descriptor.ObjectID)
	if err != nil {
		return nil, err
	}
	if method == http.MethodPut && t.Descriptor.EncodedSize == 0 {
		if body != nil {
			var extra [1]byte
			if n, readErr := io.ReadFull(contextReader{ctx, body}, extra[:]); n != 0 || !errors.Is(readErr, io.EOF) {
				return nil, ErrIntegrity
			}
		}
		body = nil // Explicit empty body; avoid HTTP's unknown-length encoding.
	}
	// HTTP owns its request body, while the input reader remains caller-owned.
	// Hide an optional Close method so cancellation cannot close caller files.
	var ownedBody io.Reader
	if body != nil {
		ownedBody = contextReader{ctx, body}
	}
	r, err := http.NewRequestWithContext(ctx, method, u, ownedBody)
	if err != nil {
		return nil, err
	}
	if err = SetTransfer(r, t); err != nil {
		return nil, err
	}
	op := Read
	if method == http.MethodHead {
		op = Write
	}
	if method == http.MethodPut {
		op = Write
		r.ContentLength = t.Descriptor.EncodedSize
		r.Header.Set("Content-Type", "application/octet-stream")
		r.Header.Set("Content-Encoding", "identity")
	} else if method == http.MethodPost {
		op = Transform
		r.ContentLength = 0
	}
	if c.cfg.Authorize != nil {
		if err = c.cfg.Authorize(r, op, t); err != nil {
			return nil, err
		}
	}
	return r, nil
}

func validateNode(node Node, t Transfer) error {
	if node.NodeID == "" || node.NodeID != t.NodeID || t.StorageIncarnation == "" || len(node.Endpoints) == 0 || len(node.Endpoints) > 2 {
		return ErrInvalid
	}
	for _, endpoint := range node.Endpoints {
		if _, err := endpointURL(endpoint, t.Descriptor.ObjectID); err != nil {
			return err
		}
	}
	return nil
}

// Put deliberately chooses only the first endpoint. A failed/uncertain PUT is
// resolved by the caller using its original upload/attempt, never raced here.
func (c *Client) Put(ctx context.Context, node Node, t Transfer, body io.Reader) (Receipt, error) {
	var receipt Receipt
	if err := t.Descriptor.Validate(c.cfg.MaxObjectBytes); err != nil {
		return receipt, err
	}
	if err := validateNode(node, t); err != nil {
		return receipt, err
	}
	if err := c.acquire(ctx); err != nil {
		return receipt, err
	}
	defer func() { <-c.slots }()
	r, err := c.request(ctx, http.MethodPut, node.Endpoints[0], t, body)
	if err != nil {
		return receipt, err
	}
	resp, err := c.http.Do(r)
	if err != nil {
		return receipt, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return receipt, responseError(resp)
	}
	if c.cfg.VerifyResponse != nil {
		if err = c.cfg.VerifyResponse(resp, Write, t); err != nil {
			return receipt, err
		}
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxMetadataBytes+1))
	if err != nil {
		return receipt, err
	}
	if len(b) > maxMetadataBytes || json.Unmarshal(b, &receipt) != nil || receipt.Transfer != t || receipt.DurableAt.IsZero() {
		return Receipt{}, ErrIntegrity
	}
	if c.cfg.VerifyReceipt != nil {
		if err = c.cfg.VerifyReceipt(receipt); err != nil {
			return Receipt{}, err
		}
	}
	return receipt, nil
}

// Transform asks one Data node to encode the raw representation it already
// stores into the exact target descriptor. It has no request body, so an old
// Data node can reject the optional operation before touching storage and the
// placement caller can safely fall back to Put.
func (c *Client) Transform(ctx context.Context, node Node, t Transfer) (Receipt, error) {
	var receipt Receipt
	if err := t.Descriptor.Validate(c.cfg.MaxObjectBytes); err != nil {
		return receipt, err
	}
	if t.Descriptor.Codec == "raw" || t.UploadID == "" || t.AttemptID == "" {
		return receipt, ErrInvalid
	}
	if err := validateNode(node, t); err != nil {
		return receipt, err
	}
	if err := c.acquire(ctx); err != nil {
		return receipt, err
	}
	defer func() { <-c.slots }()
	r, err := c.request(ctx, http.MethodPost, node.Endpoints[0], t, nil)
	if err != nil {
		return receipt, err
	}
	resp, err := c.http.Do(r)
	if err != nil {
		return receipt, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotImplemented || resp.StatusCode == http.StatusMethodNotAllowed || resp.StatusCode == http.StatusNotFound {
		return receipt, backend.ErrNotSupported
	}
	if resp.StatusCode == http.StatusConflict {
		return receipt, ErrConflict
	}
	if resp.StatusCode == http.StatusUnprocessableEntity {
		return receipt, ErrIntegrity
	}
	if resp.StatusCode != http.StatusOK {
		return receipt, responseError(resp)
	}
	if c.cfg.VerifyResponse != nil {
		if err = c.cfg.VerifyResponse(resp, Transform, t); err != nil {
			return receipt, err
		}
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxMetadataBytes+1))
	if err != nil {
		return receipt, err
	}
	if len(b) > maxMetadataBytes || json.Unmarshal(b, &receipt) != nil || receipt.Transfer != t || receipt.DurableAt.IsZero() {
		return Receipt{}, ErrIntegrity
	}
	if c.cfg.VerifyReceipt != nil {
		if err = c.cfg.VerifyReceipt(receipt); err != nil {
			return Receipt{}, err
		}
	}
	return receipt, nil
}

type candidate struct {
	index    int
	response *http.Response
	err      error
}

// Get races at most two endpoints belonging to one node. It cancels the
// losing request immediately after selecting legal headers. If the winner's
// body fails integrity, the canceled alternative is retried once sequentially.
func (c *Client) Get(ctx context.Context, node Node, t Transfer) ([]byte, error) {
	if err := t.Descriptor.Validate(c.cfg.MaxObjectBytes); err != nil {
		return nil, err
	}
	if err := validateNode(node, t); err != nil {
		return nil, err
	}
	if err := c.acquire(ctx); err != nil {
		return nil, err
	}
	defer func() { <-c.slots }()
	if len(node.Endpoints) == 1 {
		resp, err := c.open(ctx, node.Endpoints[0], t)
		if err != nil {
			return nil, errors.Join(err)
		}
		data, readErr := readVerified(resp, t.Descriptor)
		_ = resp.Body.Close()
		if readErr != nil {
			return nil, errors.Join(readErr)
		}
		return data, nil
	}
	candidates := make(chan candidate, len(node.Endpoints))
	cancels := make([]context.CancelFunc, len(node.Endpoints))
	var workers sync.WaitGroup
	for i, endpoint := range node.Endpoints {
		i, endpoint := i, endpoint
		requestCtx, cancel := context.WithCancel(ctx)
		cancels[i] = cancel
		workers.Add(1)
		go func() {
			defer workers.Done()
			resp, err := c.open(requestCtx, endpoint, t)
			candidates <- candidate{i, resp, err}
		}()
	}
	// Every worker always sends to a fully buffered channel. After cancellation
	// drain closes bodies which lost their race before their result was read.
	defer func() {
		for _, cancel := range cancels {
			cancel()
		}
		workers.Wait()
		for len(candidates) > 0 {
			v := <-candidates
			if v.response != nil {
				_ = v.response.Body.Close()
			}
		}
	}()
	var errs []error
	failed := make(map[int]bool)
	for range node.Endpoints {
		v := <-candidates
		if v.err != nil {
			failed[v.index] = true
			errs = append(errs, v.err)
			continue
		}
		for i, cancel := range cancels {
			if i != v.index {
				cancel()
			}
		}
		data, err := readVerified(v.response, t.Descriptor)
		_ = v.response.Body.Close()
		cancels[v.index]()
		if err == nil {
			return data, nil
		}
		errs = append(errs, err)
		for i, endpoint := range node.Endpoints {
			if i == v.index || failed[i] {
				continue
			}
			resp, openErr := c.open(ctx, endpoint, t)
			if openErr != nil {
				errs = append(errs, openErr)
				continue
			}
			data, readErr := readVerified(resp, t.Descriptor)
			_ = resp.Body.Close()
			if readErr == nil {
				return data, nil
			}
			errs = append(errs, readErr)
		}
		return nil, errors.Join(errs...)
	}
	return nil, errors.Join(errs...)
}

func (c *Client) open(ctx context.Context, endpoint string, t Transfer) (*http.Response, error) {
	r, err := c.request(ctx, http.MethodGet, endpoint, t, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(r)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*http.Response, error) { _ = resp.Body.Close(); return nil, err }
	if resp.StatusCode != http.StatusOK {
		return fail(responseError(resp))
	}
	var d Descriptor
	if decodeHeader(resp.Header.Get(DescriptorHeader), &d) != nil || d != t.Descriptor || resp.Header.Get(NodeHeader) != t.NodeID || resp.Header.Get(StorageHeader) != t.StorageIncarnation || resp.ContentLength != d.EncodedSize || resp.Header.Get("Content-Type") != "application/octet-stream" || (resp.Header.Get("Content-Encoding") != "" && resp.Header.Get("Content-Encoding") != "identity") {
		return fail(ErrIntegrity)
	}
	if c.cfg.VerifyResponse != nil {
		if err = c.cfg.VerifyResponse(resp, Read, t); err != nil {
			return fail(err)
		}
	}
	return resp, nil
}

func readVerified(resp *http.Response, d Descriptor) ([]byte, error) {
	// The descriptor was bounded before allocation. Exact allocation avoids
	// repeated growth/copies for the common multi-megabyte chunk path.
	b := make([]byte, int(d.EncodedSize))
	_, err := io.ReadFull(resp.Body, b)
	if err != nil {
		return nil, err
	}
	var extra [1]byte
	n, endErr := resp.Body.Read(extra[:])
	if n != 0 || !errors.Is(endErr, io.EOF) || chunk.Hash(b) != d.EncodedHash {
		return nil, ErrIntegrity
	}
	return b, nil
}

// HTTPStatusError preserves the status and any machine-readable authorization
// code from a bounded non-success response. Callers must still prove that the
// exact operation was rejected before deciding whether a retry is safe.
type HTTPStatusError struct {
	StatusCode int
	AuthCode   string
	Message    string
}

func (e *HTTPStatusError) Error() string {
	return fmt.Sprintf("data HTTP %d: %s", e.StatusCode, e.Message)
}

// IsAuthenticationFailure identifies a definitive 403 whose control-layer
// authorization error was unauthenticated. The data server authorizes before
// reading a PUT body, so this response proves that no body was admitted.
func IsAuthenticationFailure(err error) bool {
	var status *HTTPStatusError
	return errors.As(err, &status) && status.StatusCode == http.StatusForbidden &&
		status.AuthCode == cluster.CodeUnauthenticated
}

// IsCapacityBusy identifies the definitive pre-admission refusal the data
// server returns when its bounded operation slots are full. The server answers
// before reading the body, taking the object lock or touching staging state, so
// re-sending the identical immutable transfer is safe. It must not be used for
// other 503s such as an unavailable authority gate.
func IsCapacityBusy(err error) bool {
	var status *HTTPStatusError
	return errors.As(err, &status) && status.StatusCode == http.StatusServiceUnavailable &&
		status.Message == ErrBusy.Error()
}

func responseError(resp *http.Response) error {
	message, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
	return &HTTPStatusError{
		StatusCode: resp.StatusCode,
		AuthCode:   resp.Header.Get(AuthorizationCodeHeader),
		Message:    strings.TrimSpace(string(message)),
	}
}
