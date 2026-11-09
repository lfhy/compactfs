package clusterdata

import (
	"context"
	"errors"
	"net/http"
	"sync"
)

// Probe chooses the first authenticated write endpoint among at most two
// approved addresses. It sends signed HEAD requests with no object body or
// storage mutation. It does not retry a PUT; the caller subsequently performs
// exactly one upload to the returned endpoint using its original transfer.
func (c *Client) Probe(ctx context.Context, node Node, t Transfer) (string, error) {
	if c.cfg.Authorize == nil || c.cfg.VerifyResponse == nil {
		return "", errors.New("write endpoint probe requires request and response authentication")
	}
	if err := t.Descriptor.Validate(c.cfg.MaxObjectBytes); err != nil {
		return "", err
	}
	if err := validateNode(node, t); err != nil {
		return "", err
	}
	if t.UploadID == "" || t.AttemptID == "" {
		return "", ErrInvalid
	}
	if err := c.acquire(ctx); err != nil {
		return "", err
	}
	defer func() { <-c.slots }()
	type result struct {
		endpoint string
		err      error
	}
	results := make(chan result, len(node.Endpoints))
	life, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	for _, endpoint := range node.Endpoints {
		workers.Add(1)
		go func(endpoint string) {
			defer workers.Done()
			results <- result{endpoint, c.probeEndpoint(life, endpoint, t)}
		}(endpoint)
	}
	var failures []error
	for range node.Endpoints {
		value := <-results
		if value.err == nil {
			return value.endpoint, nil
		}
		failures = append(failures, value.err)
	}
	return "", errors.Join(failures...)
}

func (c *Client) probeEndpoint(ctx context.Context, endpoint string, t Transfer) error {
	r, err := c.request(ctx, http.MethodHead, endpoint, t, nil)
	if err != nil {
		return err
	}
	response, err := c.http.Do(r)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return responseError(response)
	}
	var echoed Transfer
	var descriptor Descriptor
	if decodeHeader(response.Header.Get(TransferHeader), &echoed) != nil || echoed != t || decodeHeader(response.Header.Get(DescriptorHeader), &descriptor) != nil || descriptor != t.Descriptor || response.Header.Get(NodeHeader) != t.NodeID || response.Header.Get(StorageHeader) != t.StorageIncarnation || response.ContentLength != 0 || response.Header.Get("Content-Type") != "application/octet-stream" || response.Header.Get("Content-Encoding") != "identity" {
		return ErrIntegrity
	}
	return c.cfg.VerifyResponse(response, Write, t)
}
