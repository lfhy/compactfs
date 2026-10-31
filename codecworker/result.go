package codecworker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/lfhy/compactfs/codec"
)

// EncodeFileResult shares input and a private output file with the worker.
// Every retry gets a new inode, so a disconnected worker cannot modify a later
// attempt or an object that has already been published.
func (r *remote) EncodeFileResult(ctx context.Context, source *os.File) (*codec.FileResult, error) {
	c := r.client
	c.mu.Lock()
	enabled, maximum := c.info.FileResults, c.info.MaxChunkBytes
	c.mu.Unlock()
	if !enabled || !fileEncodingSupported || !filepath.IsAbs(source.Name()) {
		return nil, codec.ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	info, err := source.Stat()
	if err != nil {
		return nil, err
	}
	if maximum <= 0 || !info.Mode().IsRegular() || info.Size() < 0 || info.Size() > maximum {
		return nil, errors.New("invalid file result input")
	}
	for {
		result, retry, err := r.fileResultAttempt(ctx, source, info.Size(), maximum)
		if err == nil {
			return result, nil
		}
		c.record(nil, err)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if !retry {
			return nil, err
		}
		c.retries.Add(1)
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func (r *remote) fileResultAttempt(ctx context.Context, source *os.File, rawSize, maximum int64) (_ *codec.FileResult, retry bool, resultErr error) {
	output, err := os.CreateTemp(filepath.Dir(source.Name()), ".codec-output-")
	if err != nil {
		return nil, false, err
	}
	keep := false
	defer func() {
		_ = output.Close()
		if !keep {
			_ = os.Remove(output.Name())
		}
	}()
	response, closeRequest, err := r.fileRequest(ctx, source, rawSize, output)
	if err != nil {
		return nil, true, err
	}
	defer closeRequest()
	if response.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(io.LimitReader(response.Body, 4<<10))
		return nil, response.StatusCode == http.StatusServiceUnavailable, fmt.Errorf("file result HTTP %d: %s", response.StatusCode, data)
	}
	if response.Header.Get("X-Compactfs-Protocol") != strconv.Itoa(ProtocolVersion) || response.ContentLength != 0 {
		return nil, false, errors.New("invalid file result response")
	}
	info, err := output.Stat()
	if err != nil {
		return nil, false, err
	}
	if info.Size() < 0 || info.Size() > wireLimit(maximum) {
		return nil, false, errors.New("encoded file exceeds worker limit")
	}
	stats, err := parseEncodedResponse(response, rawSize, int(info.Size()))
	if err != nil {
		return nil, false, err
	}
	result := &codec.FileResult{Stats: stats}
	if stats.Name != "raw" {
		readonly, err := os.Open(output.Name())
		if err != nil {
			return nil, false, err
		}
		current, err := readonly.Stat()
		if err != nil || !os.SameFile(info, current) {
			_ = readonly.Close()
			return nil, false, errors.New("encoded file pathname changed")
		}
		if err := output.Close(); err != nil {
			_ = readonly.Close()
			return nil, false, err
		}
		result.File = readonly
		keep = true
	}
	c := r.client
	c.record(response, nil)
	c.fileRequests.Add(1)
	c.fileBytes.Add(rawSize)
	c.fileOutputRequests.Add(1)
	if result.File != nil {
		c.fileOutputBytes.Add(stats.StoredSize)
	}
	return result, false, nil
}

var _ codec.FileResultEncoder = (*remote)(nil)
