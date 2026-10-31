package codecworker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/lfhy/compactfs/codec"
)

const fileProtocol = "compactfs-file-v1"
const fileResultProtocol = "compactfs-files-v1"

// Shutdown stops new file requests and drains those already using a codec.
// The HTTP listener must first stop accepting requests. On expiry Close
// cancels the remaining requests before the hardware lease can be released.
func (s *Server) Shutdown(ctx context.Context) error {
	s.fileMu.Lock()
	s.closed = true
	s.fileMu.Unlock()
	done := make(chan struct{})
	go func() { s.fileWG.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		_ = s.Close()
		return ctx.Err()
	}
}

// Close cancels hijacked file requests, which http.Server.Shutdown does not
// own. Codecs finish before the worker releases its hardware lease.
func (s *Server) Close() error {
	s.fileMu.Lock()
	s.closed = true
	for connection, cancel := range s.fileConns {
		cancel()
		_ = connection.Close()
	}
	s.fileMu.Unlock()
	s.fileWG.Wait()
	return nil
}

func (s *Server) trackFile(connection net.Conn, cancel context.CancelFunc) bool {
	s.fileMu.Lock()
	defer s.fileMu.Unlock()
	if s.closed {
		return false
	}
	s.fileConns[connection] = cancel
	s.fileWG.Add(1)
	return true
}

func (s *Server) untrackFile(connection net.Conn) {
	s.fileMu.Lock()
	delete(s.fileConns, connection)
	s.fileMu.Unlock()
	s.fileWG.Done()
}

func parseEncodedResponse(response *http.Response, rawSize int64, bodySize int) (codec.Stats, error) {
	stats := codec.Stats{Name: response.Header.Get("X-Compactfs-Codec")}
	var err error
	stats.RawSize, err = strconv.ParseInt(response.Header.Get("X-Compactfs-Raw-Size"), 10, 64)
	if err != nil || stats.RawSize != rawSize {
		return codec.Stats{}, errors.New("invalid worker raw size")
	}
	stats.StoredSize, err = strconv.ParseInt(response.Header.Get("X-Compactfs-Stored-Size"), 10, 64)
	if err != nil || stats.StoredSize < 0 || stats.Name == "" {
		return codec.Stats{}, errors.New("invalid worker encoding metadata")
	}
	if stats.Name == "raw" {
		if bodySize != 0 || stats.StoredSize != rawSize {
			return codec.Stats{}, errors.New("invalid raw worker result")
		}
	} else if stats.StoredSize != int64(bodySize) {
		return codec.Stats{}, errors.New("invalid worker stored size")
	}
	return stats, nil
}

// EncodeFile shares an immutable read-only FD with a capable local worker.
// Other workers continue to use bounded HTTP byte bodies. Raw results leave
// dst empty so the chunk store can import the original file directly.
func (r *remote) EncodeFile(ctx context.Context, source *os.File, dst io.Writer) (codec.Stats, error) {
	c := r.client
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	info, err := source.Stat()
	if err != nil {
		return codec.Stats{}, err
	}
	c.mu.Lock()
	maximum, enabled := c.info.MaxChunkBytes, c.info.FileEncoding
	c.mu.Unlock()
	if maximum <= 0 || !info.Mode().IsRegular() || info.Size() < 0 || info.Size() > maximum {
		return codec.Stats{}, errors.New("file exceeds codec worker limit or is not a regular file")
	}
	if !enabled || !fileEncodingSupported {
		c.fileFallbacks.Add(1)
		input, release, err := fileInput(source, int(info.Size()))
		if err != nil {
			return codec.Stats{}, err
		}
		defer release()
		return r.Encode(ctx, input, dst)
	}
	buffer := c.buffers.Get().(*bytes.Buffer)
	defer func() { buffer.Reset(); c.buffers.Put(buffer) }()
	for {
		response, closeRequest, err := r.fileRequest(ctx, source, info.Size(), nil)
		if err == nil {
			if response.StatusCode != http.StatusOK {
				data, _ := io.ReadAll(io.LimitReader(response.Body, 4<<10))
				closeRequest()
				err = fmt.Errorf("codec worker file HTTP %d: %s", response.StatusCode, strings.TrimSpace(string(data)))
				c.record(nil, err)
				if response.StatusCode != http.StatusServiceUnavailable {
					return codec.Stats{}, err
				}
			} else if response.Header.Get("X-Compactfs-Protocol") != strconv.Itoa(ProtocolVersion) || response.ContentLength < 0 || response.ContentLength > wireLimit(maximum) {
				closeRequest()
				return codec.Stats{}, errors.New("invalid file worker response")
			} else {
				buffer.Reset()
				_, err = io.Copy(buffer, io.LimitReader(response.Body, wireLimit(maximum)+1))
				closeRequest()
				if err == nil && int64(buffer.Len()) == response.ContentLength {
					stats, err := parseEncodedResponse(response, info.Size(), buffer.Len())
					if err != nil {
						c.record(nil, err)
						return codec.Stats{}, err
					}
					if stats.Name != "raw" {
						n, writeErr := dst.Write(buffer.Bytes())
						err = writeErr
						if err == nil && n != buffer.Len() {
							err = io.ErrShortWrite
						}
					}
					c.record(response, err)
					if err == nil {
						c.fileRequests.Add(1)
						c.fileBytes.Add(info.Size())
					}
					return stats, err
				}
				if err == nil {
					err = io.ErrUnexpectedEOF
				}
			}
		}
		c.record(nil, err)
		if ctx.Err() != nil {
			return codec.Stats{}, fmt.Errorf("codec worker file request: %w", ctx.Err())
		}
		c.retries.Add(1)
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return codec.Stats{}, ctx.Err()
		case <-timer.C:
		}
	}
}

var _ codec.FileEncoder = (*remote)(nil)
