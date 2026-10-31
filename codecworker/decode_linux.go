//go:build linux

package codecworker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/lfhy/compactfs/codec"
	"golang.org/x/sys/unix"
)

// DecodeFile keeps encoded input on its immutable file inode and places the
// decoded result in a private RAM-backed memfd. Only validated bytes are copied
// to dst, so retries cannot publish partial or duplicated data. Every attempt
// owns a different inode, including when a disconnected worker finishes late.
func (r *remote) DecodeFile(ctx context.Context, source *os.File, rawSize int64, dst io.Writer) error {
	c := r.client
	c.mu.Lock()
	enabled, maximum := c.info.FileDecoding, c.info.MaxChunkBytes
	c.mu.Unlock()
	if !enabled {
		return codec.ErrUnavailable
	}
	info, err := source.Stat()
	if err != nil {
		return err
	}
	if maximum <= 0 || !info.Mode().IsRegular() || info.Size() < 0 || info.Size() > wireLimit(maximum) || rawSize < 0 || rawSize > maximum {
		return errors.New("invalid file decode input or output size")
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	for {
		retry, err := r.decodeFileAttempt(ctx, source, info.Size(), rawSize, dst)
		if err == nil || errors.Is(err, codec.ErrUnavailable) {
			return err
		}
		c.record(nil, err)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !retry {
			return err
		}
		c.retries.Add(1)
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (r *remote) decodeFileAttempt(ctx context.Context, source *os.File, size, rawSize int64, dst io.Writer) (bool, error) {
	fd, err := unix.MemfdCreate("compactfs-decode", unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING)
	if err != nil {
		return false, fmt.Errorf("%w: memfd: %v", codec.ErrUnavailable, err)
	}
	output := os.NewFile(uintptr(fd), "compactfs-decode")
	defer output.Close()
	response, closeRequest, err := r.fileOperationRequest(ctx, source, size, output, "decode", rawSize)
	if err != nil {
		return true, err
	}
	defer closeRequest()
	if response.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(io.LimitReader(response.Body, 4<<10))
		return response.StatusCode == http.StatusServiceUnavailable, fmt.Errorf("file decode HTTP %d: %s", response.StatusCode, data)
	}
	declared, err := strconv.ParseInt(response.Header.Get("X-Compactfs-Raw-Size"), 10, 64)
	if err != nil || declared != rawSize || response.ContentLength != 0 || response.Header.Get("X-Compactfs-Protocol") != strconv.Itoa(ProtocolVersion) {
		return false, errors.New("invalid file decode response")
	}
	info, err := output.Stat()
	if err != nil || info.Size() != rawSize {
		return false, errors.New("invalid decoded file length")
	}
	// The worker closes its writable descriptor before acknowledging. Sealing
	// also prevents retained writable descriptors from changing published data.
	if _, err := unix.FcntlInt(output.Fd(), unix.F_ADD_SEALS, unix.F_SEAL_WRITE|unix.F_SEAL_GROW|unix.F_SEAL_SHRINK|unix.F_SEAL_SEAL); err != nil {
		return false, fmt.Errorf("seal decoded file: %w", err)
	}
	data, release, err := fileInput(output, int(rawSize))
	if err != nil {
		return false, err
	}
	defer release()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	n, err := dst.Write(data)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	r.client.record(response, err)
	if err == nil {
		r.client.fileDecodeRequests.Add(1)
		r.client.fileDecodeBytes.Add(rawSize)
	}
	return false, err
}

var _ codec.FileDecoder = (*remote)(nil)
