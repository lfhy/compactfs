package codec

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"sync"

	fpgagzip "github.com/lfhy/fpga-gzip"
)

// FPGA uses the fpga-gzip SDK for one complete chunk. The shell needs the
// chunk length before H2C starts, which is naturally available at this layer.
type FPGA struct {
	Hardware fpgagzip.Hardware
	// OpenHardware optionally supplies a fresh XDMA handle for each chunk. The
	// current fpga-gzip pipeline closes its H2C/C2H streams when one bounded
	// transaction ends, so a reusable FUSE mount must open a new handle before
	// the next chunk. Hardware remains supported for callers that intentionally
	// own a one-shot or compatible reusable implementation.
	OpenHardware func() (fpgagzip.Hardware, error)
	Options      fpgagzip.Options
	Report       func(fpgagzip.Progress)
	mu           sync.Mutex
	disabled     bool
	lastErr      error
}

func (f *FPGA) Name() string { return "fpga-gzip" }

func (f *FPGA) Encode(ctx context.Context, raw []byte, dst io.Writer) (Stats, error) {
	if f == nil || (f.Hardware == nil && f.OpenHardware == nil) {
		return Stats{}, ErrUnavailable
	}
	// The current XDMA shell exposes one H2C/C2H stream pair. Multiple compactfs
	// workers may call Encode concurrently, so serialize complete transactions
	// on a shared hardware handle.
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.disabled {
		if f.lastErr == nil {
			return Stats{}, ErrUnavailable
		}
		return Stats{}, fmt.Errorf("%w: FPGA circuit breaker is open: %v", ErrUnavailable, f.lastErr)
	}
	hardware := f.Hardware
	var closeHardware func() error
	if f.OpenHardware != nil {
		var err error
		hardware, err = f.OpenHardware()
		if err != nil {
			f.disabled = true
			f.lastErr = err
			return Stats{}, err
		}
		if hardware == nil {
			f.disabled = true
			f.lastErr = ErrUnavailable
			return Stats{}, ErrUnavailable
		}
		if closer, ok := hardware.(interface{ Close() error }); ok {
			closeHardware = closer.Close
		}
		if closeHardware != nil {
			defer func() { _ = closeHardware() }()
		}
	}
	// Published v0.0.2 predates firmware identities. Guard its gzip-only path
	// before the SDK can reset or start a different algorithm's image.
	if registers, ok := hardware.(interface {
		ReadReg32(context.Context, uint32) (uint32, error)
	}); ok {
		magic, err := registers.ReadReg32(ctx, 0x44)
		if err != nil {
			return Stats{}, err
		}
		if magic == 0x434d5058 {
			algorithm, err := registers.ReadReg32(ctx, 0x4c)
			if err != nil {
				return Stats{}, err
			}
			if algorithm != 2 {
				return Stats{}, fmt.Errorf("%w: loaded firmware algorithm %d is not gzip", ErrUnavailable, algorithm)
			}
		}
	}
	counted := &countingWriter{dst: dst}
	trailer := &gzipTrailerWriter{dst: counted}
	result, err := fpgagzip.CompressReader(ctx, bytes.NewReader(raw), uint64(len(raw)), trailer, hardware, f.Options, f.Report)
	if err == nil {
		if checked, ok := any(result).(interface{ InputChecksumIEEE() uint32 }); ok {
			err = trailer.verifyChecksum(len(raw), checked.InputChecksumIEEE())
		} else {
			err = trailer.verify(raw)
		}
	}
	if err != nil {
		// A failed XDMA transaction can leave the shell busy. Do not submit
		// every queued chunk to the same dead stream; the chunk store will use
		// its configured CPU fallback immediately after this first failure.
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			f.disabled = true
			f.lastErr = err
		}
		return Stats{}, err
	}
	return Stats{Name: f.Name(), RawSize: int64(len(raw)), StoredSize: counted.n}, nil
}

// Retain a storage-boundary CRC32/ISIZE check in addition to the SDK's stream
// validation before allowing an FPGA chunk into storage.
type gzipTrailerWriter struct {
	dst  io.Writer
	tail [8]byte
	n    int64
}

func (w *gzipTrailerWriter) Write(p []byte) (int, error) {
	n, err := w.dst.Write(p)
	if n >= len(w.tail) {
		copy(w.tail[:], p[n-len(w.tail):n])
	} else if n > 0 {
		copy(w.tail[:], w.tail[n:])
		copy(w.tail[len(w.tail)-n:], p[:n])
	}
	w.n += int64(n)
	return n, err
}

func (w *gzipTrailerWriter) verify(raw []byte) error {
	return w.verifyChecksum(len(raw), crc32.ChecksumIEEE(raw))
}

func (w *gzipTrailerWriter) verifyChecksum(length int, checksum uint32) error {
	if w.n < 18 || binary.LittleEndian.Uint32(w.tail[:4]) != checksum ||
		binary.LittleEndian.Uint32(w.tail[4:]) != uint32(length) {
		return errors.New("FPGA gzip CRC32/ISIZE does not match input chunk")
	}
	return nil
}

// ResetHealth re-enables FPGA submissions after the device has been
// reprogrammed or its XDMA streams have been repaired. It is safe to call
// while other goroutines are waiting in Encode.
func (f *FPGA) ResetHealth() {
	if f == nil {
		return
	}
	f.mu.Lock()
	f.disabled = false
	f.lastErr = nil
	f.mu.Unlock()
}

// Health reports the first error that opened the FPGA circuit breaker. A nil
// error means the codec is currently allowed to submit work.
func (f *FPGA) Health() error {
	if f == nil {
		return ErrUnavailable
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.disabled {
		if f.Hardware == nil && f.OpenHardware == nil {
			return ErrUnavailable
		}
		return nil
	}
	if f.lastErr == nil {
		return ErrUnavailable
	}
	return fmt.Errorf("%w: FPGA circuit breaker is open: %v", ErrUnavailable, f.lastErr)
}

func (f *FPGA) Decode(ctx context.Context, src io.Reader, dst io.Writer) error {
	// The FPGA shell emits standard gzip; decompression remains CPU-side unless
	// a future shell exposes a corresponding decode protocol.
	gzipCodec, err := NewGzip(0)
	if err != nil {
		return err
	}
	return gzipCodec.Decode(ctx, src, dst)
}

// Fallback retries into a private buffer so a failed primary codec cannot
// leave partial bytes in the caller's destination.
type Fallback struct {
	Primary  Codec
	Fallback Codec
}

func (f Fallback) Name() string { return f.Primary.Name() }

func (f Fallback) Encode(ctx context.Context, raw []byte, dst io.Writer) (Stats, error) {
	if f.Primary == nil {
		return Stats{}, errors.New("primary codec is nil")
	}
	var buffer bytes.Buffer
	stats, err := f.Primary.Encode(ctx, raw, &buffer)
	if err == nil {
		_, err = io.Copy(dst, &buffer)
		return stats, err
	}
	if f.Fallback == nil {
		return Stats{}, err
	}
	buffer.Reset()
	stats, fallbackErr := f.Fallback.Encode(ctx, raw, &buffer)
	if fallbackErr != nil {
		return Stats{}, errors.Join(err, fallbackErr)
	}
	_, copyErr := io.Copy(dst, &buffer)
	return stats, copyErr
}

func (f Fallback) Decode(ctx context.Context, src io.Reader, dst io.Writer) error {
	if f.Primary == nil {
		return errors.New("primary codec is nil")
	}
	return f.Primary.Decode(ctx, src, dst)
}
