package codec

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"

	fpgagzip "github.com/lfhy/fpga-gzip"
)

// FPGA uses the fpga-gzip SDK for one complete chunk. The shell needs the
// chunk length before H2C starts, which is naturally available at this layer.
type FPGA struct {
	Hardware fpgagzip.Hardware
	Options  fpgagzip.Options
	Report   func(fpgagzip.Progress)
	mu       sync.Mutex
}

func (f *FPGA) Name() string { return "fpga-gzip" }

func (f *FPGA) Encode(ctx context.Context, raw []byte, dst io.Writer) (Stats, error) {
	if f == nil || f.Hardware == nil {
		return Stats{}, ErrUnavailable
	}
	// The current XDMA shell exposes one H2C/C2H stream pair. Multiple gzipfs
	// workers may call Encode concurrently, so serialize complete transactions
	// on a shared hardware handle.
	f.mu.Lock()
	defer f.mu.Unlock()
	counted := &countingWriter{dst: dst}
	_, err := fpgagzip.CompressReader(ctx, bytes.NewReader(raw), uint64(len(raw)), counted, f.Hardware, f.Options, f.Report)
	if err != nil {
		return Stats{}, err
	}
	return Stats{Name: f.Name(), RawSize: int64(len(raw)), StoredSize: counted.n}, nil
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
