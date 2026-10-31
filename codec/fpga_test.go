package codec

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	fpgagzip "github.com/lfhy/fpga-gzip"
)

func TestFPGATrailerRejectsWrongInput(t *testing.T) {
	input := bytes.Repeat([]byte("FPGA payload integrity"), 1000)
	gzip, _ := NewGzip(1)
	var encoded bytes.Buffer
	if _, err := gzip.Encode(context.Background(), input, &encoded); err != nil {
		t.Fatal(err)
	}
	for _, size := range []int{1, 7, 13, 4096} {
		writer := &gzipTrailerWriter{dst: io.Discard}
		data := encoded.Bytes()
		for len(data) > 0 {
			n := size
			if n > len(data) {
				n = len(data)
			}
			if _, err := writer.Write(data[:n]); err != nil {
				t.Fatal(err)
			}
			data = data[n:]
		}
		if err := writer.verify(input); err != nil {
			t.Fatal(err)
		}
		if err := writer.verify(bytes.Repeat([]byte("x"), len(input))); err == nil {
			t.Fatal("accepted unrelated input with equal length")
		}
	}
}

func TestFPGACircuitBreakerStopsRepeatedXDMAFailures(t *testing.T) {
	hardware := &failingHardware{}
	fpga := &FPGA{Hardware: hardware, Options: fpgagzip.DefaultOptions()}
	input := []byte("circuit-breaker")

	if _, err := fpga.Encode(context.Background(), input, new(bytes.Buffer)); err == nil {
		t.Fatal("first FPGA failure was not returned")
	}
	if got := atomic.LoadInt32(&hardware.writes); got != 1 {
		t.Fatalf("first call issued %d H2C writes, want 1", got)
	}
	if err := fpga.Health(); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Health = %v, want ErrUnavailable", err)
	}

	if _, err := fpga.Encode(context.Background(), input, new(bytes.Buffer)); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("second Encode = %v, want ErrUnavailable", err)
	}
	if got := atomic.LoadInt32(&hardware.writes); got != 1 {
		t.Fatalf("circuit breaker issued %d H2C writes, want 1", got)
	}

	fpga.ResetHealth()
	if err := fpga.Health(); err != nil {
		t.Fatalf("Health after reset = %v", err)
	}
}

type failingHardware struct {
	writes int32
}

func (f *failingHardware) WriteH2C([]byte) (int, error) {
	atomic.AddInt32(&f.writes, 1)
	return 0, errors.New("injected XDMA failure")
}

func (*failingHardware) ReadC2H([]byte) (int, error) { return 0, errors.New("not reached") }

func (*failingHardware) CloseStreams() error { return nil }

func (*failingHardware) Snapshot(context.Context) (fpgagzip.Snapshot, error) {
	return fpgagzip.Snapshot{}, nil
}

func (*failingHardware) TransferSnapshot(context.Context) (fpgagzip.Snapshot, error) {
	return fpgagzip.Snapshot{}, nil
}

func (*failingHardware) SoftReset(context.Context, time.Duration) error { return nil }

func (*failingHardware) Start(context.Context, uint64, time.Duration) error { return nil }

func (*failingHardware) StartC2HRequest(context.Context, uint32) error { return nil }

var _ fpgagzip.Hardware = (*failingHardware)(nil)
