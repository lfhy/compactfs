package codec

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	fpgagzip "github.com/lfhy/fpga-gzip"
)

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
