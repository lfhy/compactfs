package codec

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	fpgagzip "github.com/lfhy/fpga-gzip"
)

func TestFPGAGroupParallelFailureIsolation(t *testing.T) {
	entered := make(chan int, 2)
	release := make(chan struct{})
	cores := make([]*FPGA, 2)
	for i := range cores {
		i := i
		cores[i] = &FPGA{OpenHardware: func() (fpgagzip.Hardware, error) {
			entered <- i
			<-release
			return nil, errors.New("injected hardware open failure")
		}}
	}
	g, err := NewFPGAGroup(cores...)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range cores {
		wg.Add(1)
		go func() { defer wg.Done(); _, _ = g.Encode(context.Background(), []byte("input"), io.Discard) }()
	}
	seen := map[int]bool{}
	for range cores {
		select {
		case i := <-entered:
			seen[i] = true
		case <-time.After(2 * time.Second):
			close(release)
			t.Fatal("independent cores serialized")
		}
	}
	if len(seen) != 2 {
		t.Fatal("same core acquired twice")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := g.Encode(ctx, nil, io.Discard); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	close(release)
	wg.Wait()
	if _, err := g.Encode(context.Background(), nil, io.Discard); !errors.Is(err, ErrUnavailable) {
		t.Fatal("dead cores resubmitted", err)
	}
}

func TestFPGAGroupRejectsSharedHandle(t *testing.T) {
	core := &FPGA{}
	for _, cores := range [][]*FPGA{nil, {nil}, {core, core}} {
		if _, err := NewFPGAGroup(cores...); err == nil {
			t.Fatal("invalid core group accepted")
		}
	}
}
