package codec

import (
	"context"
	"errors"
	"io"
	"sync"
)

// FPGAGroup schedules whole chunks on independent gzip cores. Each FPGA keeps
// its own transaction lock and circuit breaker; failed cores leave the group
// while healthy cores continue. A group must never share a stream/control bank.
type FPGAGroup struct {
	available chan *FPGA
	dead      chan struct{}
	mu        sync.Mutex
	live      int
}

func NewFPGAGroup(cores ...*FPGA) (*FPGAGroup, error) {
	if len(cores) == 0 {
		return nil, errors.New("FPGA group requires independent cores")
	}
	g := &FPGAGroup{available: make(chan *FPGA, len(cores)), dead: make(chan struct{}), live: len(cores)}
	seen := make(map[*FPGA]bool)
	for _, core := range cores {
		if core == nil || seen[core] {
			return nil, errors.New("FPGA group has nil or repeated core")
		}
		seen[core] = true
		g.available <- core
	}
	return g, nil
}

func (*FPGAGroup) Name() string { return "fpga-gzip" }

func (g *FPGAGroup) Encode(ctx context.Context, raw []byte, dst io.Writer) (Stats, error) {
	if err := ctx.Err(); err != nil {
		return Stats{}, err
	}
	var core *FPGA
	select {
	case core = <-g.available:
	case <-g.dead:
		return Stats{}, ErrUnavailable
	case <-ctx.Done():
		return Stats{}, ctx.Err()
	}
	defer func() {
		if core.Health() == nil {
			g.available <- core
			return
		}
		g.mu.Lock()
		g.live--
		if g.live == 0 {
			close(g.dead)
		}
		g.mu.Unlock()
	}()
	return core.Encode(ctx, raw, dst)
}

func (*FPGAGroup) Decode(ctx context.Context, src io.Reader, dst io.Writer) error {
	gzip, _ := NewGzip(0)
	return gzip.Decode(ctx, src, dst)
}
