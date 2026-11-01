package codec

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	fpgagzip "github.com/lfhy/fpga-gzip"
)

type FirmwareIdentity struct {
	Algorithm string
	Cores     int
	Build     uint64
}
type MultiFPGAOptions struct {
	Algorithm    string // gzip/lz4/zstd/minlz/raw, or auto to follow the loaded image
	UserDevice   string
	Cores        int
	OpenHardware func(core int) (fpgagzip.Hardware, error)
	BeforeOpen   func() error
	Options      fpgagzip.Options
	CPU          map[string]Codec
}

// MultiFPGA follows versioned images without binding a mount's decoder to the
// current image. A switch or hardware failure falls back to the same CPU format;
// auto uses the last observed format (gzip before the first successful probe).
// Failed cores are disabled for that build and re-enabled by a new image ID.
type MultiFPGA struct {
	options MultiFPGAOptions
	probe   func(context.Context, string) (FirmwareIdentity, error)
	encode  func(context.Context, string, []byte, io.Writer, fpgagzip.Hardware, fpgagzip.Options) error
	*multiFPGAState
}

type multiFPGAState struct {
	mu       sync.Mutex
	busy     [4]bool
	changed  chan struct{}
	identity FirmwareIdentity
	disabled map[int]error
}

func NewMultiFPGA(options MultiFPGAOptions) (*MultiFPGA, error) {
	if !MultiAlgorithmSDKAvailable {
		return nil, errors.New("多算法 FPGA 需要新版 SDK worker；使用 scripts/build-fpga-worker.sh 构建")
	}
	return newMultiFPGA(options, probeFirmware, encodeAccelerator)
}

func newMultiFPGA(options MultiFPGAOptions, probe func(context.Context, string) (FirmwareIdentity, error), encode func(context.Context, string, []byte, io.Writer, fpgagzip.Hardware, fpgagzip.Options) error) (*MultiFPGA, error) {
	if options.Cores < 1 || options.Cores > 4 || options.OpenHardware == nil || options.UserDevice == "" {
		return nil, errors.New("invalid multi-algorithm FPGA options")
	}
	if options.Algorithm != "auto" && options.Algorithm != "raw" && options.Algorithm != "gzip" && options.Algorithm != "lz4" && options.Algorithm != "zstd" && options.Algorithm != "minlz" {
		return nil, errors.New("unknown FPGA algorithm")
	}
	for _, name := range []string{"raw", "gzip", "lz4", "zstd"} {
		if options.CPU[name] == nil {
			return nil, fmt.Errorf("missing CPU %s codec", name)
		}
	}
	if options.Algorithm == "minlz" && options.CPU["minlz"] == nil {
		return nil, errors.New("missing CPU minlz codec")
	}
	if options.Options.RingSlots == 0 {
		options.Options = fpgagzip.DefaultOptions()
	}
	return &MultiFPGA{options: options, probe: probe, encode: encode, multiFPGAState: &multiFPGAState{changed: make(chan struct{}), disabled: make(map[int]error), identity: FirmwareIdentity{Algorithm: "gzip"}}}, nil
}

// WithAlgorithm selects a format while retaining the same core leases and
// health state. All aliases for one card in a worker must share this state:
// fpga-auto and fpga-lz4 can otherwise target the same DMA core concurrently.
func (m *MultiFPGA) WithAlgorithm(algorithm string) (*MultiFPGA, error) {
	if m == nil {
		return nil, ErrUnavailable
	}
	if algorithm != "auto" && algorithm != "raw" && algorithm != "gzip" && algorithm != "lz4" && algorithm != "zstd" && algorithm != "minlz" {
		return nil, errors.New("unknown FPGA algorithm")
	}
	if algorithm == "minlz" && m.options.CPU["minlz"] == nil {
		return nil, errors.New("missing CPU minlz codec")
	}
	copy := *m
	copy.options.Algorithm = algorithm
	return &copy, nil
}

func (m *MultiFPGA) Name() string { return "fpga-" + m.options.Algorithm }

func (m *MultiFPGA) Encode(ctx context.Context, raw []byte, dst io.Writer) (Stats, error) {
	if err := ctx.Err(); err != nil {
		return Stats{}, err
	}
	if len(raw) == 0 {
		return m.cpu(ctx, raw, dst, m.fallbackAlgorithm())
	}
	if m.options.BeforeOpen != nil {
		if err := m.options.BeforeOpen(); err != nil {
			return m.cpu(ctx, raw, dst, m.fallbackAlgorithm())
		}
	}
	identity, err := m.probe(ctx, m.options.UserDevice)
	if err != nil {
		return m.cpu(ctx, raw, dst, m.fallbackAlgorithm())
	}
	m.mu.Lock()
	if identity.Build != m.identity.Build || identity.Algorithm != m.identity.Algorithm {
		m.disabled = make(map[int]error)
	}
	m.identity = identity
	m.mu.Unlock()
	algorithm := m.options.Algorithm
	if algorithm == "auto" {
		algorithm = identity.Algorithm
	}
	if algorithm != identity.Algorithm {
		return m.cpu(ctx, raw, dst, algorithm)
	}
	limit := identity.Cores
	if limit == 0 || limit > m.options.Cores {
		limit = m.options.Cores
	}
	core, err := m.acquire(ctx, limit)
	if err != nil {
		if ctx.Err() != nil {
			return Stats{}, ctx.Err()
		}
		return m.cpu(ctx, raw, dst, algorithm)
	}
	defer m.release(core)
	hw, err := m.options.OpenHardware(core)
	if err != nil {
		return m.cpu(ctx, raw, dst, algorithm)
	}
	if close, ok := hw.(interface{ Close() error }); ok {
		defer close.Close()
	}
	var encoded bytes.Buffer
	err = m.encode(ctx, algorithm, raw, &encoded, hw, m.options.Options)
	if err != nil {
		if ctx.Err() != nil {
			return Stats{}, ctx.Err()
		}
		// Opening/probing/mismatches are transient. Only an actual encoder
		// failure disables a core, scoped to the build that failed.
		m.mu.Lock()
		if m.identity == identity && !firmwareTransition(err) {
			m.disabled[core] = err
		}
		m.mu.Unlock()
		return m.cpu(ctx, raw, dst, algorithm)
	}
	size := int64(encoded.Len())
	n, err := io.Copy(dst, &encoded)
	if err == nil && n != size {
		err = io.ErrShortWrite
	}
	return Stats{Name: "fpga-" + algorithm, RawSize: int64(len(raw)), StoredSize: n}, err
}

func (m *MultiFPGA) fallbackAlgorithm() string {
	if m.options.Algorithm != "auto" {
		return m.options.Algorithm
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.identity.Algorithm
}
func (m *MultiFPGA) cpu(ctx context.Context, raw []byte, dst io.Writer, algorithm string) (Stats, error) {
	value := m.options.CPU[algorithm]
	if value == nil {
		return Stats{}, fmt.Errorf("CPU fallback for %s unavailable", algorithm)
	}
	return value.Encode(ctx, raw, dst)
}
func (m *MultiFPGA) acquire(ctx context.Context, limit int) (int, error) {
	for {
		m.mu.Lock()
		live := false
		for i := 0; i < limit; i++ {
			if m.disabled[i] != nil {
				continue
			}
			live = true
			if !m.busy[i] {
				m.busy[i] = true
				m.mu.Unlock()
				return i, nil
			}
		}
		changed := m.changed
		m.mu.Unlock()
		if !live {
			return 0, ErrUnavailable
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-changed:
		}
	}
}
func (m *MultiFPGA) release(core int) {
	m.mu.Lock()
	m.busy[core] = false
	close(m.changed)
	m.changed = make(chan struct{})
	m.mu.Unlock()
}
func (m *MultiFPGA) Decode(ctx context.Context, src io.Reader, dst io.Writer) error {
	// The chunk store selects gzip/lz4/zstd/raw from each ref. This method is
	// for explicitly selected formats, never infers a decoder from today's image.
	if m.options.Algorithm == "auto" {
		return errors.New("auto FPGA decoding requires the stored chunk's codec")
	}
	return m.options.CPU[m.options.Algorithm].Decode(ctx, src, dst)
}
