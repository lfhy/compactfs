package chunk

import (
	"errors"
	"fmt"
	"math/bits"
	"strings"
)

const (
	Fixed    = "fixed"
	FastCDC  = "fastcdc"
	CDCCodec = "compactfs-cdc-v2"
	MaxParts = 65536
)

// ChunkingOptions selects backend chunk boundaries inside each raw write
// window. Zero selects fixed chunks. CDC never changes the addressing window
// used by random writes, sparse files, or the durable NVMe cache.
type ChunkingOptions struct {
	Mode    string
	MinSize int
	AvgSize int
	MaxSize int
}

// Normalize validates and fills CDC bounds. The target is a power of two;
// default bounds are window/32, window/8 and window/2 (rounded as needed).
func (o ChunkingOptions) Normalize(window int) (ChunkingOptions, error) {
	o.Mode = strings.ToLower(strings.TrimSpace(o.Mode))
	if o.Mode == "" {
		o.Mode = Fixed
	}
	if o.Mode == "cdc" {
		o.Mode = FastCDC
	}
	if window <= 0 || window > 1<<30 {
		return o, errors.New("chunk window must be in 1..1GiB")
	}
	if o.Mode == Fixed {
		if o.MinSize != 0 || o.AvgSize != 0 || o.MaxSize != 0 {
			return o, errors.New("CDC bounds require fastcdc chunking")
		}
		return o, nil
	}
	if o.Mode != FastCDC {
		return o, fmt.Errorf("unknown chunking mode %q", o.Mode)
	}
	if o.MinSize < 0 || o.AvgSize < 0 || o.MaxSize < 0 || window < 64 {
		return o, errors.New("invalid CDC sizes: window must be at least 64 bytes")
	}
	if o.AvgSize == 0 {
		target := window / 8
		if target < 64 {
			target = 64
		}
		o.AvgSize = 1 << (bits.Len(uint(target)) - 1)
	}
	if o.MinSize == 0 {
		o.MinSize = o.AvgSize / 4
	}
	if o.MaxSize == 0 {
		o.MaxSize = o.AvgSize * 4
		if o.MaxSize > window {
			o.MaxSize = window
		}
	}
	if o.MinSize < 1 || o.MinSize > o.AvgSize || o.AvgSize < 64 || o.AvgSize > o.MaxSize || o.MaxSize > window || o.AvgSize&(o.AvgSize-1) != 0 {
		return o, errors.New("CDC requires 1 <= min <= avg <= max <= chunk-size, with power-of-two avg >= 64")
	}
	if window/o.MinSize > MaxParts {
		return o, errors.New("CDC min is too small for the raw window")
	}
	return o, nil
}

// The deterministic SplitMix64 table, seed, two masks and boundary rules are
// frozen for compactfs-cdc-v1. This is a normalized Gear/FastCDC splitter,
// independently implemented from the ATC 2016 algorithm description.
var gearTable = func() [256]uint64 {
	var table [256]uint64
	state := uint64(0x4346534344433031)
	for i := range table {
		state += 0x9e3779b97f4a7c15
		value := state
		value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9
		value = (value ^ (value >> 27)) * 0x94d049bb133111eb
		table[i] = value ^ (value >> 31)
	}
	return table
}()

// ContentSpans returns deterministic byte ranges. A short final span is
// allowed; every other span is between MinSize and MaxSize. Boundaries depend
// on content rather than caller request sizes.
func (o ChunkingOptions) ContentSpans(data []byte) ([]Span, error) {
	o, err := o.Normalize(max(len(data), o.MaxSize, o.AvgSize, 64))
	if err != nil {
		return nil, err
	}
	if o.Mode == Fixed {
		return nil, errors.New("ContentSpans requires fastcdc mode")
	}
	var spans []Span
	for start := 0; start < len(data); {
		end := start + o.cut(data[start:])
		spans = append(spans, Span{Start: start, End: end})
		start = end
	}
	return spans, nil
}

func (o ChunkingOptions) cut(data []byte) int {
	limit := min(len(data), o.MaxSize)
	if limit <= o.MinSize {
		return limit
	}
	width := bits.Len(uint(o.AvgSize)) - 1
	// High masks retain up to 64 bytes of rolling history, avoiding the very
	// short effective window of a mask restricted to low Gear bits.
	strict := ^uint64(0) << (64 - width - 1)
	loose := ^uint64(0) << (64 - width + 1)
	var hash uint64
	i := o.MinSize
	for ; i < min(limit, o.AvgSize); i++ {
		hash = (hash << 1) + gearTable[data[i]]
		if hash&strict == 0 {
			return i + 1
		}
	}
	for ; i < limit; i++ {
		hash = (hash << 1) + gearTable[data[i]]
		if hash&loose == 0 {
			return i + 1
		}
	}
	return limit
}
