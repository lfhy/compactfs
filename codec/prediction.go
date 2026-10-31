package codec

import (
	"compress/zlib"
	"context"
	"errors"
	"io"
	"math"
	"sync"
	"time"
)

// PredictionOptions controls a bounded content precheck. Ratios are sample
// output/input: 0.94 requires an estimated saving greater than six percent.
type PredictionOptions struct {
	Mode             string  `json:"mode"`
	SampleBytes      int     `json:"sample_bytes"`
	DeflateRatio     float64 `json:"deflate_ratio"`
	EntropyThreshold float64 `json:"entropy_threshold"`
}

func DefaultPredictionOptions() PredictionOptions {
	return PredictionOptions{Mode: "deflate", SampleBytes: 128 << 10, DeflateRatio: 0.94, EntropyThreshold: 7.90}
}

// Prediction describes one chunk, never a permanent classification of a file.
// A false positive only forgoes compression; the original bytes are retained.
type Prediction struct {
	Checked     bool
	Skip        bool
	SampleBytes int64
	Nanos       int64
	Ratio       float64
	Entropy     float64
}

// PredictionMetrics counts successful RPCs observed by this mount, including
// across worker replacements. It does not include other mounts sharing a worker.
type PredictionMetrics struct {
	Mode          string  `json:"mode"`
	Checks        int64   `json:"checks"`
	RawBytes      int64   `json:"raw_bytes"`
	SampleBytes   int64   `json:"sample_bytes"`
	Nanos         int64   `json:"nanos"`
	SkippedChunks int64   `json:"skipped_chunks"`
	SkippedBytes  int64   `json:"skipped_bytes"`
	Errors        int64   `json:"errors"`
	LastRatio     float64 `json:"last_ratio,omitempty"`
	LastEntropy   float64 `json:"last_entropy,omitempty"`
}

type predictionBuffer struct {
	sample []byte
	output countingWriter
	writer *zlib.Writer
}

// Predictor uses only Go code and reuses sample/Deflate buffers between chunks.
// A nil predictor disables the precheck.
type Predictor struct {
	options PredictionOptions
	pool    sync.Pool
}

func NewPredictor(options PredictionOptions) (*Predictor, error) {
	switch options.Mode {
	case "none", "deflate", "entropy":
	default:
		return nil, errors.New("compression check must be none, deflate, or entropy")
	}
	if options.SampleBytes <= 0 || options.SampleBytes > 64<<20 {
		return nil, errors.New("compression sample size must be between 1 byte and 64 MiB")
	}
	if math.IsNaN(options.DeflateRatio) || math.IsInf(options.DeflateRatio, 0) || options.DeflateRatio < 0 || options.DeflateRatio > 1 {
		return nil, errors.New("compression deflate ratio must be between 0 and 1")
	}
	if math.IsNaN(options.EntropyThreshold) || math.IsInf(options.EntropyThreshold, 0) || options.EntropyThreshold < 0 || options.EntropyThreshold > 8 {
		return nil, errors.New("compression entropy threshold must be between 0 and 8")
	}
	if options.Mode == "none" {
		return nil, nil
	}
	p := &Predictor{options: options}
	p.pool.New = func() any { return new(predictionBuffer) }
	return p, nil
}

func (p *Predictor) Options() PredictionOptions { return p.options }

func (p *Predictor) Predict(ctx context.Context, raw []byte) (result Prediction, err error) {
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if p == nil || len(raw) == 0 {
		return result, nil
	}
	started := time.Now()
	defer func() { result.Nanos = time.Since(started).Nanoseconds() }()
	buffer := p.pool.Get().(*predictionBuffer)
	defer p.pool.Put(buffer)
	wanted := min(len(raw), p.options.SampleBytes)
	if cap(buffer.sample) < wanted {
		buffer.sample = make([]byte, wanted)
	}
	sample := buffer.sample[:wanted]
	distributedSample(sample, raw)
	result.Checked, result.SampleBytes = true, int64(len(sample))
	if p.options.Mode == "entropy" {
		var counts [256]int
		for _, b := range sample {
			counts[b]++
		}
		for _, count := range counts {
			if count > 0 {
				probability := float64(count) / float64(len(sample))
				result.Entropy -= probability * math.Log2(probability)
			}
		}
		result.Skip = result.Entropy >= p.options.EntropyThreshold
		return result, ctx.Err()
	}
	buffer.output = countingWriter{dst: contextWriter{ctx: ctx, w: io.Discard}}
	if buffer.writer == nil {
		buffer.writer, err = zlib.NewWriterLevel(&buffer.output, zlib.BestSpeed)
		if err != nil {
			return result, err
		}
	} else {
		buffer.writer.Reset(&buffer.output)
	}
	if _, err = buffer.writer.Write(sample); err != nil {
		return result, err
	}
	if err = buffer.writer.Close(); err != nil {
		return result, err
	}
	result.Ratio = float64(buffer.output.n) / float64(len(sample))
	result.Skip = result.Ratio >= p.options.DeflateRatio
	return result, ctx.Err()
}

// Keep both ends and evenly spaced interior windows. This follows the C
// scheduler's 32-region sampling policy without copying an entire large chunk.
func distributedSample(dst, src []byte) {
	if len(dst) == len(src) {
		copy(dst, src)
		return
	}
	parts := min(32, len(dst))
	position := 0
	for i := 0; i < parts; i++ {
		size := len(dst) / parts
		if i < len(dst)%parts {
			size++
		}
		offset := 0
		if parts > 1 {
			offset = int(int64(len(src)-size) * int64(i) / int64(parts-1))
		}
		copy(dst[position:position+size], src[offset:offset+size])
		position += size
	}
}
