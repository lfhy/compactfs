package codec

import (
	"bytes"
	"context"
	"errors"
	"math"
	"math/rand"
	"testing"
)

func TestPredictionContentChangesAndHighEntropyRepetition(t *testing.T) {
	p, err := NewPredictor(DefaultPredictionOptions())
	if err != nil {
		t.Fatal(err)
	}
	noise := make([]byte, 4<<20)
	_, _ = rand.New(rand.NewSource(20261031)).Read(noise)
	pattern := append([]byte(nil), noise[:4096]...)
	mixed := append([]byte(nil), noise...)
	clear(mixed[3<<20:])
	tests := []struct {
		name string
		data []byte
		skip bool
	}{
		{"random", noise, true},
		{"text-after-random", bytes.Repeat([]byte("compressible log record\n"), 200000), false},
		{"mixed-tail", mixed, false},
		{"high-entropy-repetition", bytes.Repeat(pattern, 1024), false},
		{"zeros", make([]byte, 4<<20), false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := p.Predict(context.Background(), test.data)
			if err != nil || !got.Checked || got.Skip != test.skip {
				t.Fatalf("prediction=%+v, error=%v", got, err)
			}
			if got.SampleBytes != int64(p.Options().SampleBytes) || got.Nanos <= 0 {
				t.Fatalf("unbounded or missing sample metrics: %+v", got)
			}
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := p.Predict(ctx, noise); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if result, err := p.Predict(context.Background(), nil); err != nil || result.Checked {
		t.Fatalf("empty chunk: %+v %v", result, err)
	}
}

func TestPredictionEntropyAndDisabled(t *testing.T) {
	options := DefaultPredictionOptions()
	options.Mode = "entropy"
	p, err := NewPredictor(options)
	if err != nil {
		t.Fatal(err)
	}
	uniform := make([]byte, 256)
	for i := range uniform {
		uniform[i] = byte(i)
	}
	result, err := p.Predict(context.Background(), bytes.Repeat(uniform, 1024))
	if err != nil || !result.Skip || math.Abs(result.Entropy-8) > 1e-9 {
		t.Fatalf("entropy: %+v %v", result, err)
	}
	options.Mode = "none"
	p, err = NewPredictor(options)
	if err != nil || p != nil {
		t.Fatalf("disabled predictor: %v %v", p, err)
	}
	result, err = p.Predict(context.Background(), uniform)
	if err != nil || result.Checked || result.Skip {
		t.Fatalf("disabled prediction: %+v %v", result, err)
	}
}

func TestPredictionRejectsInvalidConfiguration(t *testing.T) {
	for _, modify := range []func(*PredictionOptions){
		func(o *PredictionOptions) { o.Mode = "unknown" },
		func(o *PredictionOptions) { o.SampleBytes = 0 },
		func(o *PredictionOptions) { o.SampleBytes = 65 << 20 },
		func(o *PredictionOptions) { o.DeflateRatio = math.NaN() },
		func(o *PredictionOptions) { o.DeflateRatio = 1.1 },
		func(o *PredictionOptions) { o.EntropyThreshold = math.Inf(1) },
		func(o *PredictionOptions) { o.EntropyThreshold = 8.1 },
	} {
		options := DefaultPredictionOptions()
		modify(&options)
		if _, err := NewPredictor(options); err == nil {
			t.Fatalf("accepted %+v", options)
		}
	}
}
