package codecworker_test

import (
	"bytes"
	"context"
	"io"
	"math/rand"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/codecworker"
)

type observedEncoder struct {
	codec.Codec
	calls atomic.Int64
}

func (c *observedEncoder) Encode(ctx context.Context, raw []byte, dst io.Writer) (codec.Stats, error) {
	c.calls.Add(1)
	stats, err := c.Codec.Encode(ctx, raw, dst)
	stats.Name = "fpga-gzip"
	return stats, err
}

func TestPredictionBypassesEncoderAndPreservesRawBytes(t *testing.T) {
	gzip, _ := codec.NewGzip(1)
	for _, mode := range []string{"deflate", "none"} {
		t.Run(mode, func(t *testing.T) {
			options := codec.DefaultPredictionOptions()
			options.Mode = mode
			predictor, err := codec.NewPredictor(options)
			if err != nil {
				t.Fatal(err)
			}
			encoder := &observedEncoder{Codec: gzip}
			server, err := codecworker.NewServer(codecworker.ServerOptions{
				Codecs: map[string]codec.Codec{"fpga-gzip": encoder, "raw": codec.Raw{}}, Predictor: predictor})
			if err != nil {
				t.Fatal(err)
			}
			socket := filepath.Join(shortDir(t), "worker.sock")
			serve(t, socket, server)
			client := connect(t, socket)
			random := make([]byte, 4<<20)
			_, _ = rand.New(rand.NewSource(20261031)).Read(random)
			var raw bytes.Buffer
			stats, err := client.Codec("fpga-gzip").Encode(context.Background(), random, &raw)
			if err != nil || stats.Name != "raw" || !bytes.Equal(raw.Bytes(), random) {
				t.Fatalf("raw result: %+v %v", stats, err)
			}
			wantCalls := int64(0)
			if mode == "none" {
				wantCalls = 1
			}
			if encoder.calls.Load() != wantCalls {
				t.Fatalf("encoder called %d times, want %d", encoder.calls.Load(), wantCalls)
			}
			// A compressible next chunk must still enter the encoder.
			text := bytes.Repeat([]byte("compress this next chunk\n"), 10000)
			var encoded, decoded bytes.Buffer
			stats, err = client.Codec("fpga-gzip").Encode(context.Background(), text, &encoded)
			if err != nil || stats.Name != "fpga-gzip" || encoder.calls.Load() != wantCalls+1 {
				t.Fatalf("compressible result: %+v %v", stats, err)
			}
			if err := client.Codec(stats.Name).Decode(context.Background(), &encoded, &decoded); err != nil || !bytes.Equal(decoded.Bytes(), text) {
				t.Fatalf("round trip: %v", err)
			}
			status := client.Codec("fpga-gzip").(interface{ WorkerStatus() codec.WorkerStatus }).WorkerStatus()
			if status.CPUFallbacks != 0 {
				t.Fatal("prediction skip was counted as a CPU fallback")
			}
			if mode == "deflate" {
				p := status.Prediction
				if p == nil || p.Checks != 2 || p.SkippedChunks != 1 || p.SkippedBytes != int64(len(random)) || p.SampleBytes != 2*int64(options.SampleBytes) {
					t.Fatalf("prediction metrics: %+v", p)
				}
			} else if status.Prediction != nil {
				t.Fatalf("disabled prediction: %+v", status.Prediction)
			}
		})
	}
}
