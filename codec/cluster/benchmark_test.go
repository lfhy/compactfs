package cluster_test

import (
	"bytes"
	"context"
	"io"
	"math/rand"
	"net/http/httptest"
	"testing"

	"github.com/lfhy/compactfs/codec"
	compute "github.com/lfhy/compactfs/codec/cluster"
)

func benchmarkPayloads() map[string][]byte {
	compressible := bytes.Repeat([]byte("compactfs accelerator compression payload\n"), (4<<20)/43)
	random := make([]byte, 4<<20)
	rng := rand.New(rand.NewSource(20261109))
	_, _ = rng.Read(random)
	return map[string][]byte{"compressible-4MiB": compressible, "random-4MiB": random}
}

func benchmarkEncoder(b *testing.B, c codec.Codec, raw []byte) {
	b.Helper()
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := c.Encode(context.Background(), raw, io.Discard); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLocalCPU(b *testing.B) {
	for name, raw := range benchmarkPayloads() {
		b.Run(name, func(b *testing.B) {
			benchmarkEncoder(b, gzip(b), raw)
		})
	}
}

func BenchmarkRemoteLoopback(b *testing.B) {
	for name, raw := range benchmarkPayloads() {
		b.Run(name, func(b *testing.B) {
			a := newAuth(b)
			_, upstream := makeServer(b, a, gzip(b))
			benchmarkEncoder(b, makeClient(b, a, upstream.URL, nil), raw)
		})
	}
}

func BenchmarkForwardedLoopback(b *testing.B) {
	for name, raw := range benchmarkPayloads() {
		b.Run(name, func(b *testing.B) {
			a := newAuth(b)
			_, upstream := makeServer(b, a, gzip(b))
			forward, err := compute.NewForwarder(compute.ForwardConfig{Authorize: a.verifyRequest, Resolve: func(j compute.Job) (string, error) { return upstream.URL, nil }})
			if err != nil {
				b.Fatal(err)
			}
			defer forward.Close()
			gateway := httptest.NewServer(forward)
			defer gateway.Close()
			benchmarkEncoder(b, makeClient(b, a, gateway.URL+"/nodes/compute-a", nil), raw)
		})
	}
}
