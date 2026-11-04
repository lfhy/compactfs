package chunk

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math/rand"
	"reflect"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
)

func cdcData(size int) []byte {
	data := make([]byte, size)
	_, _ = rand.New(rand.NewSource(654321)).Read(data)
	return data
}

func TestFastCDCDeterministicBoundsAndShiftResynchronization(t *testing.T) {
	options, err := (ChunkingOptions{Mode: FastCDC, MinSize: 2048, AvgSize: 8192, MaxSize: 32768}).Normalize(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	data := cdcData(1 << 20)
	spans, err := options.ContentSpans(data)
	if err != nil {
		t.Fatal(err)
	}
	repeated, err := options.ContentSpans(data)
	if err != nil || !reflect.DeepEqual(spans, repeated) {
		t.Fatal("boundaries are not deterministic")
	}
	previous := 0
	for i, span := range spans {
		if span.Start != previous || span.End > len(data) || span.Len() > options.MaxSize || (i < len(spans)-1 && span.Len() < options.MinSize) {
			t.Fatalf("invalid span %+v", span)
		}
		previous = span.End
	}
	if previous != len(data) || len(spans) < 40 {
		t.Fatal("data not fully content-chunked")
	}
	shifted := append([]byte{123}, data[:len(data)-1]...)
	other, err := options.ContentSpans(shifted)
	if err != nil {
		t.Fatal(err)
	}
	hashes := make(map[string]bool)
	for _, span := range spans {
		hashes[Hash(data[span.Start:span.End])] = true
	}
	reused := 0
	for _, span := range other {
		if hashes[Hash(shifted[span.Start:span.End])] {
			reused += span.Len()
		}
	}
	if reused < len(data)*9/10 {
		t.Fatalf("shift reuse only %.2f%%", 100*float64(reused)/float64(len(data)))
	}
	// Freeze the exact v1 boundaries as a format contract, independently of
	// the higher-level object/codec behavior.
	want := []Span{{0, 6769}, {6769, 22870}, {22870, 32781}, {32781, 41463}, {41463, 52270}, {52270, 63610}}
	if !reflect.DeepEqual(spans[:len(want)], want) {
		t.Fatalf("CDC v1 boundaries changed: %v", spans[:len(want)])
	}
}

func TestFastCDCStoreRoundTripDedupAndCorruption(t *testing.T) {
	for _, algorithm := range []codec.Codec{codec.Raw{}, mustGzip(t)} {
		t.Run(algorithm.Name(), func(t *testing.T) {
			ctx := context.Background()
			objects := backend.NewMemory()
			options, err := (ChunkingOptions{Mode: FastCDC, MinSize: 1024, AvgSize: 4096, MaxSize: 16384}).Normalize(256 << 10)
			if err != nil {
				t.Fatal(err)
			}
			store := &Store{Backend: objects, Codec: algorithm, Chunking: options}
			data := cdcData(256 << 10)
			for i := 0; i < len(data); i += 2048 {
				clear(data[i : i+1024])
			}
			first, err := store.Put(ctx, data)
			if err != nil {
				t.Fatal(err)
			}
			if first.Codec != CDCCodec {
				t.Fatal("not a CDC manifest")
			}
			leaves, err := LeafRefs(first)
			if err != nil || len(leaves) < 2 {
				t.Fatalf("leaves: %v", err)
			}
			var output bytes.Buffer
			if err := store.Get(ctx, first, &output); err != nil || !bytes.Equal(output.Bytes(), data) {
				t.Fatalf("readback: %v", err)
			}
			shifted := append([]byte{87}, data[:len(data)-1]...)
			second, err := store.Put(ctx, shifted)
			if err != nil {
				t.Fatal(err)
			}
			other, err := LeafRefs(second)
			if err != nil {
				t.Fatal(err)
			}
			hashes := make(map[string]bool)
			for _, ref := range leaves {
				hashes[ref.Hash] = true
			}
			reused := 0
			for _, ref := range other {
				if hashes[ref.Hash] {
					reused += int(ref.RawSize)
				}
			}
			if reused < len(data)*8/10 {
				t.Fatalf("backend reuse only %d of %d", reused, len(data))
			}
			output.Reset()
			if err := store.Get(ctx, second, &output); err != nil || !bytes.Equal(output.Bytes(), shifted) {
				t.Fatalf("shift readback: %v", err)
			}
			key, _ := Key(leaves[0].Hash)
			bad := bytes.Repeat([]byte{0x5a}, int(leaves[0].RawSize))
			if err := objects.Put(ctx, key, bytes.NewReader(bad), int64(len(bad))); err != nil {
				t.Fatal(err)
			}
			output.Reset()
			if err := store.Get(ctx, first, &output); err == nil || output.Len() != 0 {
				t.Fatalf("corrupt child published output: n=%d err=%v", output.Len(), err)
			}
		})
	}
}

func TestFastCDCRejectsInvalidPolicyAndManifest(t *testing.T) {
	for _, options := range []ChunkingOptions{{Mode: "unknown"}, {Mode: Fixed, MinSize: 1}, {Mode: FastCDC, AvgSize: 123}, {Mode: FastCDC, MinSize: 2048, AvgSize: 1024}, {Mode: FastCDC, MaxSize: 8192}} {
		if _, err := options.Normalize(4096); err == nil {
			t.Fatalf("invalid options accepted %+v", options)
		}
	}
	store := &Store{Backend: backend.NewMemory(), Codec: codec.Raw{}, Chunking: ChunkingOptions{Mode: FastCDC, MinSize: 64, AvgSize: 256, MaxSize: 1024}}
	parent, err := store.Put(context.Background(), cdcData(4096))
	if err != nil {
		t.Fatal(err)
	}
	for _, broken := range []string{parent.Manifest[:9], parent.Manifest + "x", func() string {
		b := []byte(parent.Manifest)
		binary.BigEndian.PutUint32(b[8:], MaxParts+1)
		return string(b)
	}()} {
		ref := parent
		ref.Manifest = broken
		if _, err := LeafRefs(ref); err == nil {
			t.Fatal("malformed manifest accepted")
		}
	}
	if _, err := store.putContent(context.Background(), []byte("data"), nil, Hash([]byte("wrong"))); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatal("staged checksum was not verified")
	}
}

func BenchmarkFastCDC(b *testing.B) {
	data := cdcData(4 << 20)
	options, _ := (ChunkingOptions{Mode: FastCDC}).Normalize(len(data))
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := options.ContentSpans(data); err != nil {
			b.Fatal(err)
		}
	}
}
