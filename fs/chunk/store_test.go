package chunk

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache"
)

type partialOutputCodec struct{ codec.Codec }

func (c partialOutputCodec) Encode(_ context.Context, _ []byte, dst io.Writer) (codec.Stats, error) {
	_, _ = dst.Write(bytes.Repeat([]byte("failed partial output"), 4096))
	return codec.Stats{}, errors.New("primary encoder failed after writing")
}

func TestEncodedBufferReuseKeepsPublishedObjectsIndependent(t *testing.T) {
	zstd, err := codec.NewZstd(1)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name     string
		primary  codec.Codec
		fallback codec.Codec
	}{
		{name: "gzip", primary: mustGzip(t)},
		{name: "zstd", primary: zstd},
		{name: "lz4", primary: codec.LZ4{}},
		{name: "minlz", primary: &codec.MinLZ{}},
		{name: "partial-failure", primary: partialOutputCodec{Codec: mustGzip(t)}, fallback: mustGzip(t)},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := &Store{Backend: backend.NewMemory(), Codec: test.primary, Fallback: test.fallback}
			var refs []Ref
			var inputs [][]byte
			for i := 0; i < 24; i++ {
				input := bytes.Repeat([]byte(fmt.Sprintf("independent object %d\n", i)), 4096+(i%3)*4096)
				ref, err := store.Put(context.Background(), input)
				if err != nil {
					t.Fatal(err)
				}
				refs = append(refs, ref)
				inputs = append(inputs, input)
			}
			for i, ref := range refs {
				var output bytes.Buffer
				if err := store.Get(context.Background(), ref, &output); err != nil || !bytes.Equal(output.Bytes(), inputs[i]) {
					t.Fatalf("later encoding or failed primary corrupted object %d: %v", i, err)
				}
			}
			if m := store.Metrics(); m.EncodeBufferPoolBytes > encodedPoolBytes || m.EncodeBufferReuses == 0 {
				t.Fatalf("encoding buffers were not reused within the idle byte limit: %+v", m)
			}
		})
	}
}

func TestStoreDeduplicatesAndReads(t *testing.T) {
	store := &Store{Backend: backend.NewMemory(), Codec: mustGzip(t)}
	input := bytes.Repeat([]byte("same chunk "), 1000)
	first, err := store.Put(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	second, err := store.Put(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if first.Hash != second.Hash || first.StoredSize != second.StoredSize {
		t.Fatalf("dedup references differ: %+v %+v", first, second)
	}
	var output bytes.Buffer
	if err := store.Get(context.Background(), first, &output); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(input, output.Bytes()) {
		t.Fatal("chunk round trip mismatch")
	}
}

func TestUncompressedStorePreservesBytesAndDeduplicates(t *testing.T) {
	ctx := context.Background()
	objects := backend.NewMemory()
	store := &Store{Backend: objects, Codec: codec.Raw{}}
	input := bytes.Repeat([]byte("compressible but intentionally stored raw\n"), 4096)
	ref, err := store.Put(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	if ref.Codec != "raw" || ref.StoredSize != int64(len(input)) {
		t.Fatalf("uncompressed reference: %+v", ref)
	}
	key, _ := Key(ref.Hash)
	r, err := objects.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := io.ReadAll(r)
	_ = r.Close()
	if err != nil || !bytes.Equal(stored, input) {
		t.Fatalf("backend did not preserve raw bytes: %v", err)
	}
	second, err := store.Put(ctx, input)
	if err != nil || ref != second {
		t.Fatalf("raw dedup: %+v %v", second, err)
	}
	metrics := store.Metrics()
	if metrics.EncodeOps != 0 || metrics.EncodeBytes != 0 || metrics.BackendPutOps != 1 {
		t.Fatalf("raw mode encoded or uploaded duplicates: %+v", metrics)
	}
	compressedStore := &Store{Backend: objects, Codec: mustGzip(t)}
	var decoded bytes.Buffer
	if err := compressedStore.Get(ctx, ref, &decoded); err != nil || !bytes.Equal(decoded.Bytes(), input) {
		t.Fatalf("gzip-primary read of raw chunk: %v", err)
	}
}

func TestUncompressedStoreReadsAndReusesHistoricalCompression(t *testing.T) {
	ctx := context.Background()
	zstd, err := codec.NewZstd(1)
	if err != nil {
		t.Fatal(err)
	}
	for _, historical := range []codec.Codec{mustGzip(t), codec.LZ4{}, zstd} {
		t.Run(historical.Name(), func(t *testing.T) {
			objects := backend.NewMemory()
			input := bytes.Repeat([]byte("historical compressed chunk\n"), 4096)
			old := &Store{Backend: objects, Codec: historical}
			ref, err := old.Put(ctx, input)
			if err != nil {
				t.Fatal(err)
			}
			store := &Store{Backend: objects, Codec: codec.Raw{}}
			var decoded bytes.Buffer
			if err := store.Get(ctx, ref, &decoded); err != nil || !bytes.Equal(input, decoded.Bytes()) {
				t.Fatalf("historical read in raw mode: %v", err)
			}
			dedup, err := store.Put(ctx, input)
			if err != nil || dedup != ref {
				t.Fatalf("historical dedup: got %+v, want %+v, err %v", dedup, ref, err)
			}
			if metrics := store.Metrics(); metrics.EncodeOps != 0 || metrics.BackendPutOps != 0 {
				t.Fatalf("raw mode rewrote a historical object: %+v", metrics)
			}
		})
	}
}

type hardwareFormat struct{ codec.Codec }

func (c hardwareFormat) Name() string { return "fpga-" + c.Codec.Name() }
func (c hardwareFormat) Encode(ctx context.Context, raw []byte, dst io.Writer) (codec.Stats, error) {
	s, err := c.Codec.Encode(ctx, raw, dst)
	s.Name = c.Name()
	return s, err
}

func TestMixedFirmwareChunksSurviveSwitchAndDedup(t *testing.T) {
	ctx := context.Background()
	zstd, _ := codec.NewZstd(1)
	formats := []codec.Codec{hardwareFormat{mustGzip(t)}, hardwareFormat{codec.LZ4{}}, hardwareFormat{zstd}, codec.Raw{}}
	store := &Store{Backend: backend.NewMemory()}
	var refs []Ref
	var inputs [][]byte
	for i, format := range formats {
		store.Codec = format
		raw := bytes.Repeat([]byte(fmt.Sprintf("independent chunk from image %d\n", i)), 4096)
		ref, err := store.Put(ctx, raw)
		if err != nil {
			t.Fatal(err)
		}
		if ref.Codec != format.Name() {
			t.Fatalf("actual stored format lost: %+v", ref)
		}
		refs = append(refs, ref)
		inputs = append(inputs, raw)
	}
	for _, current := range formats {
		store.Codec = current
		for i, ref := range refs {
			var decoded bytes.Buffer
			if err := store.Get(ctx, ref, &decoded); err != nil || !bytes.Equal(decoded.Bytes(), inputs[i]) {
				t.Fatalf("%s reading %s: %v", current.Name(), ref.Codec, err)
			}
			dedup, err := store.Put(ctx, inputs[i])
			if err != nil || dedup.Hash != ref.Hash || dedup.StoredSize != ref.StoredSize || dedup.Codec != strings.TrimPrefix(ref.Codec, "fpga-") {
				t.Fatalf("%s dedup of %s: %+v %v", current.Name(), ref.Codec, dedup, err)
			}
		}
	}
	if store.Metrics().BackendPutOps != 4 {
		t.Fatal("format switching rewrote existing backend objects")
	}
}

func TestStoreRetriesCodecFailure(t *testing.T) {
	codec := &retryCodec{}
	store := &Store{
		Backend:      backend.NewMemory(),
		Codec:        codec,
		MaxAttempts:  2,
		RetryBackoff: 0,
	}
	ref, err := store.Put(context.Background(), []byte("retry me"))
	if err != nil {
		t.Fatal(err)
	}
	if ref.RawSize != int64(len("retry me")) || codec.calls.Load() != 2 {
		t.Fatalf("retry result = %+v, codec calls = %d", ref, codec.calls.Load())
	}
}

func TestStoreKeepsCacheWhenBackendRetries(t *testing.T) {
	localCache, err := cache.New(t.TempDir(), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	store := &Store{
		Backend:      &retryBackend{base: backend.NewMemory(), failures: 1},
		Codec:        mustGzip(t),
		Cache:        localCache,
		MaxAttempts:  2,
		RetryBackoff: 0,
	}
	input := []byte("cache survives backend retry")
	ref, err := store.Put(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if data, hit, err := localCache.Get(context.Background(), ref.Hash); err != nil || !hit || len(data) == 0 {
		t.Fatalf("cache after retry = hit=%v bytes=%d err=%v", hit, len(data), err)
	}
}

func TestStoreUsesRawWhenCompressionExpands(t *testing.T) {
	store := &Store{
		Backend: backend.NewMemory(),
		Codec:   expandingCodec{},
	}
	input := []byte("do not expand this chunk")
	ref, err := store.Put(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if ref.Codec != "raw" || ref.StoredSize != int64(len(input)) {
		t.Fatalf("expanded chunk ref = %+v", ref)
	}
	var output bytes.Buffer
	if err := store.Get(context.Background(), ref, &output); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(input, output.Bytes()) {
		t.Fatalf("raw fallback mismatch: got %q", output.Bytes())
	}
}

func TestStoreFallsBackToCPUCodec(t *testing.T) {
	store := &Store{
		Backend:  backend.NewMemory(),
		Codec:    failingCodec{},
		Fallback: mustGzip(t),
	}
	ref, err := store.Put(context.Background(), bytes.Repeat([]byte("cpu fallback "), 100))
	if err != nil {
		t.Fatal(err)
	}
	if ref.Codec != "gzip" {
		t.Fatalf("fallback codec = %q, want gzip", ref.Codec)
	}
	var output bytes.Buffer
	if err := store.Get(context.Background(), ref, &output); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(output.Bytes(), bytes.Repeat([]byte("cpu fallback "), 100)) {
		t.Fatal("CPU fallback chunk did not round-trip")
	}
}

func TestStoreDetectsCodecWhenPrimaryChanges(t *testing.T) {
	objects := backend.NewMemory()
	zstdCodec, err := codec.NewZstd(1)
	if err != nil {
		t.Fatal(err)
	}
	gzipCodec := mustGzip(t)
	input := bytes.Repeat([]byte("codec migration data "), 1000)

	zstdStore := &Store{Backend: objects, Codec: zstdCodec}
	zstdRef, err := zstdStore.Put(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	gzipStore := &Store{Backend: objects, Codec: gzipCodec}
	dedupRef, err := gzipStore.Put(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if dedupRef.Codec != "zstd" || dedupRef.StoredSize != zstdRef.StoredSize {
		t.Fatalf("zstd representation was not identified: zstd=%+v dedup=%+v", zstdRef, dedupRef)
	}
	var decoded bytes.Buffer
	if err := gzipStore.Get(context.Background(), dedupRef, &decoded); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded.Bytes(), input) {
		t.Fatal("detected zstd chunk did not round-trip through a gzip-primary store")
	}

	objects = backend.NewMemory()
	gzipStore = &Store{Backend: objects, Codec: gzipCodec}
	gzipRef, err := gzipStore.Put(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	zstdStore = &Store{Backend: objects, Codec: zstdCodec}
	dedupRef, err = zstdStore.Put(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if dedupRef.Codec != "gzip" || dedupRef.StoredSize != gzipRef.StoredSize {
		t.Fatalf("gzip representation was not identified: gzip=%+v dedup=%+v", gzipRef, dedupRef)
	}
	decoded.Reset()
	if err := zstdStore.Get(context.Background(), dedupRef, &decoded); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded.Bytes(), input) {
		t.Fatal("detected gzip chunk did not round-trip through a zstd-primary store")
	}
}

func TestMinLZDedupRemainsReadableWithDifferentPrimary(t *testing.T) {
	objects := backend.NewMemory()
	raw := bytes.Repeat([]byte("MinLZ object survives firmware and codec changes\n"), 4096)
	firstStore := &Store{Backend: objects, Codec: &codec.MinLZ{}}
	first, err := firstStore.Put(context.Background(), raw)
	if err != nil || first.Codec != "minlz" {
		t.Fatalf("%+v %v", first, err)
	}
	later := &Store{Backend: objects, Codec: mustGzip(t)}
	ref, err := later.Put(context.Background(), raw)
	if err != nil || ref.Codec != "minlz" || ref.StoredSize != first.StoredSize {
		t.Fatalf("dedup lost MinLZ format: %+v %v", ref, err)
	}
	var decoded bytes.Buffer
	if err := later.Get(context.Background(), ref, &decoded); err != nil || !bytes.Equal(raw, decoded.Bytes()) {
		t.Fatalf("MinLZ cold representation failed: %v", err)
	}
}

type retryBackend struct {
	base     *backend.Memory
	failures int32
}

func (b *retryBackend) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if atomic.LoadInt32(&b.failures) > 0 && atomic.AddInt32(&b.failures, -1) >= 0 {
		return errors.New("transient backend failure")
	}
	return b.base.Put(ctx, key, r, size)
}

func (b *retryBackend) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	return b.base.Get(ctx, key)
}

func (b *retryBackend) Stat(ctx context.Context, key string) (backend.Object, error) {
	return b.base.Stat(ctx, key)
}

func (b *retryBackend) Delete(ctx context.Context, key string) error {
	return b.base.Delete(ctx, key)
}

func (b *retryBackend) List(ctx context.Context, prefix string) ([]backend.Object, error) {
	return b.base.List(ctx, prefix)
}

type retryCodec struct{ calls atomic.Int32 }

func (c *retryCodec) Name() string { return "retry" }

func (c *retryCodec) Encode(_ context.Context, raw []byte, dst io.Writer) (codec.Stats, error) {
	if c.calls.Add(1) == 1 {
		return codec.Stats{}, errors.New("transient codec failure")
	}
	n, err := dst.Write(raw)
	return codec.Stats{Name: c.Name(), RawSize: int64(len(raw)), StoredSize: int64(n)}, err
}

func (c *retryCodec) Decode(_ context.Context, src io.Reader, dst io.Writer) error {
	_, err := io.Copy(dst, src)
	return err
}

type expandingCodec struct{}

func (expandingCodec) Name() string { return "expanding" }

func (expandingCodec) Encode(_ context.Context, raw []byte, dst io.Writer) (codec.Stats, error) {
	data := append(append([]byte(nil), raw...), raw...)
	n, err := dst.Write(data)
	return codec.Stats{Name: "expanding", RawSize: int64(len(raw)), StoredSize: int64(n)}, err
}

func (expandingCodec) Decode(_ context.Context, src io.Reader, dst io.Writer) error {
	_, err := io.Copy(dst, src)
	return err
}

type failingCodec struct{}

func (failingCodec) Name() string { return "fpga-gzip" }

func (failingCodec) Encode(context.Context, []byte, io.Writer) (codec.Stats, error) {
	return codec.Stats{}, errors.New("FPGA transaction failed")
}

func (failingCodec) Decode(context.Context, io.Reader, io.Writer) error {
	return errors.New("not used")
}

func TestGetRejectsUnknownCodecWithoutFallingBackToCurrentCodec(t *testing.T) {
	store := &Store{Backend: backend.NewMemory(), Codec: mustGzip(t)}
	ref := Ref{Hash: Hash([]byte("future encoding")), RawSize: 15, StoredSize: 8, Codec: "future-codec"}
	var output bytes.Buffer
	if err := store.Get(context.Background(), ref, &output); !errors.Is(err, ErrUnknownCodec) {
		t.Fatalf("unknown codec error = %v", err)
	}
	if output.Len() != 0 {
		t.Fatalf("unknown codec published %d bytes", output.Len())
	}
}

func TestCodecRegistryCanonicalizesFPGAProducerNames(t *testing.T) {
	for name, want := range map[string]string{
		"raw": "raw", "fpga-raw": "raw", "gzip": "gzip", "fpga-gzip": "gzip",
		"lz4": "lz4", "fpga-lz4": "lz4", "zstd": "zstd", "fpga-zstd": "zstd",
		"minlz": "minlz", "fpga-minlz": "minlz",
	} {
		got, ok := CanonicalCodec(name)
		if !ok || got != want {
			t.Fatalf("CanonicalCodec(%q) = %q, %t; want %q", name, got, ok, want)
		}
	}
	if _, ok := CanonicalCodec("future-codec"); ok {
		t.Fatal("unknown codec entered the fixed registry")
	}
	wantNames := []string{CDCCodec, "fpga-gzip", "fpga-lz4", "fpga-minlz", "fpga-raw", "fpga-zstd", "gzip", "lz4", "minlz", "raw", "zstd"}
	registry := CodecRegistry()
	if len(registry) != len(wantNames) {
		t.Fatalf("codec registry has %d entries, want %d", len(registry), len(wantNames))
	}
	for i, want := range wantNames {
		if registry[i].Name != want {
			t.Fatalf("codec registry[%d] = %q, want %q", i, registry[i].Name, want)
		}
	}
}

func mustGzip(t *testing.T) codec.Codec {
	t.Helper()
	value, err := codec.NewGzip(0)
	if err != nil {
		t.Fatal(err)
	}
	return value
}
