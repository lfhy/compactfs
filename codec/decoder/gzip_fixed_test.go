package decoder

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math/bits"
	"math/rand"
	"sync"
	"testing"
)

// Construct fixed streams independently with canonical codes, then use the
// standard library as the oracle. No board-specific fixtures are needed.
type bitWriter struct {
	data []byte
	bits uint
}

func (w *bitWriter) put(v uint32, n uint) {
	for range n {
		if w.bits%8 == 0 {
			w.data = append(w.data, 0)
		}
		w.data[len(w.data)-1] |= byte(v&1) << (w.bits % 8)
		v >>= 1
		w.bits++
	}
}

func (w *bitWriter) symbol(symbol int) {
	var lengths [288]int
	var counts [16]int
	for i := range lengths {
		switch {
		case i < 144:
			lengths[i] = 8
		case i < 256:
			lengths[i] = 9
		case i < 280:
			lengths[i] = 7
		default:
			lengths[i] = 8
		}
		counts[lengths[i]]++
	}
	var next [16]int
	for i := 1; i < len(next); i++ {
		next[i] = (next[i-1] + counts[i-1]) << 1
	}
	for i := 0; i <= symbol; i++ {
		width := lengths[i]
		if i == symbol {
			w.put(uint32(bits.Reverse16(uint16(next[width]))>>(16-width)), uint(width))
		}
		next[width]++
	}
}

func (w *bitWriter) fixed(final bool, literals []byte) {
	header := uint32(2)
	if final {
		header++
	}
	w.put(header, 3)
	for _, b := range literals {
		w.symbol(int(b))
	}
}

func (w *bitWriter) stored(final bool, raw []byte) {
	header := uint32(0)
	if final {
		header++
	}
	w.put(header, 3)
	for w.bits%8 != 0 {
		w.put(0, 1)
	}
	w.put(uint32(len(raw)), 16)
	w.put(uint32(^uint16(len(raw))), 16)
	for _, b := range raw {
		w.put(uint32(b), 8)
	}
}

func wrap(body, raw []byte) []byte {
	out := append([]byte{31, 139, 8, 0, 0, 0, 0, 0, 0, 255}, body...)
	out = binary.LittleEndian.AppendUint32(out, crc32.ChecksumIEEE(raw))
	return binary.LittleEndian.AppendUint32(out, uint32(len(raw)))
}

func fixedFixture(raw []byte) []byte {
	var w bitWriter
	w.fixed(true, raw)
	w.symbol(256)
	return wrap(w.data, raw)
}

func standardFixture(t testing.TB, raw []byte) []byte {
	t.Helper()
	var b bytes.Buffer
	w, _ := gzip.NewWriterLevel(&b, gzip.BestCompression)
	if _, err := w.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func check(t testing.TB, encoded, want []byte, fast bool) {
	t.Helper()
	r, err := gzip.NewReader(bytes.NewReader(encoded))
	if err != nil {
		t.Fatal("fixture header", err)
	}
	got, err := io.ReadAll(r)
	r.Close()
	if err != nil || !bytes.Equal(got, want) {
		t.Fatal("fixture is not valid standard gzip", err)
	}
	if fast {
		out := make([]byte, len(want))
		ok, err := inflateGzipFixed(context.Background(), encoded, out, gzipBodyOffset(encoded))
		if err != nil || !ok || !bytes.Equal(out, want) {
			t.Fatal("fast path rejected fixture or decoded differently", ok, err)
		}
	}
	var out bytes.Buffer
	if err := (Gzip{}).DecodeBytes(context.Background(), encoded, &out); err != nil || !bytes.Equal(out.Bytes(), want) {
		t.Fatal("Decode", err)
	}
}

func TestFixedStoredAndCrossBlockHistory(t *testing.T) {
	for _, size := range []int{0, 1, 2, 3, 7, 31, 255, 256, 257, 4095, 32768} {
		raw := make([]byte, size)
		rand.New(rand.NewSource(int64(size))).Read(raw)
		check(t, fixedFixture(raw), raw, true)
		var w bitWriter
		w.stored(true, raw)
		check(t, wrap(w.data, raw), raw, true)
	}
	// Every length symbol, including all extra bits and length 258, plus
	// every distance symbol and the maximum 32 KiB cross-block lookback.
	raw := make([]byte, 32768)
	rand.New(rand.NewSource(17)).Read(raw)
	var w bitWriter
	w.stored(false, raw)
	w.fixed(false, nil)
	for lengthCode := 257; lengthCode <= 285; lengthCode++ {
		extra := uint(gzipLengthExtra[lengthCode-257])
		length := int(gzipLengthBase[lengthCode-257]) + (1<<extra - 1)
		for distanceCode := 0; distanceCode < 30; distanceCode++ {
			// Derive distance values directly from the RFC formula.
			distance, distanceBits := distanceCode+1, uint(0)
			if distanceCode >= 4 {
				distanceBits = uint(distanceCode/2 - 1)
				distance = 1 + (2+distanceCode%2)<<distanceBits
			}
			distance += 1<<distanceBits - 1
			w.symbol(lengthCode)
			w.put(uint32(1<<extra-1), extra)
			w.put(uint32(bits.Reverse8(uint8(distanceCode))>>3), 5)
			w.put(uint32(1<<distanceBits-1), distanceBits)
			for range length {
				raw = append(raw, raw[len(raw)-distance])
			}
		}
	}
	w.symbol(256)
	// Another fixed block without byte alignment, then an empty final stored
	// block, as emitted by streaming hardware compressors.
	w.fixed(false, []byte("end"))
	w.symbol(256)
	raw = append(raw, "end"...)
	w.stored(true, nil)
	check(t, wrap(w.data, raw), raw, true)
}

func TestOptionalHeadersAndDynamicFallback(t *testing.T) {
	raw := bytes.Repeat([]byte("a"), 10000)
	encoded := fixedFixture(raw)
	header := []byte{31, 139, 8, 4 | 8 | 16 | 2, 0, 0, 0, 0, 0, 255, 3, 0, 1, 2, 3}
	header = append(header, "filename\x00comment\x00"...)
	header = binary.LittleEndian.AppendUint16(header, uint16(crc32.ChecksumIEEE(header)))
	metadata := append(header, encoded[10:]...)
	check(t, metadata, raw, true)
	for _, offset := range []int{3, len(header) - 1} {
		bad := bytes.Clone(metadata)
		bad[offset] ^= 0x80
		if err := (Gzip{}).DecodeBytes(context.Background(), bad, io.Discard); !errors.Is(err, gzip.ErrHeader) {
			t.Fatal("invalid header accepted", err)
		}
	}
	dynamic := standardFixture(t, raw)
	if (dynamic[10]>>1)&3 != 2 {
		t.Fatal("expected dynamic block fixture")
	}
	check(t, dynamic, raw, false)
	var w bitWriter
	w.fixed(false, []byte("prefix"))
	w.symbol(256)
	w.stored(false, nil)
	w.data = append(w.data, dynamic[10:len(dynamic)-8]...)
	combined := append([]byte("prefix"), raw...)
	check(t, wrap(w.data, combined), combined, false)
	multi := append(bytes.Clone(encoded), dynamic...)
	check(t, multi, bytes.Repeat(raw, 2), false)
}

type readOnly struct{ io.Reader }

func TestCopyReadersAndConcurrentOutputReuse(t *testing.T) {
	raw := bytes.Repeat([]byte("reader coverage"), 200)
	encoded := fixedFixture(raw)
	for _, src := range []io.Reader{
		bytes.NewReader(encoded), bytes.NewBuffer(bytes.Clone(encoded)),
		readOnly{bytes.NewReader(encoded)},
	} {
		var out bytes.Buffer
		if err := (Gzip{}).Decode(context.Background(), src, &out); err != nil || !bytes.Equal(out.Bytes(), raw) {
			t.Fatal("Copy", err)
		}
	}
	for _, src := range []io.Reader{bytes.NewReader(nil), new(bytes.Buffer)} {
		if err := (Gzip{}).Decode(context.Background(), src, io.Discard); !errors.Is(err, io.EOF) {
			t.Fatal("empty reader must report EOF", err)
		}
	}
	input := bytes.NewReader(append([]byte("skip"), encoded...))
	input.Seek(4, io.SeekStart)
	var out bytes.Buffer
	if err := (Gzip{}).Decode(context.Background(), input, &out); err != nil || input.Len() != 0 || !bytes.Equal(out.Bytes(), raw) {
		t.Fatal("reader's remaining bytes or offset changed", err)
	}
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			data := bytes.Repeat([]byte{byte(i)}, 32+i*17)
			fixture := fixedFixture(data)
			for range 20 {
				var decoded bytes.Buffer
				if err := (Gzip{}).DecodeBytes(context.Background(), fixture, &decoded); err != nil || !bytes.Equal(decoded.Bytes(), data) {
					t.Error("concurrent decode", err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

type failingWriter struct{ err error }

func (w failingWriter) Write(p []byte) (int, error) { return 0, w.err }

func TestCorruptionCancellationAndWriterErrors(t *testing.T) {
	raw := bytes.Repeat([]byte("verify"), 100)
	encoded := fixedFixture(raw)
	for _, offset := range []int{len(encoded) - 8, len(encoded) - 4} {
		bad := bytes.Clone(encoded)
		bad[offset] ^= 1
		if err := (Gzip{}).DecodeBytes(context.Background(), bad, io.Discard); !errors.Is(err, gzip.ErrChecksum) {
			t.Fatal("bad CRC/ISIZE accepted", err)
		}
	}
	for n := 1; n < len(encoded); n++ {
		if err := (Gzip{}).DecodeBytes(context.Background(), encoded[:n], io.Discard); err == nil {
			t.Fatalf("truncation at %d accepted", n)
		}
	}
	bad := bytes.Clone(encoded)
	binary.LittleEndian.PutUint32(bad[len(bad)-4:], ^uint32(0))
	if err := (Gzip{}).DecodeBytes(context.Background(), bad, io.Discard); !errors.Is(err, gzip.ErrChecksum) {
		t.Fatal("oversized ISIZE accepted", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := (Gzip{}).DecodeBytes(ctx, encoded, io.Discard); !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation ignored", err)
	}
	broken := errors.New("broken destination")
	if err := (Gzip{}).DecodeBytes(context.Background(), encoded, failingWriter{broken}); !errors.Is(err, broken) {
		t.Fatal("writer error lost", err)
	}
	if err := (Gzip{}).DecodeBytes(context.Background(), encoded, failingWriter{}); !errors.Is(err, io.ErrShortWrite) {
		t.Fatal("short write accepted", err)
	}
}

func FuzzGzipDecode(f *testing.F) {
	for _, raw := range [][]byte{nil, []byte("hello"), bytes.Repeat([]byte{0, 255, 143, 144}, 100)} {
		f.Add(fixedFixture(raw))
		f.Add(standardFixture(f, raw))
	}
	f.Fuzz(func(t *testing.T, in []byte) {
		if len(in) > 64<<10 {
			t.Skip()
		}
		r, err := gzip.NewReader(bytes.NewReader(in))
		var want []byte
		if err == nil {
			want, err = io.ReadAll(io.LimitReader(r, (1<<20)+1))
			r.Close()
			if len(want) > 1<<20 {
				t.Skip()
			}
		}
		var out bytes.Buffer
		gotErr := (Gzip{}).DecodeBytes(context.Background(), in, &out)
		if err == nil {
			if gotErr != nil || !bytes.Equal(want, out.Bytes()) {
				t.Fatal("decoded output differs from standard gzip", gotErr)
			}
		} else if gotErr == nil {
			t.Fatal("accepted invalid gzip rejected by standard library", err)
		}
	})
}
