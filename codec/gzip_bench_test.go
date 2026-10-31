package codec

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"os"
	"testing"

	fastgzip "github.com/klauspost/compress/gzip"
)

// An actual committed FPGA or CPU object avoids confusing wire-format costs
// with IPC. All readers validate the complete gzip CRC/trailer on every pass.
func BenchmarkGzipDecoder(b *testing.B) {
	encoded, raw := gzipBenchmarkFixture(b)
	for _, fast := range []bool{false, true} {
		for _, reuse := range []bool{false, true} {
			b.Run(fmt.Sprintf("fast=%v/reuse=%v", fast, reuse), func(b *testing.B) {
				var reader interface {
					io.ReadCloser
					Reset(io.Reader) error
				}
				newReader := func() (interface {
					io.ReadCloser
					Reset(io.Reader) error
				}, error) {
					if fast {
						return fastgzip.NewReader(bytes.NewReader(encoded))
					}
					return gzip.NewReader(bytes.NewReader(encoded))
				}
				reader, err := newReader()
				if err != nil {
					b.Fatal(err)
				}
				decoded, err := io.ReadAll(reader)
				reader.Close()
				if err != nil || !bytes.Equal(decoded, raw) {
					b.Fatal("decoder output differs", err)
				}
				b.SetBytes(int64(len(raw)))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if reuse {
						err = reader.Reset(bytes.NewReader(encoded))
					} else {
						reader, err = newReader()
					}
					if err != nil {
						b.Fatal(err)
					}
					n, err := io.Copy(io.Discard, reader)
					reader.Close()
					if err != nil || n != int64(len(raw)) {
						b.Fatal(n, err)
					}
				}
			})
		}
	}
}

// Compare the production copy pattern and gzip level with the existing pure Go
// alternative. Validate the wire format with the standard reader before timing.
func BenchmarkGzipEncoder(b *testing.B) {
	_, raw := gzipBenchmarkFixture(b)
	for _, fast := range []bool{false, true} {
		for _, reuse := range []bool{false, true} {
			b.Run(fmt.Sprintf("fast=%v/reuse=%v", fast, reuse), func(b *testing.B) {
				type resetWriter interface {
					io.WriteCloser
					Reset(io.Writer)
				}
				newWriter := func(dst io.Writer) (resetWriter, error) {
					if fast {
						return fastgzip.NewWriterLevel(dst, gzip.BestSpeed)
					}
					return gzip.NewWriterLevel(dst, gzip.BestSpeed)
				}
				var output bytes.Buffer
				writer, err := newWriter(&output)
				if err != nil {
					b.Fatal(err)
				}
				encode := func() {
					if _, err := io.Copy(writer, contextReader{ctx: context.Background(), r: bytesReader(raw)}); err != nil {
						b.Fatal(err)
					}
					if err := writer.Close(); err != nil {
						b.Fatal(err)
					}
				}
				encode()
				storedSize := output.Len()
				check, err := gzip.NewReader(bytes.NewReader(output.Bytes()))
				if err != nil {
					b.Fatal(err)
				}
				decoded, err := io.ReadAll(check)
				check.Close()
				if err != nil || !bytes.Equal(raw, decoded) {
					b.Fatal("encoder output differs", err)
				}
				b.SetBytes(int64(len(raw)))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if reuse {
						writer.Reset(io.Discard)
					} else {
						writer, err = newWriter(io.Discard)
						if err != nil {
							b.Fatal(err)
						}
					}
					encode()
				}
				b.ReportMetric(float64(storedSize)/float64(len(raw)), "stored/raw")
			})
		}
	}
}

// This includes the public codec's acquire/release and cancellation-aware copy,
// rather than assuming a single Reset models the complete production path.
func BenchmarkGzipProductionEncoder(b *testing.B) {
	_, raw := gzipBenchmarkFixture(b)
	for _, reuse := range []bool{false, true} {
		b.Run(fmt.Sprintf("reuse=%v", reuse), func(b *testing.B) {
			encoder, _ := NewGzip(1)
			if !reuse {
				encoder = &Gzip{Level: 1}
			}
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := encoder.Encode(context.Background(), raw, io.Discard); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func gzipBenchmarkFixture(b *testing.B) ([]byte, []byte) {
	b.Helper()
	name := os.Getenv("COMPACTFS_GZIP_BENCH_FIXTURE")
	if name == "" {
		b.Skip("set COMPACTFS_GZIP_BENCH_FIXTURE to a gzip object")
	}
	encoded, err := os.ReadFile(name)
	if err != nil {
		b.Fatal(err)
	}
	reader, err := gzip.NewReader(bytes.NewReader(encoded))
	if err != nil {
		b.Fatal(err)
	}
	raw, err := io.ReadAll(reader)
	reader.Close()
	if err != nil {
		b.Fatal(err)
	}
	return encoded, raw
}
