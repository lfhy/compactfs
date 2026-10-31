package codec

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"os"
	"testing"

	fastgzip "github.com/klauspost/compress/gzip"
)

// An actual committed FPGA or CPU object avoids confusing wire-format costs
// with IPC. All readers validate the complete gzip CRC/trailer on every pass.
func BenchmarkGzipDecoder(b *testing.B) {
	name := os.Getenv("COMPACTFS_GZIP_BENCH_FIXTURE")
	if name == "" {
		b.Skip("set COMPACTFS_GZIP_BENCH_FIXTURE to a gzip object")
	}
	encoded, err := os.ReadFile(name)
	if err != nil {
		b.Fatal(err)
	}
	reference, err := gzip.NewReader(bytes.NewReader(encoded))
	if err != nil {
		b.Fatal(err)
	}
	raw, err := io.ReadAll(reference)
	if err != nil {
		b.Fatal(err)
	}
	reference.Close()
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
				}, error) { if fast {
					return fastgzip.NewReader(bytes.NewReader(encoded))
				}; return gzip.NewReader(bytes.NewReader(encoded)) }
				reader, err = newReader()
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
