package decoder

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"hash/crc32"
	"io"

	fastgzip "github.com/klauspost/compress/gzip"
)

// MaxGzipFastSize bounds speculative output allocation, including corrupt ISIZE
// fields. Larger chunks still decode through the general streaming path.
const MaxGzipFastSize = 16 << 20

// Gzip decodes standard gzip, using a bounded fixed-Huffman fast path for
// complete chunks and the general pure Go decoder for other streams.
type Gzip struct{}

func (Gzip) Name() string { return "gzip" }

// At most 64 MiB of idle output storage is retained, independently of GOMAXPROCS.
var gzipOutputs = make(chan []byte, 4)

// DecodeBytes decodes a complete gzip byte slice. It accepts concatenated members,
// optional headers, and all standard DEFLATE block types. The fast path never
// publishes bytes until the entire member's size and CRC have been verified.
// Callers must not modify encoded during the call.
func (Gzip) DecodeBytes(ctx context.Context, encoded []byte, dst io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if start := gzipBodyOffset(encoded); start > 0 && (encoded[start]>>1)&3 <= 1 {
		size := int(binary.LittleEndian.Uint32(encoded[len(encoded)-4:]))
		if size <= MaxGzipFastSize && size >= 0 {
			out := getGzipOutput(size)
			defer putGzipOutput(out)
			ok, err := inflateGzipFixed(ctx, encoded, out, start)
			if err != nil {
				return err
			}
			if ok {
				if crc32.ChecksumIEEE(out) != binary.LittleEndian.Uint32(encoded[len(encoded)-8:]) {
					return gzip.ErrChecksum
				}
				for len(out) > 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
					n := min(len(out), 64<<10)
					written, err := dst.Write(out[:n])
					if err != nil {
						return err
					}
					if written != n {
						return io.ErrShortWrite
					}
					out = out[n:]
				}
				return ctx.Err()
			}
		}
	}
	return copyGzipStreaming(ctx, bytes.NewReader(encoded), dst)
}

// Decode decodes a gzip reader. bytes.Reader and bytes.Buffer expose a complete
// chunk to DecodeBytes through WriteTo without copying their backing slice. Other
// readers use the general streaming decoder, with no whole-input buffering.
func (Gzip) Decode(ctx context.Context, src io.Reader, dst io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// These concrete types pass all remaining bytes to one Write call. An
	// arbitrary io.WriterTo may write multiple partial chunks and is unsafe
	// to treat as a complete gzip member.
	switch r := src.(type) {
	case *bytes.Reader:
		if r.Len() == 0 {
			return (Gzip{}).DecodeBytes(ctx, nil, dst)
		}
		_, err := r.WriteTo(gzipChunkWriter{ctx, dst})
		return err
	case *bytes.Buffer:
		if r.Len() == 0 {
			return (Gzip{}).DecodeBytes(ctx, nil, dst)
		}
		_, err := r.WriteTo(gzipChunkWriter{ctx, dst})
		return err
	default:
		return copyGzipStreaming(ctx, src, dst)
	}
}

type gzipChunkWriter struct {
	ctx context.Context
	dst io.Writer
}

func (w gzipChunkWriter) Write(encoded []byte) (int, error) {
	if err := (Gzip{}).DecodeBytes(w.ctx, encoded, w.dst); err != nil {
		return 0, err
	}
	return len(encoded), nil
}

func copyGzipStreaming(ctx context.Context, src io.Reader, dst io.Writer) error {
	r, err := fastgzip.NewReader(contextReader{ctx, src})
	if err != nil {
		return err
	}
	defer r.Close()
	_, err = io.Copy(contextWriter{ctx, dst}, r)
	return err
}

func gzipBodyOffset(in []byte) int {
	if len(in) < 19 || in[0] != 0x1f || in[1] != 0x8b || in[2] != 8 || in[3]>>5 != 0 {
		return 0
	}
	flags, pos := in[3], 10
	if flags&4 != 0 {
		if len(in)-pos < 2 {
			return 0
		}
		pos += 2 + int(binary.LittleEndian.Uint16(in[pos:]))
		if pos > len(in) {
			return 0
		}
	}
	for _, flag := range [...]byte{8, 16} {
		if flags&flag == 0 {
			continue
		}
		// Match the general reader's bound for name/comment fields.
		n := bytes.IndexByte(in[pos:min(pos+512, len(in))], 0)
		if n < 0 {
			return 0
		}
		pos += n + 1
	}
	if flags&2 != 0 {
		if len(in)-pos < 2 || uint16(crc32.ChecksumIEEE(in[:pos])) != binary.LittleEndian.Uint16(in[pos:]) {
			return 0
		}
		pos += 2
	}
	if len(in)-pos < 9 {
		return 0
	}
	return pos
}

func getGzipOutput(size int) []byte {
	select {
	case out := <-gzipOutputs:
		if cap(out) >= size {
			return out[:size]
		}
	default:
	}
	return make([]byte, size)
}

func putGzipOutput(out []byte) {
	select {
	case gzipOutputs <- out[:0]:
	default:
	}
}

var _ Decoder = Gzip{}
