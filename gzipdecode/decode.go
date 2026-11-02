// Package gzipdecode decodes standard gzip chunks without cgo. Fixed-Huffman
// chunks use a whole-buffer fast path; other streams use the general decoder.
package gzipdecode

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"hash/crc32"
	"io"
	"math/bits"

	fastgzip "github.com/klauspost/compress/gzip"
)

// MaxFastSize bounds speculative output allocation, including corrupt ISIZE
// fields. Larger chunks still decode through the general streaming path.
const MaxFastSize = 16 << 20

// At most 64 MiB of idle output storage is retained, independently of GOMAXPROCS.
var outputs = make(chan []byte, 4)

// Decode decodes a complete gzip byte slice. It accepts concatenated members,
// optional headers, and all standard DEFLATE block types. The fast path never
// publishes bytes until the entire member's size and CRC have been verified.
// Callers must not modify encoded during the call.
func Decode(ctx context.Context, encoded []byte, dst io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if start := bodyOffset(encoded); start > 0 && (encoded[start]>>1)&3 <= 1 {
		size := int(binary.LittleEndian.Uint32(encoded[len(encoded)-4:]))
		if size <= MaxFastSize && size >= 0 {
			out := getOutput(size)
			defer putOutput(out)
			ok, err := inflateFixed(ctx, encoded, out, start)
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
	return copyStreaming(ctx, bytes.NewReader(encoded), dst)
}

// Copy decodes a gzip reader. bytes.Reader and bytes.Buffer expose a complete
// chunk to Decode through WriteTo without copying their backing slice. Other
// readers use the general streaming decoder, with no whole-input buffering.
func Copy(ctx context.Context, src io.Reader, dst io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// These concrete types pass all remaining bytes to one Write call. An
	// arbitrary io.WriterTo may write multiple partial chunks and is unsafe
	// to treat as a complete gzip member.
	switch r := src.(type) {
	case *bytes.Reader:
		if r.Len() == 0 {
			return Decode(ctx, nil, dst)
		}
		_, err := r.WriteTo(chunkWriter{ctx, dst})
		return err
	case *bytes.Buffer:
		if r.Len() == 0 {
			return Decode(ctx, nil, dst)
		}
		_, err := r.WriteTo(chunkWriter{ctx, dst})
		return err
	default:
		return copyStreaming(ctx, src, dst)
	}
}

type chunkWriter struct {
	ctx context.Context
	dst io.Writer
}

func (w chunkWriter) Write(encoded []byte) (int, error) {
	if err := Decode(w.ctx, encoded, w.dst); err != nil {
		return 0, err
	}
	return len(encoded), nil
}

func copyStreaming(ctx context.Context, src io.Reader, dst io.Writer) error {
	r, err := fastgzip.NewReader(contextReader{ctx, src})
	if err != nil {
		return err
	}
	defer r.Close()
	_, err = io.Copy(contextWriter{ctx, dst}, r)
	return err
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

type contextWriter struct {
	ctx context.Context
	w   io.Writer
}

func (w contextWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	return w.w.Write(p)
}

func bodyOffset(in []byte) int {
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

func getOutput(size int) []byte {
	select {
	case out := <-outputs:
		if cap(out) >= size {
			return out[:size]
		}
	default:
	}
	return make([]byte, size)
}

func putOutput(out []byte) {
	select {
	case outputs <- out[:0]:
	default:
	}
}

var lengthBase = [...]uint16{3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115, 131, 163, 195, 227, 258}
var lengthExtra = [...]uint8{0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0}

// Low 9 bits: symbol; next 4: code length; next 9: match length base;
// remaining bits: match length extra-bit count. RFC 1951 section 3.2.6.
var fixedCodes = func() (table [512]uint32) {
	for symbol := 0; symbol < 288; symbol++ {
		var code, width int
		switch {
		case symbol < 144:
			code, width = 0x30+symbol, 8
		case symbol < 256:
			code, width = 0x190+symbol-144, 9
		case symbol < 280:
			code, width = symbol-256, 7
		default:
			code, width = 0xc0+symbol-280, 8
		}
		prefix := int(bits.Reverse16(uint16(code)) >> (16 - width))
		entry := uint32(symbol) | uint32(width)<<9
		if symbol >= 257 && symbol <= 285 {
			entry |= uint32(lengthBase[symbol-257])<<13 | uint32(lengthExtra[symbol-257])<<22
		}
		for i := prefix; i < len(table); i += 1 << width {
			table[i] = entry
		}
	}
	return
}()

// Fixed distance codes are five reversed bits. Pack base and extra-bit count.
var fixedDistances = func() (table [32]uint32) {
	base := [...]uint16{1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1025, 1537, 2049, 3073, 4097, 6145, 8193, 12289, 16385, 24577}
	for code, value := range base {
		extra := max(0, code/2-1)
		table[bits.Reverse8(uint8(code))>>3] = uint32(value) | uint32(extra)<<16
	}
	return
}()

// inflateFixed accepts stored/fixed blocks and keeps all history in the bounded
// output slice. A false result requests the general decoder, with no output
// published. All input loads and output copies are checked; no unsafe is used.
func inflateFixed(ctx context.Context, in, out []byte, start int) (bool, error) {
	var word uint64
	var have uint
	pos, written := start, 0
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if have < 32 {
			if len(in)-pos < 4 {
				return false, nil
			}
			word |= uint64(binary.LittleEndian.Uint32(in[pos:])) << (have & 63)
			have += 32
			pos += 4
		}
		header := word & 7
		word >>= 3
		have -= 3
		switch (header >> 1) & 3 {
		case 0:
			// Rewind prefetched whole bytes after aligning the stored block.
			discard := have & 7
			have -= discard
			pos -= int(have / 8)
			word, have = 0, 0
			if len(in)-pos < 4 {
				return false, nil
			}
			n := int(binary.LittleEndian.Uint16(in[pos:]))
			if uint16(n)^binary.LittleEndian.Uint16(in[pos+2:]) != 0xffff {
				return false, nil
			}
			pos += 4
			if n > len(out)-written || n > len(in)-pos-8 {
				return false, nil
			}
			copy(out[written:written+n], in[pos:pos+n])
			pos += n
			written += n
		case 1:
			for tokens := 0; ; tokens++ {
				if tokens&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return false, err
					}
				}
				if have < 32 {
					if len(in)-pos < 4 {
						return false, nil
					}
					word |= uint64(binary.LittleEndian.Uint32(in[pos:])) << (have & 63)
					have += 32
					pos += 4
				}
				entry := fixedCodes[word&511]
				if entry&511 < 256 {
					if written == len(out) {
						return false, nil
					}
					out[written] = byte(entry)
					width := (entry >> 9) & 15
					word >>= width
					have -= uint(width)
					written++
					// Three literals consume at most 27 bits. The 32-bit refill
					// above lets us avoid two loop/refill/cancellation dispatches.
					// Keep the table in L1 rather than a large paired-symbol table.
					if len(out)-written >= 2 {
						entry = fixedCodes[word&511]
						if entry&511 < 256 {
							out[written] = byte(entry)
							width = (entry >> 9) & 15
							word >>= width
							have -= uint(width)
							written++
							entry = fixedCodes[word&511]
							if entry&511 < 256 {
								out[written] = byte(entry)
								width = (entry >> 9) & 15
								word >>= width
								have -= uint(width)
								written++
							}
						}
					}
					continue
				}
				width := (entry >> 9) & 15
				word >>= width
				have -= uint(width)
				symbol := entry & 511
				if symbol == 256 {
					break
				}
				if symbol > 285 {
					return false, nil
				}
				extra := (entry >> 22) & 7
				length := int((entry>>13)&511) + int(word&((1<<extra)-1))
				word >>= extra
				have -= uint(extra)
				distanceCode := fixedDistances[word&31]
				word >>= 5
				have -= 5
				if distanceCode == 0 {
					return false, nil
				}
				extra = (distanceCode >> 16) & 15
				distance := int(distanceCode&65535) + int(word&((1<<extra)-1))
				word >>= extra
				have -= uint(extra)
				if distance > written || length > len(out)-written {
					return false, nil
				}
				// Short distances may overlap. Grow the initialized history by
				// doubling, rather than copying match bytes individually.
				for done := 0; done < length; {
					n := min(distance+done, length-done)
					copy(out[written+done:written+done+n], out[written-distance:written-distance+n])
					done += n
				}
				written += length
			}
		default:
			return false, nil
		}
		if header&1 != 0 {
			// CRC bytes can serve as read-ahead, but may never be consumed as
			// DEFLATE. A second member or trailing bytes use the general path.
			return written == len(out) && pos-int(have/8) == len(in)-8, nil
		}
	}
}
