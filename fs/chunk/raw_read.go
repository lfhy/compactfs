package chunk

import (
	"bytes"
	"context"
	"errors"
	"io"
)

// readRawBuffer borrows only the unused tail of dst. Its caller has checked
// size against Available; errors never publish any of the borrowed bytes.
// The final Write aliases that tail and only commits its length.
func readRawBuffer(ctx context.Context, source io.Reader, dst *bytes.Buffer, size int) (int64, error) {
	data := dst.AvailableBuffer()[:size]
	total, empty := 0, 0
	ended := false
	for total < size {
		if err := ctx.Err(); err != nil {
			return int64(total), err
		}
		n, err := source.Read(data[total:])
		if n < 0 || n > size-total {
			return int64(total), errors.New("raw object reader returned an invalid count")
		}
		total += n
		// ReadFull would discard a non-EOF error accompanying the final bytes.
		if err != nil {
			if err != io.EOF {
				return int64(total), err
			}
			if total != size {
				return int64(total), io.ErrUnexpectedEOF
			}
			ended = true
			break
		}
		if n != 0 {
			empty = 0
		} else {
			empty++
			if empty >= 100 {
				return int64(total), io.ErrNoProgress
			}
		}
	}
	// Reaching the declared length alone does not verify a stream's final
	// checksum/error. Probe EOF without growing dst or retaining extra bytes.
	var tail [1]byte
	for empty = 0; !ended; empty++ {
		if err := ctx.Err(); err != nil {
			return int64(total), err
		}
		n, err := source.Read(tail[:])
		if n < 0 || n > len(tail) {
			return int64(total), errors.New("raw object reader returned an invalid count")
		}
		total += n
		if err != nil && err != io.EOF {
			return int64(total), err
		}
		if n != 0 {
			return int64(total), errors.New("raw object exceeds declared size")
		}
		if err == io.EOF {
			break
		}
		if empty >= 99 {
			return int64(total), io.ErrNoProgress
		}
	}
	if err := ctx.Err(); err != nil {
		return int64(total), err
	}
	if size != 0 {
		_, _ = dst.Write(data)
	}
	return int64(total), nil
}
