package backend

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/klauspost/reedsolomon"
)

const arrayStripeBytes = 256 << 10

// Each active copy borrows one fixed-size buffer until its read/write finishes;
// only private temporary files retain the snapshot after that buffer is returned.
var arraySpoolBuffers = sync.Pool{New: func() any { return make([]byte, 1<<20) }}

type arrayRecord struct {
	layout         [32]byte
	key            string
	size, partSize int64
	stripe         int
	modified       int64
	digest         [32]byte
	hashes         [][32]byte
	deleted        bool
}

func (r *arrayRecord) object() Object {
	return Object{Key: r.key, Size: r.size, ModTime: time.Unix(0, r.modified), ETag: hex.EncodeToString(r.digest[:])}
}
func (r *arrayRecord) partKey(pos int) string {
	return arrayPrefix + "parts/" + hex.EncodeToString(r.layout[:]) + "/" + arrayRecordKey(r.key)[len(arrayPrefix+"objects/"):] + "/" + hex.EncodeToString(r.digest[:]) + "/" + strconv.Itoa(pos)
}
func (r *arrayRecord) marshal() []byte {
	data := append([]byte("CPFSAO01"), r.layout[:]...)
	flag := byte(0)
	if r.deleted {
		flag = 1
	}
	data = append(data, flag)
	data = binary.BigEndian.AppendUint32(data, uint32(len(r.key)))
	data = append(data, r.key...)
	data = binary.BigEndian.AppendUint64(data, uint64(r.size))
	data = binary.BigEndian.AppendUint64(data, uint64(r.partSize))
	data = binary.BigEndian.AppendUint32(data, uint32(r.stripe))
	data = binary.BigEndian.AppendUint64(data, uint64(r.modified))
	data = append(data, r.digest[:]...)
	data = binary.BigEndian.AppendUint16(data, uint16(len(r.hashes)))
	for _, h := range r.hashes {
		data = append(data, h[:]...)
	}
	sum := sha256.Sum256(data)
	return append(data, sum[:]...)
}
func (a *Array) parseRecord(data []byte, key string) (*arrayRecord, error) {
	if len(data) < 143 || len(data) > 64<<10 || string(data[:8]) != "CPFSAO01" {
		return nil, errors.New("invalid array commit record")
	}
	sum := sha256.Sum256(data[:len(data)-32])
	if !bytes.Equal(sum[:], data[len(data)-32:]) || !bytes.Equal(data[8:40], a.fingerprint[:]) {
		return nil, ErrArrayLayout
	}
	if data[40] > 1 {
		return nil, ErrArrayLayout
	}
	n := int(binary.BigEndian.Uint32(data[41:45]))
	if n < 1 || n > 16384 || 45+n+8+8+4+8+32+2+32 > len(data) {
		return nil, ErrArrayLayout
	}
	r := &arrayRecord{key: string(data[45 : 45+n]), layout: a.fingerprint, deleted: data[40] == 1}
	if key != "" && r.key != key {
		return nil, ErrArrayLayout
	}
	if clean, err := cleanKey(r.key); err != nil || clean != r.key {
		return nil, ErrArrayLayout
	}
	pos := 45 + n
	r.size = int64(binary.BigEndian.Uint64(data[pos:]))
	pos += 8
	r.partSize = int64(binary.BigEndian.Uint64(data[pos:]))
	pos += 8
	r.stripe = int(binary.BigEndian.Uint32(data[pos:]))
	pos += 4
	r.modified = int64(binary.BigEndian.Uint64(data[pos:]))
	pos += 8
	copy(r.digest[:], data[pos:pos+32])
	pos += 32
	count := int(binary.BigEndian.Uint16(data[pos:]))
	pos += 2
	if count != a.width || pos+32*count+32 != len(data) || r.size < 0 || r.partSize < 0 || r.stripe < 1 || r.stripe > arrayStripeBytes {
		return nil, ErrArrayLayout
	}
	expected := r.size
	if a.parity > 0 && r.size > 0 {
		// Size arithmetic cannot overflow for the bounded stripe and width.
		stripeWidth := int64(r.stripe * a.data)
		expected = ((r.size-1)/stripeWidth + 1) * int64(r.stripe)
	}
	if expected != r.partSize {
		return nil, ErrArrayLayout
	}
	r.hashes = make([][32]byte, count)
	for i := range r.hashes {
		copy(r.hashes[i][:], data[pos:pos+32])
		pos += 32
	}
	return r, nil
}

// arrayFile is an owned temporary file. Every failure removes it; Get transfers
// exactly one file to the caller, whose Close closes and removes it.
type arrayFile struct {
	*os.File
	size     int64
	sum      [32]byte
	borrowed bool
}

func (f *arrayFile) Close() error {
	if f == nil || f.File == nil {
		return nil
	}
	name := f.Name()
	err := f.File.Close()
	var removeErr error
	if !f.borrowed {
		removeErr = os.Remove(name)
	}
	f.File = nil
	if errors.Is(removeErr, os.ErrNotExist) {
		removeErr = nil
	}
	return errors.Join(err, removeErr)
}
func closeArrayFiles(files []*arrayFile) {
	for _, f := range files {
		if f != nil {
			_ = f.Close()
		}
	}
}
func (a *Array) temporary() (*arrayFile, error) {
	f, err := os.CreateTemp(a.options.TempDir, "compactfs-array-*")
	if err != nil {
		return nil, err
	}
	return &arrayFile{File: f}, nil
}
func (a *Array) spool(ctx context.Context, r io.Reader, size int64) (_ *arrayFile, err error) {
	f, err := a.temporary()
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			f.Close()
		}
	}()
	h := sha256.New()
	buffer := arraySpoolBuffers.Get().([]byte)
	defer arraySpoolBuffers.Put(buffer)
	f.size, err = io.CopyBuffer(io.MultiWriter(f.File, h), contextReader{ctx, r}, buffer)
	if err != nil {
		return nil, err
	}
	if size >= 0 && size != f.size {
		return nil, fmt.Errorf("array object size: got %d, expected %d", f.size, size)
	}
	copy(f.sum[:], h.Sum(nil))
	if _, err = f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	return f, nil
}

// hashFile verifies a seekable immutable source without changing its offset.
// RAID0 can publish one representation directly from such a source, so it
// only needs the digest pass; the old spool is retained for parity/mirror
// layouts and reader-only callers.
func (a *Array) hashFile(ctx context.Context, source *os.File, size int64) ([32]byte, error) {
	var sum [32]byte
	if source == nil || size < 0 {
		return sum, errors.New("array import source is invalid")
	}
	info, err := source.Stat()
	if err != nil {
		return sum, err
	}
	if !info.Mode().IsRegular() || info.Size() != size {
		return sum, fmt.Errorf("array import source size: got %d, expected %d", info.Size(), size)
	}
	h := sha256.New()
	buffer := arraySpoolBuffers.Get().([]byte)
	defer arraySpoolBuffers.Put(buffer)
	written, err := io.CopyBuffer(h, contextReader{ctx, io.NewSectionReader(source, 0, size)}, buffer)
	if err != nil {
		return sum, err
	}
	if written != size {
		return sum, fmt.Errorf("array import source size: got %d, expected %d", written, size)
	}
	copy(sum[:], h.Sum(nil))
	return sum, nil
}

func (a *Array) encode(ctx context.Context, key string, input *arrayFile) (_ *arrayRecord, files []*arrayFile, err error) {
	r := &arrayRecord{key: key, layout: a.fingerprint, size: input.size, digest: input.sum, modified: time.Now().UnixNano(), stripe: 1, partSize: input.size, hashes: make([][32]byte, a.width)}
	if a.parity == 0 {
		// Independent descriptors borrow the spool path; only input removes it.
		files = make([]*arrayFile, a.width)
		for i := range files {
			// Duplicate through an independent read-only open, without copying.
			fd, openErr := os.Open(input.Name())
			if openErr != nil {
				closeArrayFiles(files)
				return nil, nil, openErr
			}
			files[i] = &arrayFile{File: fd, borrowed: true}
			r.hashes[i] = input.sum
		}
		return r, files, nil
	}
	if input.size > 0 {
		target := (input.size-1)/int64(a.data) + 1
		r.stripe = arrayStripeBytes
		if target < int64(r.stripe) {
			r.stripe = int(target)
		}
		width := int64(r.stripe * a.data)
		r.partSize = ((input.size-1)/width + 1) * int64(r.stripe)
	} else {
		r.partSize = 0
	}
	files = make([]*arrayFile, a.width)
	defer func() {
		if err != nil {
			closeArrayFiles(files)
		}
	}()
	hashes := make([]hash.Hash, a.width)
	for i := range files {
		files[i], err = a.temporary()
		if err != nil {
			return nil, files, err
		}
		hashes[i] = sha256.New()
	}
	encoder, err := reedsolomon.New(a.data, a.parity)
	if err != nil {
		return nil, files, err
	}
	shards := make([][]byte, a.width)
	for i := range shards {
		shards[i] = make([]byte, r.stripe)
	}
	remaining := input.size
	for offset := int64(0); offset < r.partSize; offset += int64(r.stripe) {
		if err = ctx.Err(); err != nil {
			return nil, files, err
		}
		for i := 0; i < a.data; i++ {
			clear(shards[i])
			count := int64(r.stripe)
			if count > remaining {
				count = remaining
			}
			if count > 0 {
				_, err = io.ReadFull(input, shards[i][:int(count)])
				if err != nil {
					return nil, files, err
				}
			}
			remaining -= count
		}
		if err = encoder.Encode(shards); err != nil {
			return nil, files, err
		}
		for i, f := range files {
			if _, err = f.Write(shards[i]); err != nil {
				return nil, files, err
			}
			_, _ = hashes[i].Write(shards[i])
		}
	}
	for i := range files {
		copy(r.hashes[i][:], hashes[i].Sum(nil))
	}
	return r, files, nil
}

func (a *Array) downloadPart(ctx context.Context, r *arrayRecord, pos, index int) (_ *arrayFile, err error) {
	reader, err := a.options.Members[index].Backend.Get(ctx, r.partKey(pos))
	if err != nil {
		return nil, err
	}
	f, err := a.spool(ctx, io.LimitReader(reader, r.partSize+1), r.partSize)
	err = errors.Join(err, reader.Close())
	if err != nil {
		if f != nil {
			_ = f.Close()
		}
		return nil, err
	}
	if f.sum != r.hashes[pos] {
		f.Close()
		return nil, errors.New("array shard checksum mismatch")
	}
	return f, nil
}

func (a *Array) decode(ctx context.Context, r *arrayRecord) (*arrayFile, error) {
	return a.decodeSkipping(ctx, r, nil)
}

// decodeSkipping reconstructs an object while treating explicitly declared
// unavailable members as erasures. A mirror layout reads the surviving side; a
// parity layout reconstructs the skipped shard. A skipped member is never read,
// so a truly unreadable tree cannot abort a tolerant rebuild.
func (a *Array) decodeSkipping(ctx context.Context, r *arrayRecord, skip map[string]struct{}) (_ *arrayFile, err error) {
	indices := a.members(r.key)
	if a.parity == 0 {
		var failures []error
		for pos, index := range indices {
			if a.repairMemberSkipped(index, skip) {
				continue
			}
			f, readErr := a.downloadPart(ctx, r, pos, index)
			if readErr == nil {
				if f.sum != r.digest {
					f.Close()
					return nil, errors.New("array object checksum mismatch")
				}
				return f, nil
			}
			failures = append(failures, readErr)
		}
		return nil, fmt.Errorf("%w: %w", ErrArrayUnavailable, errors.Join(failures...))
	}
	files := make([]*arrayFile, a.width)
	defer closeArrayFiles(files)
	// Healthy reads fetch data shards only. Parity traffic is required only
	// when a data shard is missing/corrupt.
	_ = a.parallel(indices[:a.data], func(pos, index int) error {
		if a.repairMemberSkipped(index, skip) {
			return nil
		}
		var err error
		files[pos], err = a.downloadPart(ctx, r, pos, index)
		return err
	})
	good := 0
	for _, f := range files {
		if f != nil {
			good++
		}
	}
	if good < a.data {
		_ = a.parallel(indices[a.data:], func(pos, index int) error {
			if a.repairMemberSkipped(index, skip) {
				return nil
			}
			var err error
			files[a.data+pos], err = a.downloadPart(ctx, r, a.data+pos, index)
			return err
		})
		for _, f := range files[a.data:] {
			if f != nil {
				good++
			}
		}
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if good < a.data {
		return nil, ErrArrayUnavailable
	}
	result, err := a.temporary()
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			result.Close()
		}
	}()
	encoder, err := reedsolomon.New(a.data, a.parity)
	if err != nil {
		return nil, err
	}
	blocks := make([][]byte, a.width)
	for i, f := range files {
		if f != nil {
			blocks[i] = make([]byte, r.stripe)
		}
	}
	sum := sha256.New()
	writer := io.MultiWriter(result.File, sum)
	remaining := r.size
	for offset := int64(0); offset < r.partSize; offset += int64(r.stripe) {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		shards := make([][]byte, a.width)
		for i, f := range files {
			if f != nil {
				_, err = f.ReadAt(blocks[i], offset)
				if err != nil {
					return nil, err
				}
				shards[i] = blocks[i]
			}
		}
		if err = encoder.ReconstructData(shards); err != nil {
			return nil, err
		}
		for i := 0; i < a.data; i++ {
			count := int64(r.stripe)
			if count > remaining {
				count = remaining
			}
			if count > 0 {
				if _, err = writer.Write(shards[i][:int(count)]); err != nil {
					return nil, err
				}
			}
			remaining -= count
		}
	}
	if remaining != 0 || !bytes.Equal(sum.Sum(nil), r.digest[:]) {
		return nil, errors.New("reconstructed array object checksum mismatch")
	}
	if _, err = result.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	result.size, result.sum = r.size, r.digest
	return result, nil
}
