package chunk

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
)

const manifestMagic = "CFSCDC02"

// LeafRefs expands a CDC reference without I/O. CDC manifests are inline in
// metadata and contain leaf codec IDs, lengths and hashes in logical order.
// Nested manifests are rejected, bounding memory, depth and recovery work.
func LeafRefs(parent Ref) ([]Ref, error) {
	if err := ValidateLocation(parent); err != nil {
		return nil, err
	}
	if parent.Codec != CDCCodec {
		if parent.Manifest != "" {
			return nil, errors.New("leaf chunk has a CDC manifest")
		}
		return []Ref{parent}, nil
	}
	data := []byte(parent.Manifest)
	if len(data) < 12 || string(data[:8]) != manifestMagic || parent.RawSize <= 0 || parent.RawSize > 1<<30 {
		return nil, errors.New("invalid CDC manifest header")
	}
	count := int(binary.BigEndian.Uint32(data[8:12]))
	if count < 2 || count > MaxParts || count > (len(data)-12)/35 {
		return nil, errors.New("invalid CDC manifest count")
	}
	offset := 12
	refs := make([]Ref, 0, count)
	var rawTotal, storedTotal int64
	for i := 0; i < count; i++ {
		if len(data)-offset < 33 {
			return nil, io.ErrUnexpectedEOF
		}
		ref := Ref{Hash: hex.EncodeToString(data[offset : offset+16]), RawSize: int64(binary.BigEndian.Uint64(data[offset+16:])), StoredSize: int64(binary.BigEndian.Uint64(data[offset+24:]))}
		n := int(data[offset+32])
		offset += 33
		if n == 0 || n > len(data)-offset {
			return nil, errors.New("invalid CDC child codec length")
		}
		ref.Codec = string(data[offset : offset+n])
		offset += n
		for _, field := range []*string{&ref.DataVolumeID, &ref.EncodedHash} {
			if offset >= len(data) {
				return nil, io.ErrUnexpectedEOF
			}
			n := int(data[offset])
			offset++
			if n > len(data)-offset {
				return nil, io.ErrUnexpectedEOF
			}
			*field = string(data[offset : offset+n])
			offset += n
		}
		if err := ValidateLocation(ref); err != nil {
			return nil, err
		}
		if _, ok := LookupCodec(ref.Codec); !ok || ref.Codec == CDCCodec || ref.Codec == StagedCodec {
			return nil, fmt.Errorf("%w: CDC child %q", ErrUnknownCodec, ref.Codec)
		}
		if ref.RawSize <= 0 || ref.RawSize > parent.RawSize-rawTotal || ref.StoredSize <= 0 || ref.StoredSize > ref.RawSize {
			return nil, errors.New("invalid CDC child sizes")
		}
		rawTotal += ref.RawSize
		storedTotal += ref.StoredSize
		refs = append(refs, ref)
	}
	if offset != len(data) || rawTotal != parent.RawSize || storedTotal != parent.StoredSize {
		return nil, errors.New("CDC manifest size mismatch or trailing data")
	}
	return refs, nil
}

func makeManifest(refs []Ref) (string, error) {
	if len(refs) < 2 || len(refs) > MaxParts {
		return "", errors.New("invalid CDC child count")
	}
	data := make([]byte, 12, 12+len(refs)*40)
	copy(data, manifestMagic)
	binary.BigEndian.PutUint32(data[8:], uint32(len(refs)))
	for _, ref := range refs {
		if err := ValidateLocation(ref); err != nil {
			return "", err
		}
		hash, err := hex.DecodeString(ref.Hash)
		if err != nil || len(hash) != HashSize || len(ref.Codec) == 0 || len(ref.Codec) > 255 {
			return "", errors.New("invalid CDC child reference")
		}
		data = append(data, hash...)
		data = binary.BigEndian.AppendUint64(data, uint64(ref.RawSize))
		data = binary.BigEndian.AppendUint64(data, uint64(ref.StoredSize))
		data = append(data, byte(len(ref.Codec)))
		data = append(data, ref.Codec...)
		for _, field := range []string{ref.DataVolumeID, ref.EncodedHash} {
			data = append(data, byte(len(field)))
			data = append(data, field...)
		}
	}
	return string(data), nil
}

func (s *Store) putContent(ctx context.Context, raw []byte, source *os.File, expected string) (Ref, error) {
	if s == nil || s.Backend == nil || s.Codec == nil {
		return Ref{}, errors.New("chunk store backend and codec are required")
	}
	if err := ctx.Err(); err != nil {
		return Ref{}, err
	}
	hash := Hash(raw)
	if expected != "" && expected != hash {
		return Ref{}, ErrChecksumMismatch
	}
	options, err := s.Chunking.Normalize(max(len(raw), s.Chunking.MaxSize))
	if err != nil {
		return Ref{}, err
	}
	spans, err := options.ContentSpans(raw)
	if err != nil {
		return Ref{}, err
	}
	if len(spans) < 2 {
		return s.putLeaf(ctx, raw, source, hash)
	}
	refs := make([]Ref, 0, len(spans))
	var stored int64
	for _, span := range spans {
		ref, err := s.putLeaf(ctx, raw[span.Start:span.End], nil, "")
		if err != nil {
			return Ref{}, err
		}
		refs = append(refs, ref)
		stored += ref.StoredSize
	}
	manifest, err := makeManifest(refs)
	if err != nil {
		return Ref{}, err
	}
	parent := Ref{Hash: hash, RawSize: int64(len(raw)), StoredSize: stored, Codec: CDCCodec, Manifest: manifest}
	_, err = LeafRefs(parent)
	return parent, err
}

func (s *Store) getContent(ctx context.Context, parent Ref, dst io.Writer) error {
	refs, err := LeafRefs(parent)
	if err != nil {
		return err
	}
	raw := bytes.NewBuffer(make([]byte, 0, int(parent.RawSize)))
	for _, ref := range refs {
		start := raw.Len()
		if err := s.Get(ctx, ref, &boundedChunkWriter{writer: raw, left: ref.RawSize}); err != nil {
			return err
		}
		if int64(raw.Len()-start) != ref.RawSize || Hash(raw.Bytes()[start:]) != ref.Hash {
			return ErrChecksumMismatch
		}
	}
	if int64(raw.Len()) != parent.RawSize || Hash(raw.Bytes()) != parent.Hash {
		return ErrChecksumMismatch
	}
	_, err = io.Copy(dst, raw)
	return err
}

type boundedChunkWriter struct {
	writer io.Writer
	left   int64
}

func (w *boundedChunkWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > w.left {
		return 0, errors.New("decoded CDC child exceeds declared size")
	}
	n, err := w.writer.Write(p)
	w.left -= int64(n)
	return n, err
}
