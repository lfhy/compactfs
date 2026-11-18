// Package format defines the durable, versioned container format shared by
// compactfs metadata, chunk references, and every export protocol.
package format

import (
	"encoding/binary"
	"errors"
	"fmt"
)

const (
	// Magic identifies the volume-format record stored in metadata.
	Magic = "CFSFRM01"
	// CurrentVersion is the only volume-format schema this package writes.
	CurrentVersion = uint16(2)
	// CodecRegistryVersion freezes the codec-name mapping used by chunk refs.
	CodecRegistryVersion = uint16(3)

	magicBytes   = len(Magic)
	headerBytes  = magicBytes + 2 + 2 + 8 + 8 + 2 + 8 + 8 + 8 + 2
	maxChunkSize = uint64(1 << 30)
)

var (
	ErrInvalidFormat   = errors.New("invalid compactfs volume format")
	ErrUnsupported     = errors.New("unsupported compactfs volume format")
	ErrInvalidArgument = errors.New("invalid compactfs format argument")
)

// Volume is the immutable structural identity of a compactfs volume. It does
// not select one encoder for the whole volume: each chunk ref stores its wire
// codec from the frozen registry identified by CodecRegistry.
type Volume struct {
	Version       uint16
	CodecRegistry uint16
	// ChunkSize is the raw maximum of every non-final chunk and the indexing
	// unit used by file manifests. Reopening with another value would reinterpret
	// file offsets, so it is fixed when the volume is created.
	ChunkSize uint64
	// Chunking and CDC bounds select backend subdivision inside each fixed
	// raw addressing window. This policy is immutable for the volume.
	Chunking string
	ChunkMin uint64
	ChunkAvg uint64
	ChunkMax uint64
	// HashAlgorithm names the raw-content address used by backend object keys.
	HashAlgorithm string
	// Features is reserved for backward-compatible, format-defined flags. A
	// reader must reject flags it does not understand.
	Features uint64
}

// New returns the current format for a new volume.
func New(chunkSize int64) (Volume, error) {
	if chunkSize <= 0 || uint64(chunkSize) > maxChunkSize {
		return Volume{}, fmt.Errorf("%w: chunk size must be in 1..%d bytes", ErrInvalidArgument, maxChunkSize)
	}
	volume := Volume{
		Version:       CurrentVersion,
		CodecRegistry: CodecRegistryVersion,
		ChunkSize:     uint64(chunkSize),
		Chunking:      "fixed",
		HashAlgorithm: "xxh3-128",
	}
	return volume, volume.Validate()
}

// Validate checks whether this implementation can safely address and decode a
// volume. Unknown versions, codec registries, hash algorithms, or feature bits
// are rejected rather than treated as today's defaults.
func (v Volume) Validate() error {
	if v.Version != CurrentVersion {
		return fmt.Errorf("%w: volume version %d (supported %d)", ErrUnsupported, v.Version, CurrentVersion)
	}
	if v.CodecRegistry != CodecRegistryVersion {
		return fmt.Errorf("%w: codec registry %d (supported %d)", ErrUnsupported, v.CodecRegistry, CodecRegistryVersion)
	}
	if v.ChunkSize == 0 || v.ChunkSize > maxChunkSize {
		return fmt.Errorf("%w: chunk size %d", ErrInvalidFormat, v.ChunkSize)
	}
	switch v.Chunking {
	case "fixed":
		if v.ChunkMin != 0 || v.ChunkAvg != 0 || v.ChunkMax != 0 {
			return fmt.Errorf("%w: fixed chunking has CDC bounds", ErrInvalidFormat)
		}
	case "fastcdc":
		if v.ChunkMin < 1 || v.ChunkMin > v.ChunkAvg || v.ChunkAvg < 64 || v.ChunkAvg > v.ChunkMax || v.ChunkMax > v.ChunkSize || v.ChunkAvg&(v.ChunkAvg-1) != 0 || v.ChunkSize/v.ChunkMin > 65536 {
			return fmt.Errorf("%w: invalid FastCDC bounds", ErrInvalidFormat)
		}
	default:
		return fmt.Errorf("%w: chunking %q", ErrUnsupported, v.Chunking)
	}
	if v.HashAlgorithm != "xxh3-128" {
		return fmt.Errorf("%w: hash algorithm %q", ErrUnsupported, v.HashAlgorithm)
	}
	if v.Features != 0 {
		return fmt.Errorf("%w: feature flags 0x%x", ErrUnsupported, v.Features)
	}
	return nil
}

// MarshalBinary returns the self-identifying record stored in metadata. The
// containing metadata transaction supplies durability and checksum; this body
// has fixed integer fields and only one length-prefixed string.
func (v Volume) MarshalBinary() ([]byte, error) {
	if err := v.Validate(); err != nil {
		return nil, err
	}
	if len(v.HashAlgorithm) > 255 {
		return nil, fmt.Errorf("%w: hash algorithm is too long", ErrInvalidFormat)
	}
	data := make([]byte, headerBytes+len(v.HashAlgorithm))
	copy(data[:magicBytes], Magic)
	offset := magicBytes
	binary.BigEndian.PutUint16(data[offset:], v.Version)
	offset += 2
	binary.BigEndian.PutUint16(data[offset:], v.CodecRegistry)
	offset += 2
	binary.BigEndian.PutUint64(data[offset:], v.ChunkSize)
	offset += 8
	binary.BigEndian.PutUint64(data[offset:], v.Features)
	offset += 8
	mode := uint16(0)
	if v.Chunking == "fastcdc" {
		mode = 1
	}
	binary.BigEndian.PutUint16(data[offset:], mode)
	offset += 2
	for _, size := range []uint64{v.ChunkMin, v.ChunkAvg, v.ChunkMax} {
		binary.BigEndian.PutUint64(data[offset:], size)
		offset += 8
	}
	binary.BigEndian.PutUint16(data[offset:], uint16(len(v.HashAlgorithm)))
	offset += 2
	copy(data[offset:], v.HashAlgorithm)
	return data, nil
}

// UnmarshalBinary validates magic, schema, hash name, and trailing bytes.
func (v *Volume) UnmarshalBinary(data []byte) error {
	if v == nil {
		return fmt.Errorf("%w: nil destination", ErrInvalidArgument)
	}
	if len(data) >= magicBytes+2 && string(data[:magicBytes]) == Magic {
		if version := binary.BigEndian.Uint16(data[magicBytes:]); version != CurrentVersion {
			return fmt.Errorf("%w: volume version %d (supported %d)", ErrUnsupported, version, CurrentVersion)
		}
	}
	if len(data) < headerBytes {
		return fmt.Errorf("%w: %d bytes", ErrInvalidFormat, len(data))
	}
	if string(data[:magicBytes]) != Magic {
		return fmt.Errorf("%w: bad magic", ErrInvalidFormat)
	}
	offset := magicBytes
	decoded := Volume{
		Version:       binary.BigEndian.Uint16(data[offset:]),
		CodecRegistry: binary.BigEndian.Uint16(data[offset+2:]),
		ChunkSize:     binary.BigEndian.Uint64(data[offset+4:]),
		Features:      binary.BigEndian.Uint64(data[offset+12:]),
	}
	offset += 20
	switch binary.BigEndian.Uint16(data[offset:]) {
	case 0:
		decoded.Chunking = "fixed"
	case 1:
		decoded.Chunking = "fastcdc"
	default:
		return fmt.Errorf("%w: unknown chunking ID", ErrUnsupported)
	}
	offset += 2
	decoded.ChunkMin = binary.BigEndian.Uint64(data[offset:])
	decoded.ChunkAvg = binary.BigEndian.Uint64(data[offset+8:])
	decoded.ChunkMax = binary.BigEndian.Uint64(data[offset+16:])
	offset += 24
	hashLength := int(binary.BigEndian.Uint16(data[offset:]))
	offset += 2
	if hashLength > len(data)-offset || len(data) != offset+hashLength {
		return fmt.Errorf("%w: hash length %d in %d-byte record", ErrInvalidFormat, hashLength, len(data))
	}
	decoded.HashAlgorithm = string(data[offset:])
	if err := decoded.Validate(); err != nil {
		return err
	}
	*v = decoded
	return nil
}

// Equal compares every persisted structural field.
func (v Volume) Equal(other Volume) bool {
	return v == other
}

// String is intended for diagnostics; the metadata record remains binary.
func (v Volume) String() string {
	return fmt.Sprintf("compactfs-v%d codec-registry-v%d window=%d chunking=%s min=%d avg=%d max=%d hash=%s features=0x%x",
		v.Version, v.CodecRegistry, v.ChunkSize, v.Chunking, v.ChunkMin, v.ChunkAvg, v.ChunkMax, v.HashAlgorithm, v.Features)
}
