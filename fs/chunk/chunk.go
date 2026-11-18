// Package chunk defines the immutable content-addressed units used by compactfs.
package chunk

import (
	"encoding/hex"
	"errors"

	"github.com/zeebo/xxh3"
)

const (
	// HashAlgorithm identifies content addressing in backend keys and diagnostics.
	HashAlgorithm = "xxh3-128"
	// HashSize is the byte length of an uncompressed chunk's content digest.
	HashSize = 16

	// StagedCodec identifies durable raw data awaiting background encoding.
	// These references require the matching local writeback cache to mount.
	StagedCodec = "compactfs-raw-v1"

	// DefaultSize is the default uncompressed chunk size. It is large enough to
	// amortize object-storage requests while keeping random reads bounded.
	DefaultSize = 4 * 1024 * 1024
)

// Ref identifies one compressed chunk in a file manifest.
type Ref struct {
	Hash        string `json:"hash"`
	RawSize     int64  `json:"raw_size"`
	StoredSize  int64  `json:"stored_size"`
	Codec       string `json:"codec"`
	ContentType string `json:"content_type,omitempty"`
	// DataVolumeID is an optional, stable distributed placement locator. It is
	// independent of the content hash and never names a physical Data server.
	// EncodedHash pins the exact stored representation without an index lookup.
	// Local and staged references leave both fields empty.
	DataVolumeID string `json:"data_volume_id,omitempty"`
	EncodedHash  string `json:"encoded_hash,omitempty"`
	// Manifest is a binary immutable list of content-defined child references.
	// It is non-empty only for CDCCodec; string keeps Ref comparable for CAS.
	Manifest string `json:"-"`
}

// ValidateLocation checks the optional distributed representation locator.
// A locator is all-or-nothing and only belongs to an immutable leaf; CDC
// parents carry independently located leaves in their manifest instead.
func ValidateLocation(ref Ref) error {
	if ref.DataVolumeID == "" && ref.EncodedHash == "" {
		return nil
	}
	if ValidateHash(ref.DataVolumeID) != nil || ValidateHash(ref.EncodedHash) != nil || ValidateHash(ref.Hash) != nil || ref.Codec == CDCCodec || ref.Codec == StagedCodec || ref.Manifest != "" {
		return errors.New("invalid distributed chunk locator")
	}
	if IsRawCodec(ref.Codec) && ref.EncodedHash != ref.Hash {
		return errors.New("raw chunk encoded hash differs from content hash")
	}
	return nil
}

// Hash returns the canonical 32-character XXH3-128 digest of raw chunk data.
// XXH3 is a non-cryptographic hash intended for fast content addressing.
func Hash(data []byte) string {
	digest := xxh3.Hash128(data).Bytes()
	return hex.EncodeToString(digest[:])
}

// ValidateHash checks the canonical content digest without constructing a key.
func ValidateHash(hash string) error {
	if len(hash) != HashSize*2 {
		return errors.New("chunk hash must be a 32-character lowercase XXH3-128 hex string")
	}
	for _, c := range hash {
		if !('0' <= c && c <= '9' || 'a' <= c && c <= 'f') {
			return errors.New("invalid XXH3-128 chunk hash: expected lowercase hex")
		}
	}
	return nil
}

// Key returns the sharded backend key for a content hash.
func Key(hash string) (string, error) {
	if err := ValidateHash(hash); err != nil {
		return "", err
	}
	return "chunks/" + HashAlgorithm + "/" + hash[:2] + "/" + hash[2:4] + "/" + hash, nil
}

// Splitter cuts data into fixed-size, non-overlapping spans. Fixed chunks make
// random FUSE writes predictable and allow direct chunk-index replacement.
type Splitter struct {
	Size int
}

// Spans returns byte ranges [Start, End) covering data.
func (s Splitter) Spans(dataLen int) ([]Span, error) {
	if s.Size <= 0 {
		return nil, errors.New("chunk size must be greater than zero")
	}
	if dataLen < 0 {
		return nil, errors.New("data length must not be negative")
	}
	if dataLen == 0 {
		return nil, nil
	}
	count := (dataLen + s.Size - 1) / s.Size
	spans := make([]Span, 0, count)
	for start := 0; start < dataLen; start += s.Size {
		end := start + s.Size
		if end > dataLen {
			end = dataLen
		}
		spans = append(spans, Span{Start: start, End: end})
	}
	return spans, nil
}

// Span is one byte range in a chunked payload.
type Span struct {
	Start int
	End   int
}

func (s Span) Len() int { return s.End - s.Start }
