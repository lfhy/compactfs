// Package chunk defines the immutable content-addressed units used by compactfs.
package chunk

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/cespare/xxhash/v2"
)

const (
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
}

// Hash returns the hexadecimal SHA-256 digest of uncompressed chunk data.
// It remains the compatibility default for callers that need stable hashes.
func Hash(data []byte) string {
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}

// FastHash returns four independent xxHash64 lanes encoded as a 256-bit,
// 64-character digest. It is intended for high-throughput content addressing;
// Hash remains available where a cryptographic digest is required.
func FastHash(data []byte) string {
	hashes := [4]*xxhash.Digest{
		xxhash.NewWithSeed(0x9e3779b185ebca87),
		xxhash.NewWithSeed(0xc2b2ae3d27d4eb4f),
		xxhash.NewWithSeed(0x165667b19e3779f9),
		xxhash.NewWithSeed(0x85ebca77c2b2ae63),
	}
	for _, hash := range hashes {
		_, _ = hash.Write(data)
	}
	return fmt.Sprintf("%016x%016x%016x%016x", hashes[0].Sum64(), hashes[1].Sum64(), hashes[2].Sum64(), hashes[3].Sum64())
}

// Key returns the sharded backend key for a content hash.
func Key(hash string) (string, error) {
	if len(hash) != sha256.Size*2 {
		return "", errors.New("chunk hash must be a 64-character hex string")
	}
	if _, err := hex.DecodeString(hash); err != nil {
		return "", fmt.Errorf("invalid chunk hash: %w", err)
	}
	return fmt.Sprintf("chunks/%s/%s/%s", hash[:2], hash[2:4], hash), nil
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
