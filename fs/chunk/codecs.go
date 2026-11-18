package chunk

import (
	"errors"
	"sort"
	"strings"
)

// ErrUnknownCodec means a chunk ref selects an encoding that is not part of
// this reader's codec registry. Data is never decoded with the current encoder
// as a guess.
var ErrUnknownCodec = errors.New("unknown chunk codec")

// CodecInfo describes one codec name accepted by the frozen chunk format.
// FPGA names identify the producer but canonicalize to the same wire format as
// their CPU counterpart.
type CodecInfo struct {
	Name      string
	Canonical string
	Frame     string
}

var codecRegistry = []CodecInfo{
	{Name: CDCCodec, Canonical: CDCCodec, Frame: "inline CDC child manifest v2 with optional placement locators"},
	{Name: "raw", Canonical: "raw", Frame: "raw bytes"},
	{Name: "gzip", Canonical: "gzip", Frame: "RFC 1952 gzip"},
	{Name: "fpga-gzip", Canonical: "gzip", Frame: "RFC 1952 gzip"},
	{Name: "lz4", Canonical: "lz4", Frame: "LZ4 frame"},
	{Name: "fpga-lz4", Canonical: "lz4", Frame: "LZ4 frame"},
	{Name: "zstd", Canonical: "zstd", Frame: "Zstandard frame"},
	{Name: "fpga-zstd", Canonical: "zstd", Frame: "Zstandard frame"},
	{Name: "minlz", Canonical: "minlz", Frame: "MinLZ stream"},
	{Name: "fpga-minlz", Canonical: "minlz", Frame: "MinLZ stream"},
	{Name: "fpga-raw", Canonical: "raw", Frame: "raw bytes"},
}

// LookupCodec returns the stable registry entry for a stored ref name.
func LookupCodec(name string) (CodecInfo, bool) {
	name = strings.ToLower(strings.TrimSpace(name))
	for _, codec := range codecRegistry {
		if codec.Name == name {
			return codec, true
		}
	}
	return CodecInfo{}, false
}

// CanonicalCodec maps hardware producer names to their actual wire format.
func CanonicalCodec(name string) (string, bool) {
	codec, ok := LookupCodec(name)
	if !ok {
		return "", false
	}
	return codec.Canonical, true
}

// CodecRegistry returns a copy ordered by stored name for CLI and diagnostics.
func CodecRegistry() []CodecInfo {
	result := append([]CodecInfo(nil), codecRegistry...)
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result
}

// IsRawCodec reports whether a ref can use direct range reads and needs no
// decoder. Producer aliases such as fpga-raw have the same representation.
func IsRawCodec(name string) bool {
	canonical, ok := CanonicalCodec(name)
	return ok && canonical == "raw"
}
