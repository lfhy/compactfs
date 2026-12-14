package server

import (
	"bytes"
	"context"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

// localDataTransform is deliberately CPU-only. It is an optional Data-side
// optimization for deterministic built-in codecs; a Meta-selected FPGA or
// non-default level that produces different bytes is rejected by the Data
// descriptor check and transparently uses the existing PUT path.
func localDataTransform(ctx context.Context, source, target clusterdata.Descriptor, raw []byte) ([]byte, error) {
	if source.Codec != "raw" || source.RawHash != target.RawHash || source.RawSize != target.RawSize {
		return nil, clusterdata.ErrConflict
	}
	encoder, err := chunk.CPUCodec(target.Codec)
	if err != nil {
		return nil, backend.ErrNotSupported
	}
	var encoded bytes.Buffer
	if _, err := encoder.Encode(ctx, raw, &encoded); err != nil {
		return nil, err
	}
	return encoded.Bytes(), nil
}
