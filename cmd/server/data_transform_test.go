package server

import (
	"bytes"
	"context"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

func TestLocalDataTransformMatchesTargetDescriptor(t *testing.T) {
	raw := bytes.Repeat([]byte("data-side transform "), 128)
	hash := chunk.Hash(raw)
	encoder, err := chunk.CPUCodec("gzip")
	if err != nil {
		t.Fatal(err)
	}
	var expected bytes.Buffer
	if _, err := encoder.Encode(context.Background(), raw, &expected); err != nil {
		t.Fatal(err)
	}
	target, err := clusterdata.NewScopedDescriptor("ns", hash, int64(len(raw)), "gzip", expected.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	source, err := clusterdata.NewRawDescriptor("ns", hash, int64(len(raw)))
	if err != nil {
		t.Fatal(err)
	}
	got, err := localDataTransform(context.Background(), source, target, raw)
	if err != nil || !bytes.Equal(got, expected.Bytes()) {
		t.Fatalf("transform err=%v bytes=%d want=%d", err, len(got), expected.Len())
	}
}
