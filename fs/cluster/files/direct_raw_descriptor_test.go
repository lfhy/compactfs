package files

import (
	"bytes"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

func TestBeginPrepareRequestUsesCanonicalRawDescriptor(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	file := publishCommitFile(t, f.client, "raw-descriptor")
	body := bytes.Repeat([]byte("raw descriptor identity "), 256)
	item, err := file.beginPrepareRequestAt(body, int64(f.client.ChunkSize()))
	if err != nil {
		t.Fatal(err)
	}
	want, err := clusterdata.NewRawDescriptor(f.client.info.NamespaceID, chunk.Hash(body), int64(len(body)))
	if err != nil {
		t.Fatal(err)
	}
	if item.Descriptor == nil || *item.Descriptor != want {
		t.Fatalf("descriptor=%+v want=%+v", item.Descriptor, want)
	}
	if item.Reference.Ref.Hash != chunk.Hash(body) || item.Reference.Ref.Codec != "raw" {
		t.Fatalf("reference=%+v", item.Reference.Ref)
	}
}

func TestDirectUploadDescriptorReusesRawIdentityOnlyWhenSafe(t *testing.T) {
	body := bytes.Repeat([]byte("fallback raw descriptor "), 256)
	leaf := chunk.Ref{Hash: chunk.Hash(body), RawSize: int64(len(body)), StoredSize: int64(len(body)), Codec: "raw"}
	want, err := clusterdata.NewRawDescriptor("namespace", leaf.Hash, leaf.RawSize)
	if err != nil {
		t.Fatal(err)
	}
	got, err := newDirectUploadDescriptor("namespace", true, leaf, body)
	if err != nil || got != want {
		t.Fatalf("raw-first descriptor=%+v want=%+v err=%v", got, want, err)
	}
	compressed := leaf
	compressed.Codec = "gzip"
	compressed.StoredSize = leaf.StoredSize - 1
	compressedBody := bytes.Repeat([]byte{0x2a}, int(compressed.StoredSize))
	got, err = newDirectUploadDescriptor("namespace", true, compressed, compressedBody)
	if err != nil {
		t.Fatal(err)
	}
	if got.Codec != "gzip" || got.EncodedHash != chunk.Hash(compressedBody) {
		t.Fatalf("compressed fallback descriptor=%+v", got)
	}
}
