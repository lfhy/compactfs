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
