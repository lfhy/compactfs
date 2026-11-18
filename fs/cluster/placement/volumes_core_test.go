package placement

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// Exercise the ordinary core -> chunk.Store -> placement adapter, rather than
// the direct client's separate encoding/publication protocol. In particular an
// encoded payload must never become a raw descriptor of those compressed bytes.
func TestDataVolumeCoreCompressedFixedAndCDCReopenDedup(t *testing.T) {
	for _, mode := range []string{chunk.Fixed, chunk.FastCDC} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			top := newTopology(t, 4)
			store := openVolumeStore(t, top, 4, 4)
			view, err := store.Scope("ordinary-core")
			if err != nil {
				t.Fatal(err)
			}
			metadataPath := filepath.Join(t.TempDir(), "meta.db")
			var filesystem *core.FileSystem
			openCore := func() {
				t.Helper()
				encoder, err := chunk.CPUCodec("gzip")
				if err != nil {
					t.Fatal(err)
				}
				chunks := &chunk.Store{Backend: view, Codec: encoder}
				if mode == chunk.FastCDC {
					chunks.Chunking = chunk.ChunkingOptions{Mode: mode, MinSize: 4 << 10, AvgSize: 8 << 10, MaxSize: 16 << 10}
				}
				filesystem, err = core.New(core.Config{
					Metadata: &meta.Options{Path: metadataPath, Engine: meta.EngineBolt},
					Chunks:   chunks, ChunkSize: 64 << 10, Chunking: chunks.Chunking,
					Read: &core.ReadConfig{Workers: 1}, Workers: 2, WriteQueue: 4,
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			openCore()
			t.Cleanup(func() { _ = filesystem.Close() })
			payload := make([]byte, 128<<10)
			for i := range payload {
				payload[i] = byte(i / 1024 % 251)
			}
			var original []chunk.Ref
			var firstInode uint64
			for _, name := range []string{"first", "duplicate"} {
				file, err := filesystem.CreateFile(ctx, 1, name, 0)
				if err != nil {
					t.Fatal(err)
				}
				if n, err := file.WriteAt(ctx, payload, 0); err != nil || n != len(payload) {
					t.Fatalf("write=%d %v", n, err)
				}
				if err := file.Sync(ctx, true); err != nil {
					t.Fatal(err)
				}
				entry, err := filesystem.Namespace().GetDataEntry(file.Inode())
				if err != nil {
					t.Fatal(err)
				}
				var refs []chunk.Ref
				for _, parent := range entry.Chunks {
					if mode == chunk.FastCDC && parent.Codec != chunk.CDCCodec {
						t.Fatalf("CDC window lost its manifest: %+v", parent)
					}
					leaves, err := chunk.LeafRefs(parent)
					if err != nil {
						t.Fatal(err)
					}
					for _, leaf := range leaves {
						if leaf.Codec != "gzip" || leaf.DataVolumeID == "" || leaf.EncodedHash == "" || leaf.StoredSize >= leaf.RawSize {
							t.Fatalf("compressed leaf lost original identity/locator: %+v", leaf)
						}
						r, err := view.ResolveReference(ctx, leaf)
						if err != nil || r.Reference() != leaf {
							t.Fatalf("precise RAM route=%+v %v", r, err)
						}
						refs = append(refs, leaf)
					}
				}
				if len(refs) < 2 || mode == chunk.FastCDC && len(refs) <= 2 {
					t.Fatalf("insufficient real chunk boundaries: %d", len(refs))
				}
				if original == nil {
					original, firstInode = refs, file.Inode()
				} else {
					if len(original) != len(refs) {
						t.Fatal("dedup changed chunk boundaries")
					}
					for i := range refs {
						if refs[i] != original[i] {
							t.Fatalf("duplicate has another canonical locator: %+v != %+v", refs[i], original[i])
						}
					}
				}
				if err := file.Close(ctx); err != nil {
					t.Fatal(err)
				}
			}
			// Inspect actual Local Data entities, so logical dedup cannot hide
			// extra on-disk replicas produced by a different code path.
			unique := make(map[string]bool)
			for _, ref := range original {
				unique[ref.Hash] = true
			}
			records := 0
			if err := store.WalkRecords(ctx, func(_ string, r Record) error {
				records++
				if !unique[r.Descriptor.RawHash] || r.Descriptor.NamespaceID != "ordinary-core" {
					t.Fatalf("unexpected canonical content: %+v", r)
				}
				copies := 0
				for _, node := range top.nodes {
					if _, err := node.b.Stat(ctx, clusterdata.ObjectKey(r.Descriptor)); err == nil {
						copies++
					}
				}
				if copies != Replicas {
					t.Fatalf("dedup physical copies=%d, want %d", copies, Replicas)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if records != len(unique) {
				t.Fatalf("canonical records=%d, unique leaves=%d", records, len(unique))
			}
			if err := filesystem.Close(); err != nil {
				t.Fatal(err)
			}
			openCore()
			file, err := filesystem.OpenData(ctx, firstInode)
			if err != nil {
				t.Fatal(err)
			}
			got := make([]byte, len(payload))
			if n, err := file.ReadAt(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, payload) {
				t.Fatalf("cold core read after metadata reopen=%d %v equal=%v", n, err, bytes.Equal(got, payload))
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}
