package backup

import (
	"context"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestCheckpointRejectsMissingOrForeignDataVolumeLocator(t *testing.T) {
	for _, mode := range []string{"missing", "different volume"} {
		t.Run(mode, func(t *testing.T) {
			f := newBackupFixture(t)
			ctx := context.Background()
			_, err := f.storage.Namespace().Modify(ctx, f.file.Inode(), func(entry *meta.Entry) error {
				if mode == "missing" {
					entry.Chunks[0].DataVolumeID, entry.Chunks[0].EncodedHash = "", ""
				} else {
					entry.Chunks[0].DataVolumeID = chunk.Hash([]byte("a different logical data volume"))
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err = f.store.Create(ctx, f.source); err == nil {
				t.Fatal("checkpoint published a reference outside its canonical data volume")
			}
			if infos, err := f.store.List(ctx); err != nil || len(infos) != 0 {
				t.Fatalf("rejected checkpoint became discoverable: %d/%v", len(infos), err)
			}
		})
	}
}

func TestManifestRejectsConflictingDataVolumeMembership(t *testing.T) {
	f := newBackupFixture(t)
	ctx := context.Background()
	info, err := f.store.Create(ctx, f.source)
	if err != nil {
		t.Fatal(err)
	}
	if len(info.Manifest.Objects) < 2 {
		t.Fatal("fixture needs two independently addressed objects")
	}
	for _, mode := range []string{"missing locator", "duplicate node", "conflicting membership"} {
		t.Run(mode, func(t *testing.T) {
			roots := append([]ObjectRoot(nil), info.Manifest.Objects...)
			roots[1].Record.Replicas = append([]clusterstore.Replica(nil), roots[1].Record.Replicas...)
			switch mode {
			case "missing locator":
				roots[1].Record.DataVolumeID = ""
			case "duplicate node":
				roots[1].Record.Replicas[1] = roots[1].Record.Replicas[0]
			case "conflicting membership":
				roots[1].Record.DataVolumeID = roots[0].Record.DataVolumeID
				roots[1].Record.Replicas[0].NodeID = "foreign-replica"
			}
			broken := rewriteManifest(t, f, info, roots)
			if _, err := f.store.Load(ctx, broken.Key); err == nil {
				t.Fatal("invalid data-volume membership accepted")
			}
		})
	}
}
