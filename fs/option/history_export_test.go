package option_test

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

func TestHistoryAcrossExportsAndBackupWithoutOriginalCache(t *testing.T) {
	for _, mode := range []string{"backend", "journal"} {
		for _, engine := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
			for _, kind := range []string{"afero", "fuse", "blk"} {
				t.Run(mode+"/"+engine+"/"+kind, func(t *testing.T) {
					ctx := context.Background()
					root := t.TempDir()
					objects := backend.NewMemory()
					gzip, err := codec.NewGzip(1)
					if err != nil {
						t.Fatal(err)
					}
					shared := []option.Option{option.WithChunkSize(testWindow), option.WithRead(option.ReadConfig{}), option.WithHistory(option.HistoryConfig{Mode: mode}), option.WithChunking(chunk.ChunkingOptions{Mode: chunk.FastCDC, MinSize: 1024, AvgSize: 4096, MaxSize: 16384}), option.WithMetadata(meta.Options{Path: filepath.Join(root, "metadata"), Engine: engine, CacheBytes: 8 << 20}), option.WithMetadataBackup(option.MetadataBackupConfig{Interval: time.Hour})}
					storage, closeStorage := openStorage(t, filepath.Join(root, "metadata"), objects, gzip, true, shared)
					write, _, closeExport := openExport(t, kind, storage, true)
					first := bytes.Repeat([]byte("first version "), 1000)
					second := bytes.Repeat([]byte("later version "), 1000)
					if err := write(first); err != nil {
						t.Fatal(err)
					}
					if err := write(second); err != nil {
						t.Fatal(err)
					}
					p := "/payload"
					if kind == "blk" {
						p = "/.blk/disk"
					}
					versions, err := storage.HistoryVersions(ctx, meta.HistoryQuery{Path: p})
					if err != nil {
						t.Fatal(err)
					}
					var saved meta.HistoryVersion
					writes := 0
					for _, v := range versions {
						if v.Operation == "write" {
							writes++
							saved = v
						}
					}
					if writes != 2 {
						t.Fatal("writes missing", versions)
					}
					closeExport()
					if err := storage.Remove(ctx, saved.Entry.Inode); err != nil {
						t.Fatal(err)
					}
					volume := storage.Namespace().VolumeID()
					closeStorage()
					backups, err := (meta.BackupStore{Backend: objects, VolumeID: volume}).List(ctx)
					if err != nil || len(backups) == 0 {
						t.Fatal(backups, err)
					}
					target := filepath.Join(root, "recovered")
					targetKind := meta.EnginePebble
					switch engine {
					case meta.EnginePebble:
						targetKind = meta.EngineNative
					case meta.EngineNative:
						targetKind = meta.EngineBolt
					}
					if _, err := meta.RestoreBackup(ctx, objects, backups[0], meta.Options{Path: target, Engine: targetKind, CacheBytes: 8 << 20}); err != nil {
						t.Fatal(err)
					}
					reopen := append(append([]option.Option(nil), shared...), option.WithMetadata(meta.Options{Path: target, CacheBytes: 8 << 20}), option.WithoutMetadataBackup(), option.WithHistory(option.HistoryConfig{Mode: "backend"}))
					recovered, closeRecovered := openStorage(t, target, objects, gzip, false, reopen)
					e, err := recovered.RestoreVersion(ctx, saved.ID, saved.Entry.Parent, saved.Entry.Name, false)
					if err != nil {
						t.Fatal(err)
					}
					if e.Inode == saved.Entry.Inode {
						t.Fatal("old inode reused")
					}
					_, read, closeRead := openExport(t, kind, recovered, false)
					got, err := read(len(first))
					if err != nil || !bytes.Equal(got, first) {
						t.Fatalf("restore %s: %v", p, err)
					}
					closeRead()
					closeRecovered()
				})
			}
		}
	}
}
