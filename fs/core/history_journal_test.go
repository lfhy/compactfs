package core

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"github.com/minio/minlz"
)

func TestJournalPreservesLocalAndBackendSyncBoundaries(t *testing.T) {
	for _, backendSync := range []bool{false, true} {
		t.Run(fmt.Sprint(backendSync), func(t *testing.T) {
			gate := make(chan struct{})
			algorithm := &gatedCodec{Codec: codec.Raw{}, gate: gate, entered: make(chan struct{}, 1)}
			f := newHistoryFixture(t, true, option.WithHistory(option.HistoryConfig{Mode: "journal"}), option.WithSyncBackend(backendSync), option.WithChunks(&chunk.Store{Backend: backend.NewMemory(), Codec: algorithm}))
			defer close(gate) // release before fixture cleanup drains backend
			ctx := context.Background()
			file, err := f.CreateFile(ctx, 1, "sync", 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := file.WriteAt(ctx, []byte("journal write must stay asynchronous"), 0); err != nil {
				t.Fatal(err)
			}
			deadline, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
			defer cancel()
			err = file.Sync(deadline, false)
			if backendSync && err == nil {
				t.Fatal("weakened required backend boundary")
			}
			if !backendSync && err != nil {
				t.Fatalf("local sync waited for compression: %v", err)
			}
			if !backendSync {
				if err := f.Sync(deadline); err == nil {
					t.Fatal("backend sync acknowledged blocked encoder")
				}
			}
		})
	}
}

func TestJournalHistoryKeepsEveryIntermediateImageAcrossCheckpoints(t *testing.T) {
	ctx := context.Background()
	f := newHistoryFixture(t, true, option.WithHistory(option.HistoryConfig{Mode: "journal", JournalBytes: 8192, MaxVersions: 512}))
	file, err := f.CreateFile(ctx, 1, "journal", 0)
	if err != nil {
		t.Fatal(err)
	}
	var images [][]byte
	var image []byte
	for i := 0; i < 64; i++ {
		images = append(images, append([]byte(nil), image...))
		data := bytes.Repeat([]byte{byte(i + 1)}, 173)
		offset := (i * 113) % 2400
		for len(image) < offset+len(data) {
			image = append(image, 0)
		}
		copy(image[offset:], data)
		if _, err := file.WriteAt(ctx, data, int64(offset)); err != nil {
			t.Fatal(i, err)
		}
	}
	if err := file.CloseLocal(ctx); err != nil {
		t.Fatal(err)
	}
	versions, err := f.HistoryVersions(ctx, meta.HistoryQuery{Inode: file.Inode(), Limit: 100})
	if err != nil || len(versions) != len(images) {
		t.Fatalf("versions=%d, %v", len(versions), err)
	}
	for i, v := range versions {
		restored, err := f.RestoreVersion(ctx, v.ID, 1, fmt.Sprintf("restored-%d", i), false)
		if err != nil {
			t.Fatal(i, err)
		}
		readHistoryFile(t, f, restored.Inode, images[i])
	}
	readHistoryFile(t, f, file.Inode(), image)
	if _, active, err := f.namespace.Store().ActiveHistoryJournal(ctx); err != nil || active {
		t.Fatal(active, err)
	}
}

func TestJournalHistoryOrdersDiscardTruncateRenameAndUnlink(t *testing.T) {
	ctx := context.Background()
	f := newHistoryFixture(t, true, option.WithHistory(option.HistoryConfig{Mode: "journal"}))
	file, err := f.CreateFile(ctx, 1, "journal", 0)
	if err != nil {
		t.Fatal(err)
	}
	original := bytes.Repeat([]byte("12345678"), 512)
	if _, err := file.WriteAt(ctx, original, 0); err != nil {
		t.Fatal(err)
	}
	if err := file.Discard(ctx, 500, 1800); err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(ctx, []byte("changed"), 100); err != nil {
		t.Fatal(err)
	}
	if err := file.Truncate(ctx, 600); err != nil {
		t.Fatal(err)
	}
	if err := file.CloseLocal(ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.Rename(ctx, file.Inode(), 1, "moved"); err != nil {
		t.Fatal(err)
	}
	if err := f.Remove(ctx, file.Inode()); err != nil {
		t.Fatal(err)
	}
	versions, err := f.HistoryVersions(ctx, meta.HistoryQuery{Inode: file.Inode()})
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range versions {
		if v.Operation != "discard" {
			continue
		}
		restored, err := f.RestoreVersion(ctx, v.ID, 1, "restored", false)
		if err != nil {
			t.Fatal(err)
		}
		readHistoryFile(t, f, restored.Inode, original)
		return
	}
	t.Fatal("discard version missing")
}

func TestJournalCompressionKeepsUncompressedBudgetBounded(t *testing.T) {
	ctx := context.Background()
	for _, coding := range []string{"raw", "minlz"} {
		t.Run(coding, func(t *testing.T) {
			f := newHistoryFixture(t, true, option.WithHistory(option.HistoryConfig{Mode: "journal", JournalCodec: coding, JournalBytes: 8192, MaxVersions: 100}))
			file, err := f.CreateFile(ctx, 1, "budget", 0)
			if err != nil {
				t.Fatal(err)
			}
			data := bytes.Repeat([]byte("x"), 1024)
			for i := 0; i < 64; i++ {
				if _, err := file.WriteAt(ctx, data, int64(i*len(data))); err != nil {
					t.Fatal(err)
				}
			}
			stats := f.StatsSnapshot().History
			if stats == nil || stats.Checkpoints < 8 || stats.JournalLogicalBytes > stats.JournalLimit {
				t.Fatalf("unbounded uncompressed journal: %+v", stats)
			}
			if coding == "minlz" && stats.JournalBytes >= stats.JournalLogicalBytes {
				t.Fatalf("journal did not shrink: %+v", stats)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			versions, err := f.HistoryVersions(ctx, meta.HistoryQuery{Inode: file.Inode(), Limit: 100})
			if err != nil || len(versions) != 64 {
				t.Fatalf("history=%d, %v", len(versions), err)
			}
		})
	}
}

func TestJournalAppendEpochReusesUnalignedWindows(t *testing.T) {
	ctx := context.Background()
	for _, cdc := range []bool{false, true} {
		for _, writeSize := range []int{173, 513} {
			t.Run(fmt.Sprintf("cdc=%t/size=%d", cdc, writeSize), func(t *testing.T) {
				var plainPuts int64
				for _, history := range []bool{false, true} {
					options := []option.Option{option.WithHistory(option.HistoryConfig{Mode: "journal", MaxVersions: 100})}
					if !history {
						options = append(options, option.WithoutHistory())
					}
					if cdc {
						options = append(options, option.WithChunking(chunk.ChunkingOptions{Mode: chunk.FastCDC, MinSize: 128, AvgSize: 256, MaxSize: 512}))
					}
					f := newHistoryFixture(t, true, options...)
					file, err := f.CreateFile(ctx, 1, "append", 0)
					if err != nil {
						t.Fatal(err)
					}
					var image []byte
					var images [][]byte
					for i := 0; i < 36; i++ {
						images = append(images, bytes.Clone(image))
						data := bytes.Repeat([]byte{byte(i + 1)}, writeSize)
						if _, err := file.WriteAt(ctx, data, int64(len(image))); err != nil {
							t.Fatal(err)
						}
						image = append(image, data...)
						// Most epochs start/end inside a window, rather than at its
						// boundary. Packing by epoch would encode shifted copies.
						if i%3 == 2 {
							if err := file.Sync(ctx, true); err != nil {
								t.Fatal(err)
							}
						}
					}
					if err := file.Close(ctx); err != nil {
						t.Fatal(err)
					}
					puts := f.chunks.Metrics().PutOps
					if !history {
						plainPuts = puts
						continue
					}
					if puts != plainPuts {
						t.Fatalf("history repacked existing data: puts=%d, plain=%d", puts, plainPuts)
					}
					versions, err := f.HistoryVersions(ctx, meta.HistoryQuery{Inode: file.Inode(), Limit: 100})
					if err != nil || len(versions) != len(images) {
						t.Fatalf("versions=%d, %v", len(versions), err)
					}
					for i, v := range versions {
						restored, err := f.RestoreVersion(ctx, v.ID, 1, fmt.Sprintf("prefix-%d", i), false)
						if err != nil {
							t.Fatal(i, err)
						}
						readHistoryFile(t, f, restored.Inode, images[i])
					}
				}
			})
		}
	}
}

func TestJournalAppendAcceptsAnotherValidMinLZEncoding(t *testing.T) {
	ctx := context.Background()
	f := newHistoryFixture(t, true, option.WithHistory(option.HistoryConfig{Mode: "journal"}), option.WithChunkSize(8192))
	file, err := f.CreateFile(ctx, 1, "alternative", 0)
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("older encoder chooses different matches in this payload.\n"), 80)
	image := append(bytes.Clone(payload), '!')
	if _, err := file.WriteAt(ctx, image, 0); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	encoded, err := minlz.Encode(nil, payload, minlz.LevelSmallest)
	if err != nil {
		t.Fatal(err)
	}
	fast := minlz.TryEncode(nil, payload, minlz.LevelSuperFast)
	if bytes.Equal(encoded, fast) {
		t.Fatal("fixture needs a different valid compressed representation")
	}
	base, err := f.historyImage(ctx, file.Inode(), "checkpoint", "", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	base.ID, base.Time = 1, time.Now().UTC()
	base.Entry.Size, base.Entry.Chunks = 0, nil
	data, err := base.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	j := f.history.journal
	if err := f.namespace.Store().BeginHistoryJournal(ctx, j.log.ID()); err != nil {
		t.Fatal(err)
	}
	appendFrame := func(data []byte) {
		t.Helper()
		if err := j.log.Reserve(int64(len(data))); err != nil {
			t.Fatal(err)
		}
		if err := j.log.Append(data); err != nil {
			t.Fatal(err)
		}
	}
	appendFrame(append([]byte{1}, data...))
	for i, part := range [][]byte{encoded, {'!'}} {
		header := make([]byte, journalWriteHeader)
		header[0] = 3
		offset, length := int64(0), len(payload)
		if i == 1 {
			header[0], offset, length = 2, int64(len(payload)), 1
		}
		for n, value := range []uint64{file.Inode(), uint64(offset), uint64(offset), uint64(base.Entry.ModTime.UnixNano()), uint64(base.Entry.ModTime.UnixNano()), uint64(base.Time.UnixNano())} {
			binary.LittleEndian.PutUint64(header[1+8*n:], value)
		}
		binary.LittleEndian.PutUint32(header[49:], uint32(length))
		appendFrame(append(header, part...))
	}
	puts := f.chunks.Metrics().PutOps
	if err := f.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if f.chunks.Metrics().PutOps != puts {
		t.Fatal("valid alternate encoding was repacked instead of verified")
	}
	versions, err := f.HistoryVersions(ctx, meta.HistoryQuery{Inode: file.Inode()})
	if err != nil || len(versions) != 3 {
		t.Fatalf("versions=%d, %v", len(versions), err)
	}
	restored, err := f.RestoreVersion(ctx, versions[2].ID, 1, "restored-alternative", false)
	if err != nil {
		t.Fatal(err)
	}
	readHistoryFile(t, f, restored.Inode, payload)
}
