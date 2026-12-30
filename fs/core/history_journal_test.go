package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

// 本地确认要求日志和原始块持久，不得等待后端编码。用独立的受控时钟区分阻塞和真实磁盘耗时，
// 两个 50 毫秒窗口分别计时。后端必须确实进入编码器，不能靠复用过期上下文或其他错误通过。
func TestJournalPreservesLocalAndBackendSyncBoundaries(t *testing.T) {
	for _, backendSync := range []bool{false, true} {
		t.Run(fmt.Sprint(backendSync), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				gate := make(chan struct{})
				algorithm := &gatedCodec{Codec: codec.Raw{}, gate: gate, entered: make(chan struct{}, 1)}
				f := newHistoryFixture(t, true, option.WithHistory(option.HistoryConfig{Mode: "journal"}), option.WithSyncBackend(backendSync), option.WithChunks(&chunk.Store{Backend: backend.NewMemory(), Codec: algorithm}))
				release := sync.OnceFunc(func() { close(gate) })
				defer release()
				ctx := t.Context()
				file, err := f.CreateFile(ctx, 1, "sync", 0)
				if err != nil {
					t.Fatal(err)
				}
				want := []byte("journal write must stay asynchronous")
				if _, err = file.WriteAt(ctx, want, 0); err != nil {
					t.Fatal(err)
				}
				if !backendSync {
					local, stop := context.WithTimeout(ctx, 50*time.Millisecond)
					err = file.Sync(local, false)
					stop()
					if err != nil {
						t.Fatalf("local sync waited for compression: %v", err)
					}
				}
				backendCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				done := make(chan error, 1)
				go func() {
					if backendSync {
						done <- file.Sync(backendCtx, false)
					} else {
						done <- f.Sync(backendCtx)
					}
				}()
				// 先核实压缩器真的收到了这次工作。计时窗口不能把排队和唤醒的时间算作阻塞。
				select {
				case <-algorithm.entered:
				case err := <-done:
					t.Fatalf("backend completed before encoder started: %v", err)
				case <-time.After(10 * time.Second):
					t.Fatal("encoder did not receive work")
				}
				select {
				case err := <-done:
					t.Fatalf("backend completed with blocked encoder: %v", err)
				case <-time.After(50 * time.Millisecond):
				}
				cancel()
				select {
				case err := <-done:
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("cancel backend sync: %v", err)
					}
				case <-time.After(10 * time.Second):
					t.Fatal("sync ignored cancellation")
				}
				// 解除阻塞后必须能排空写入并正确回读，不能把永久失败误认为等待后端。
				release()
				completed, stop := context.WithTimeout(ctx, 10*time.Second)
				defer stop()
				if err = f.Sync(completed); err != nil {
					t.Fatalf("backend sync after release: %v", err)
				}
				got := make([]byte, len(want))
				if n, e := file.ReadAt(completed, got, 0); e != nil || n != len(want) || !bytes.Equal(got, want) {
					t.Fatalf("after release: n=%d err=%v", n, e)
				}
				if err = file.Close(completed); err != nil {
					t.Fatal(err)
				}
			})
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
		t.Run(fmt.Sprint(cdc), func(t *testing.T) {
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
					data := bytes.Repeat([]byte{byte(i + 1)}, 173)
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
