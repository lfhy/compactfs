package core

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

func TestWriteRangeRejectsOverflowBeforePending(t *testing.T) {
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(engine, func(t *testing.T) {
			ctx := context.Background()
			f, _ := openAttributesMetadataFS(t, meta.Options{Engine: engine, Path: filepath.Join(t.TempDir(), "metadata"), CacheBytes: 8 << 20}, backend.NewMemory(), "")
			file, err := f.CreateFile(ctx, 1, "file", 0)
			if err != nil {
				t.Fatal(err)
			}
			n, err := file.WriteAt(ctx, []byte("x"), math.MaxInt64-1)
			if n != 0 || !errors.Is(err, syscall.EFBIG) {
				t.Fatalf("huge write acknowledged: n=%d err=%v; want 0/EFBIG", n, err)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestWriteRangeRejectionKeepsFileRetryableAfterReopen(t *testing.T) {
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		for _, staged := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/staging=%t", engine, staged), func(t *testing.T) {
				ctx := context.Background()
				root := t.TempDir()
				options := meta.Options{Engine: engine, Path: filepath.Join(root, "metadata"), CacheBytes: 8 << 20}
				rawRoot := ""
				if staged {
					rawRoot = filepath.Join(root, "raw")
				}
				objects := backend.NewMemory()
				f, closeFS := openAttributesMetadataFS(t, options, objects, rawRoot)
				if err := f.quota.SetLimit(16); err != nil {
					t.Fatal(err)
				}
				file, err := f.CreateFile(ctx, 1, "file", 0)
				if err != nil {
					t.Fatal(err)
				}
				inode := file.Inode()
				before, err := f.namespace.Get(inode)
				if err != nil {
					t.Fatal(err)
				}
				cases := []struct {
					off  int64
					data []byte
					want error
				}{
					{-1, []byte("x"), syscall.EINVAL},
					{math.MaxInt64, []byte("x"), syscall.EFBIG},
					{math.MaxInt64 - 1, []byte("x"), syscall.EFBIG},
					{math.MaxInt64 - 65536, make([]byte, 65536), syscall.EFBIG},
					{f.maxFileSize(), []byte("x"), syscall.EFBIG},
					{f.maxFileSize() - 1, []byte("xx"), syscall.EFBIG},
				}
				reject := func() {
					t.Helper()
					for _, input := range cases {
						if n, err := file.WriteAt(ctx, input.data, input.off); n != 0 || !errors.Is(err, input.want) {
							t.Fatalf("rejected off=%d len=%d: n=%d err=%v want=%v", input.off, len(input.data), n, err, input.want)
						}
					}
				}
				reject()
				// A quota that could not admit the enormous target must not mask
				// range validation or be grown before the request is rejected.
				if got := f.quota.UsageBytes(); got != 0 {
					t.Fatalf("invalid write charged quota: %d", got)
				}
				after, err := f.namespace.Get(inode)
				if err != nil || !reflect.DeepEqual(after, before) {
					t.Fatalf("invalid write changed namespace: %+v err=%v", after, err)
				}
				h := file.h
				h.mu.Lock()
				dirty := h.entryLoaded || len(h.pending) != 0 || len(h.active) != 0 || len(h.jobs) != 0 || h.firstErr != nil
				h.mu.Unlock()
				if dirty || retainedWriteStates(f) != 0 || f.stagedBuffers.Load() != 0 {
					t.Fatal("invalid write retained mutable state")
				}
				if f.staging != nil && f.staging.Stats().PutBytes != 0 {
					t.Fatal("invalid write reached raw cache")
				}
				if n, err := file.WriteAt(ctx, nil, math.MaxInt64); n != 0 || err != nil {
					t.Fatalf("empty write: n=%d err=%v", n, err)
				}
				if _, err := file.WriteAt(ctx, []byte("safe"), 0); err != nil {
					t.Fatal(err)
				}
				// Invalid input must not flush or poison an existing valid tail.
				reject()
				if got := f.quota.UsageBytes(); got != 4 {
					t.Fatalf("rejection changed existing quota: %d", got)
				}
				if attr, err := file.Stat(ctx); err != nil || attr.Size != 4 {
					t.Fatalf("retry attrs: %+v %v", attr, err)
				}
				if err := file.Sync(ctx, true); err != nil {
					t.Fatal(err)
				}
				if err := file.Close(ctx); err != nil {
					t.Fatal(err)
				}
				if err := closeFS(); err != nil {
					t.Fatal(err)
				}
				f, _ = openAttributesMetadataFS(t, options, objects, rawRoot)
				reopened, err := f.OpenFile(ctx, 1, "file")
				if err != nil {
					t.Fatal(err)
				}
				got := make([]byte, 4)
				if n, err := reopened.ReadAt(ctx, got, 0); n != 4 || err != nil || string(got) != "safe" {
					t.Fatalf("reopen: n=%d err=%v data=%q", n, err, got)
				}
				if err := reopened.Close(ctx); err != nil {
					t.Fatal(err)
				}
				if err := f.Remove(ctx, inode); err != nil {
					t.Fatalf("remove after rejected write: %v", err)
				}
				if got := f.quota.UsageBytes(); got != 0 {
					t.Fatalf("quota after remove: %d", got)
				}
			})
		}
	}
}

func TestWriteRangeRejectsBeforeHistoryAndJournal(t *testing.T) {
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		for _, mode := range []string{"backend", "journal"} {
			t.Run(engine+"/"+mode, func(t *testing.T) {
				ctx := context.Background()
				f := newHistoryFixture(t, mode == "journal", option.WithHistory(option.HistoryConfig{Mode: mode}), option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: engine, CacheBytes: 8 << 20}))
				file, err := f.CreateFile(ctx, 1, "file", 0)
				if err != nil {
					t.Fatal(err)
				}
				versions, err := f.HistoryVersions(ctx, meta.HistoryQuery{Inode: file.Inode(), Limit: 100})
				if err != nil {
					t.Fatal(err)
				}
				var journalBytes int64
				if mode == "journal" {
					journalBytes = f.history.journal.log.Bytes()
				}
				if n, err := file.WriteAt(ctx, []byte("x"), math.MaxInt64-1); n != 0 || !errors.Is(err, syscall.EFBIG) {
					t.Fatalf("write: n=%d err=%v", n, err)
				}
				invalid := f.maxFileSize() + 1
				ref, err := f.chunks.Put(ctx, []byte("reference"))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := file.CommitExternal(ctx, "unused-version", invalid, []ExternalChunk{{Index: 0, Ref: ref}}); !errors.Is(err, syscall.EFBIG) {
					t.Fatalf("external rejection before history: %v", err)
				}
				if _, err := file.SetAttr(ctx, AttrUpdate{Size: &invalid}); !errors.Is(err, syscall.EFBIG) {
					t.Fatalf("setattr rejection before history: %v", err)
				}
				next, err := f.HistoryVersions(ctx, meta.HistoryQuery{Inode: file.Inode(), Limit: 100})
				if err != nil || len(next) != len(versions) {
					t.Fatalf("invalid write recorded history: versions=%d want=%d err=%v", len(next), len(versions), err)
				}
				if _, active, err := f.namespace.Store().ActiveHistoryJournal(ctx); err != nil || active {
					t.Fatalf("invalid write started epoch: active=%t err=%v", active, err)
				}
				if mode == "journal" {
					j := f.history.journal
					j.mu.Lock()
					dirty := len(j.files) != 0 || j.writes != 0 || j.failed
					j.mu.Unlock()
					if dirty || j.log.Bytes() != journalBytes {
						t.Fatal("invalid write changed journal")
					}
				}
				if f.quota.UsageBytes() != 0 || retainedWriteStates(f) != 0 || f.stagedBuffers.Load() != 0 {
					t.Fatal("invalid history write accepted quota or raw state")
				}
				if _, err := file.WriteAt(ctx, []byte("ok"), 0); err != nil {
					t.Fatal(err)
				}
				if err := file.Close(ctx); err != nil {
					t.Fatal(err)
				}
				readHistoryFile(t, f, file.Inode(), []byte("ok"))
			})
		}
	}
}

func TestWriteRangeArithmetic(t *testing.T) {
	for _, size := range []int{1, 4096, 1 << 20} {
		f := &FileSystem{splitter: chunk.Splitter{Size: size}}
		max := math.MaxInt64 - int64(size)
		for _, input := range []struct {
			off    int64
			length int
			want   error
		}{
			{-1, 0, syscall.EINVAL}, {-1, 1, syscall.EINVAL},
			{0, 0, nil}, {math.MaxInt64, 0, nil}, {max - 1, 1, nil},
			{max, 1, syscall.EFBIG}, {max - 1, 2, syscall.EFBIG}, {math.MaxInt64, 1, syscall.EFBIG},
		} {
			if err := f.checkWriteRange(input.off, input.length); !errors.Is(err, input.want) {
				t.Fatalf("chunk=%d off=%d len=%d: err=%v want=%v", size, input.off, input.length, err, input.want)
			}
		}
		// Verify the ceiling accepted by the guard, without constructing an
		// enormous manifest or allocating logical file contents.
		count := (max + int64(size) - 1) / int64(size)
		if count <= 0 || count*int64(size) < max {
			t.Fatalf("chunk=%d boundary arithmetic overflow", size)
		}
	}
}

func TestFileSizeAdmissionRejectsBeforeMutation(t *testing.T) {
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		for _, staged := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/staging=%t", engine, staged), func(t *testing.T) {
				ctx := context.Background()
				root := t.TempDir()
				rawRoot := ""
				if staged {
					rawRoot = filepath.Join(root, "raw")
				}
				f, _ := openAttributesMetadataFS(t, meta.Options{Engine: engine, Path: filepath.Join(root, "metadata"), CacheBytes: 8 << 20}, backend.NewMemory(), rawRoot)
				before := f.namespace.Snapshot()
				if file, err := f.CreateFile(ctx, 1, "negative", -1); file != nil || !errors.Is(err, syscall.EINVAL) {
					t.Fatalf("negative create: %v %v", file, err)
				}
				invalid := f.maxFileSize() + 1
				if file, err := f.CreateFile(ctx, 1, "too-large", invalid); file != nil || !errors.Is(err, syscall.EFBIG) {
					t.Fatalf("large create: %v %v", file, err)
				}
				if !reflect.DeepEqual(f.namespace.Snapshot(), before) || f.quota.UsageBytes() != 0 {
					t.Fatal("rejected create changed namespace or quota")
				}
				file, err := f.CreateFile(ctx, 1, "pending", 0)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := file.WriteAt(ctx, []byte("pending"), 0); err != nil {
					t.Fatal(err)
				}
				before = f.namespace.Snapshot()
				ref, err := f.chunks.Put(ctx, []byte("replacement"))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := file.CommitExternal(ctx, "not-yet-flushed", invalid, []ExternalChunk{{Index: 0, Ref: ref}}); !errors.Is(err, syscall.EFBIG) {
					t.Fatalf("external size rejection: %v", err)
				}
				if _, err := file.SetAttr(ctx, AttrUpdate{Size: &invalid}); !errors.Is(err, syscall.EFBIG) {
					t.Fatalf("file setattr rejection: %v", err)
				}
				if _, err := f.SetAttr(ctx, file.Inode(), AttrUpdate{Size: &invalid}); !errors.Is(err, syscall.EFBIG) {
					t.Fatalf("access setattr rejection: %v", err)
				}
				if !reflect.DeepEqual(f.namespace.Snapshot(), before) {
					t.Fatal("invalid size flushed or published existing tail")
				}
				if f.quota.UsageBytes() != 7 {
					t.Fatal("invalid size changed pending quota")
				}
				if f.staging != nil && f.staging.Stats().PutBytes != 0 {
					t.Fatal("invalid size flushed raw tail")
				}
				got := make([]byte, 7)
				if n, err := file.ReadAt(ctx, got, 0); n != 7 || err != nil || string(got) != "pending" {
					t.Fatalf("pending survived: n=%d err=%v data=%q", n, err, got)
				}
				if _, err := file.WriteAt(ctx, []byte("!"), 7); err != nil {
					t.Fatal(err)
				}
				if err := file.Close(ctx); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}
