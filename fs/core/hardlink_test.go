package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"github.com/lfhy/compactfs/fs/quota"
)

func TestHardLinksShareIOAndKeepIndependentDescriptors(t *testing.T) {
	ctx := context.Background()
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprint(staged), func(t *testing.T) {
			f := fileFixture(t, staged)
			first, err := f.CreateFile(ctx, 1, "original", 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := first.WriteAt(ctx, []byte("initial"), 0); err != nil {
				t.Fatal(err)
			}
			alias, err := f.Link(ctx, first.Inode(), 1, "alias")
			if err != nil || alias.Nlink != 2 || alias.Size != 7 {
				t.Fatalf("link attributes: %+v %v", alias, err)
			}
			second, err := f.OpenFile(ctx, 1, "alias")
			if err != nil {
				t.Fatal(err)
			}
			raw, err := f.Open(first.Inode())
			if err != nil {
				t.Fatal(err)
			}
			if err := f.RenameEntry(ctx, 1, "original", 1, "alias"); err != nil {
				t.Fatal(err)
			}
			if err := f.Unlink(ctx, 1, "original", meta.UnlinkAny); err != nil {
				t.Fatal(err)
			}
			if _, err := first.WriteAt(ctx, []byte("A"), 100); err != nil {
				t.Fatal(err)
			}
			if _, err := second.WriteAt(ctx, []byte("B"), 3000); err != nil {
				t.Fatal(err)
			}
			if _, status := raw.Write(ctx, []byte("C"), 5000); status != 0 {
				t.Fatal(status)
			}
			if err := second.Sync(ctx, true); err != nil {
				t.Fatal(err)
			}
			want := make([]byte, 5001)
			copy(want, "initial")
			want[100], want[3000], want[5000] = 'A', 'B', 'C'
			got := make([]byte, len(want))
			if _, err := first.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, want) {
				t.Fatalf("shared writes/read: %v equal=%v", err, bytes.Equal(got, want))
			}
			if _, err := f.Lookup(ctx, 1, "original"); !errors.Is(err, meta.ErrNotFound) {
				t.Fatalf("old handle resurrected original: %v", err)
			}
			if err := first.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if status := raw.Release(ctx); status != 0 {
				t.Fatal(status)
			}
			if _, err := second.WriteAt(ctx, []byte("Z"), 1); err != nil {
				t.Fatalf("closing another descriptor disabled this one: %v", err)
			}
			if err := f.Unlink(ctx, 1, "alias", meta.UnlinkAny); err != nil {
				t.Fatalf("last open link deletion: %v", err)
			}
			if info, err := second.Stat(ctx); err != nil || info.Nlink != 0 {
				t.Fatalf("unlinked descriptor: %+v, %v", info, err)
			}
			if f.quota.UsageBytes() != int64(len(want)) {
				t.Fatal("orphan lost its quota while still open")
			}
			if err := second.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if f.quota.UsageBytes() != 0 || len(f.openHandles) != 0 {
				t.Fatal("last closed link retained quota or an idle handle")
			}
		})
	}
}

func TestHardLinkReplacementKeepsOtherAliasDataAndQuota(t *testing.T) {
	ctx := context.Background()
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprint(staged), func(t *testing.T) {
			f := fileFixture(t, staged)
			create := func(name, text string) uint64 {
				file, err := f.CreateFile(ctx, 1, name, 0)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := file.WriteAt(ctx, []byte(text), 0); err != nil {
					t.Fatal(err)
				}
				if err := file.Close(ctx); err != nil {
					t.Fatal(err)
				}
				return file.Inode()
			}
			target := create("target", "old-data")
			if _, err := f.Link(ctx, target, 1, "keeper"); err != nil {
				t.Fatal(err)
			}
			keeper, err := f.OpenFile(ctx, 1, "keeper")
			if err != nil {
				t.Fatal(err)
			}
			source := create("source", "new-data")
			if err := f.RenameEntry(ctx, 1, "source", 1, "target"); err != nil {
				t.Fatal(err)
			}
			data := make([]byte, 8)
			if _, err := keeper.ReadAt(ctx, data, 0); err != nil || string(data) != "old-data" {
				t.Fatalf("surviving alias lost data: %q %v", data, err)
			}
			entry, err := f.Lookup(ctx, 1, "target")
			if err != nil || entry.Inode != source || f.quota.UsageBytes() != 16 {
				t.Fatalf("replacement accounting: %+v used=%d err=%v", entry, f.quota.UsageBytes(), err)
			}
			if err := keeper.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if err := f.Remove(ctx, target); err != nil {
				t.Fatal(err)
			}
			if f.quota.UsageBytes() != 8 {
				t.Fatal("canonical Remove retired the wrong inode")
			}
		})
	}
}

func TestFirstOpenAndSetAttrShareAnInodeGate(t *testing.T) {
	ctx := context.Background()
	f := fileFixture(t, false)
	file, err := f.CreateFile(ctx, 1, "file", 256)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	for iteration := 0; iteration < 30; iteration++ {
		large, oldMode := int64(256), uint32(0644)
		if _, err := f.SetAttr(ctx, file.Inode(), AttrUpdate{Size: &large, Mode: &oldMode}); err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		results := make(chan error, 2)
		go func() {
			<-start
			size, mode := int64(128), uint32(0600)
			_, err := f.SetAttr(ctx, file.Inode(), AttrUpdate{Size: &size, Mode: &mode})
			results <- err
		}()
		go func() {
			<-start
			opened, err := f.OpenData(ctx, file.Inode())
			if err == nil {
				_, err = opened.WriteAt(ctx, []byte("x"), 32)
				err = errors.Join(err, opened.Close(ctx))
			}
			results <- err
		}()
		close(start)
		for i := 0; i < 2; i++ {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
		got, err := f.GetAttr(ctx, file.Inode())
		if err != nil || got.Size != 128 || got.Mode != 0600 {
			t.Fatalf("stale first-open image overwrote setattr: %+v %v", got, err)
		}
	}
}

func hardLinkCodecFS(t *testing.T, algorithm codec.Codec) *FileSystem {
	t.Helper()
	ns, err := meta.OpenNamespace(context.Background(), meta.NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	f, err := New(Config{Namespace: ns, Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: algorithm, MaxAttempts: 1}, ChunkSize: 1024, Workers: 1, Read: &ReadConfig{}})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestLastUnlinkDrainsReleaseJobsAndRechecksNewOpens(t *testing.T) {
	ctx := context.Background()
	gate := make(chan struct{})
	entered := make(chan struct{}, 1)
	algorithm := &gatedCodec{Codec: codec.Raw{}, gate: gate, entered: entered}
	f := hardLinkCodecFS(t, algorithm)
	var once sync.Once
	unblock := func() { once.Do(func() { close(gate) }) }
	defer func() {
		unblock()
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	}()
	file, err := f.CreateFile(ctx, 1, "released", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(ctx, []byte("pending"), 0); err != nil {
		t.Fatal(err)
	}
	if status := file.Release(ctx); status != 0 {
		t.Fatal(status)
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("encoder did not start")
	}
	done := make(chan error, 1)
	go func() { done <- f.Unlink(ctx, 1, "released", meta.UnlinkAny) }()
	select {
	case err := <-done:
		t.Fatalf("inode deleted before release jobs finished: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	newOpen, err := f.OpenData(ctx, file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	unblock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("new open prevented detaching the final name: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("unlink did not finish")
	}
	if err := newOpen.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := f.GetAttr(ctx, file.Inode()); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("closed orphan was not reaped: %v", err)
	}
}

type failingHardLinkCodec struct {
	codec.Raw
	failure error
}

func (c failingHardLinkCodec) Encode(context.Context, []byte, io.Writer) (codec.Stats, error) {
	return codec.Stats{}, c.failure
}

func TestReleasedHandleBackendFailureReachesCloseAndKeepsInode(t *testing.T) {
	failure := errors.New("test backend encode failure")
	gate := make(chan struct{})
	entered := make(chan struct{}, 1)
	algorithm := &gatedCodec{Codec: failingHardLinkCodec{failure: failure}, gate: gate, entered: entered}
	f := hardLinkCodecFS(t, algorithm)
	var once sync.Once
	unblock := func() { once.Do(func() { close(gate) }) }
	defer func() {
		unblock()
		if err := f.Close(); err != nil && !errors.Is(err, failure) {
			t.Error(err)
		}
	}()
	ctx := context.Background()
	file, err := f.CreateFile(ctx, 1, "failed", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(ctx, []byte("pending"), 0); err != nil {
		t.Fatal(err)
	}
	if status := file.Release(ctx); status != 0 {
		t.Fatal(status)
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("encoder did not start")
	}
	// The failure belongs to a job whose handle has already been released.
	// Without this gate it may finish before Release checks the sticky error.
	unblock()
	if err := f.Unlink(ctx, 1, "failed", meta.UnlinkAny); !errors.Is(err, failure) {
		t.Fatalf("failed release job did not prevent inode deletion: %v", err)
	}
	if _, err := f.Lookup(ctx, 1, "failed"); err != nil {
		t.Fatalf("failed inode was removed: %v", err)
	}
	if err := f.Close(); !errors.Is(err, failure) {
		t.Fatalf("Close hid released-handle failure: %v", err)
	}
}

func TestReleaseReportsCompletedBackendFailureAndKeepsHandle(t *testing.T) {
	failure := errors.New("test backend encode failure")
	f := hardLinkCodecFS(t, failingHardLinkCodec{failure: failure})
	defer func() {
		if err := f.Close(); err != nil && !errors.Is(err, failure) {
			t.Error(err)
		}
	}()
	ctx := context.Background()
	file, err := f.CreateFile(ctx, 1, "failed", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(ctx, []byte("pending"), 0); err != nil {
		t.Fatal(err)
	}
	// Fsync observes completion before Release, fixing the opposite ordering.
	if status := file.Fsync(ctx); status != syscall.EIO {
		t.Fatalf("Fsync: %v, want EIO", status)
	}
	if status := file.Release(ctx); status != syscall.EIO {
		t.Fatalf("Release: %v, want EIO", status)
	}
	// A failed Release retains the descriptor; a closed File would return EBADF.
	if status := file.Flush(ctx); status != syscall.EIO {
		t.Fatalf("Flush after failed Release: %v, want EIO", status)
	}
	if _, err := f.Lookup(ctx, 1, "failed"); err != nil {
		t.Fatalf("failed inode was removed: %v", err)
	}
	if err := f.Close(); !errors.Is(err, failure) {
		t.Fatalf("Close hid handle failure: %v", err)
	}
}

func TestHardLinkHistoryPathsAndRestoreQuota(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"backend", "journal"} {
		t.Run(mode, func(t *testing.T) {
			f := newHistoryFixture(t, mode == "journal", option.WithHistory(option.HistoryConfig{Mode: mode}), option.WithQuotaBytes(16))
			file, err := f.CreateFile(ctx, 1, "file", 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := file.WriteAt(ctx, []byte("12345678"), 0); err != nil {
				t.Fatal(err)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := f.Link(ctx, file.Inode(), 1, "alias"); err != nil {
				t.Fatal(err)
			}
			version, err := f.CheckpointFile(ctx, file.Inode(), "old")
			if err != nil {
				t.Fatal(err)
			}
			if err := f.quota.SetLimit(8); err != nil {
				t.Fatal(err)
			}
			if _, err := f.RestoreVersion(ctx, version.ID, 1, "alias", true); !errors.Is(err, quota.ErrExceeded) {
				t.Fatalf("restoring one alias incorrectly released shared quota: %v", err)
			}
			if err := f.quota.SetLimit(16); err != nil {
				t.Fatal(err)
			}
			if _, err := f.RestoreVersion(ctx, version.ID, 1, "alias", true); err != nil {
				t.Fatal(err)
			}
			if f.quota.UsageBytes() != 16 {
				t.Fatal("independent restored path lost remaining alias accounting")
			}
			if err := f.Unlink(ctx, 1, "alias", meta.UnlinkAny); err != nil {
				t.Fatal(err)
			}
			versions, err := f.HistoryVersions(ctx, meta.HistoryQuery{Path: "/alias"})
			if err != nil || len(versions) < 2 {
				t.Fatalf("alias operations were recorded under another path: %+v %v", versions, err)
			}
			var paths []string
			if err := f.CheckpointTree(ctx, 1, "all-names", func(v meta.HistoryVersion) error { paths = append(paths, v.Path); return nil }); err != nil {
				t.Fatal(err)
			}
			if len(paths) != 1 || paths[0] != "/file" {
				t.Fatalf("checkpoint paths: %v", paths)
			}
		})
	}
}
