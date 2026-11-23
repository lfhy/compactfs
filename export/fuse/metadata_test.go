package fuse

import (
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"
	"time"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

// fixtureStorage is only for tests which inspect local metadata persistence or
// diagnostics beyond the export's protocol-neutral Access boundary.
func fixtureStorage(root *Node) *core.FileSystem { return root.FS.(*core.FileSystem) }

type remoteAccess struct{ core.Access }

func (remoteAccess) IsRemote() bool                  { return true }
func (remoteAccess) MetadataCacheTTL() time.Duration { return 0 }

func TestRemoteCreateAndOpenUseDirectIO(t *testing.T) {
	root, _ := metadataFixture(t)
	root.FS = remoteAccess{Access: root.FS}
	child, handle, flags, status := root.Create(context.Background(), "remote", 0, 0o644, &gofuse.EntryOut{})
	if status != 0 {
		t.Fatal(status)
	}
	if flags&gofuse.FOPEN_DIRECT_IO == 0 {
		t.Fatal("remote create enabled the kernel page cache")
	}
	if status := handle.(*Handle).Release(context.Background()); status != 0 {
		t.Fatal(status)
	}
	opened, flags, status := child.Operations().(*Node).Open(context.Background(), 0)
	if status != 0 || flags&gofuse.FOPEN_DIRECT_IO == 0 {
		t.Fatalf("remote open: flags=%x status=%v", flags, status)
	}
	if status := opened.(*Handle).Release(context.Background()); status != 0 {
		t.Fatal(status)
	}
}

func TestCreateAndOpenShareDirectIOPolicy(t *testing.T) {
	for _, remote := range []bool{false, true} {
		for _, directIO := range []bool{false, true} {
			for _, staged := range []bool{false, true} {
				t.Run(fmt.Sprintf("remote=%v/direct=%v/staging=%v", remote, directIO, staged), func(t *testing.T) {
					var options []option.Option
					if staged {
						work := t.TempDir()
						raw, err := writer.Open(filepath.Join(work, "raw"), 1<<20, filepath.Join(work, "metadata"))
						if err != nil {
							t.Fatal(err)
						}
						t.Cleanup(func() {
							if err := raw.Close(); err != nil {
								t.Error(err)
							}
						})
						options = append(options, option.WithStaging(raw))
					}
					root, _ := metadataFixture(t, options...)
					root.directIO = directIO
					if remote {
						root.FS = remoteAccess{Access: root.FS}
					}
					// Descendants must retain the immutable mount policy, including
					// a Lookup-created adapter after the original dentry is forgotten.
					directory, status := root.Mkdir(t.Context(), "dir", 0o700, &gofuse.EntryOut{})
					if status != 0 {
						t.Fatal(status)
					}
					parent := directory.Operations().(*Node)
					child, created, createFlags, status := parent.Create(t.Context(), "file", 0, 0o600, &gofuse.EntryOut{})
					if status != 0 {
						t.Fatal(status)
					}
					defer created.(*Handle).Release(t.Context())
					opened, openFlags, status := child.Operations().(*Node).Open(t.Context(), 0)
					if status != 0 {
						t.Fatal(status)
					}
					defer opened.(*Handle).Release(t.Context())
					var want uint32
					if directIO || remote {
						want = gofuse.FOPEN_DIRECT_IO
						if staged {
							want |= gofuse.FOPEN_PARALLEL_DIRECT_WRITES
						}
					}
					if createFlags != want || openFlags != want {
						t.Fatalf("Create flags=%#x Open flags=%#x, want both %#x", createFlags, openFlags, want)
					}
					parent.RmChild("file")
					relooked, status := parent.Lookup(t.Context(), "file", &gofuse.EntryOut{})
					if status != 0 || relooked.Operations().(*Node).fileOpenFlags() != want {
						t.Fatalf("Lookup reconstructed policy: status=%v", status)
					}
				})
			}
		}
	}
}

func TestMountDataCacheCapabilities(t *testing.T) {
	for _, directIO := range []bool{false, true} {
		t.Run(fmt.Sprintf("direct=%v", directIO), func(t *testing.T) {
			options := gofuse.MountOptions{ExtraCapabilities: gofuse.CAP_WRITEBACK_CACHE | gofuse.CAP_DIRECT_IO_ALLOW_MMAP}
			applyDataCachePolicy(&options, directIO)
			const forbidden = gofuse.CAP_WRITEBACK_CACHE | gofuse.CAP_DIRECT_IO_ALLOW_MMAP
			if options.ExtraCapabilities&forbidden != 0 || options.DisabledCapabilities&forbidden != forbidden {
				t.Fatalf("caller overrode cache safety policy: %+v", options)
			}
			if directIO && options.ExtraCapabilities&gofuse.CAP_ASYNC_DIO == 0 {
				t.Fatal("direct policy lost async direct I/O")
			}
		})
	}
}

func metadataFixture(t *testing.T, options ...option.Option) (*Node, gofuse.RawFileSystem) {
	t.Helper()
	ctx := context.Background()
	engine := meta.NewMemoryEngine()
	ns, err := meta.OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	storage, err := core.New(core.Config{Namespace: ns, Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}}, Read: &core.ReadConfig{}}, options...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := storage.Close(); err != nil {
			t.Error(err)
		}
		_ = engine.Close()
	})
	entry, err := storage.Namespace().Get(1)
	if err != nil {
		t.Fatal(err)
	}
	root := &Node{FS: storage, Entry: entry}
	raw := fusefs.NewNodeFS(root, &fusefs.Options{RootStableAttr: &fusefs.StableAttr{Ino: 1, Mode: syscall.S_IFDIR}, NullPermissions: true})
	return root, newRawFileSystem(raw, storage)
}

func TestKernelForgetReleasesMetadataNode(t *testing.T) {
	root, raw := metadataFixture(t)
	entry, err := fixtureStorage(root).Namespace().Create(context.Background(), 1, "file", meta.KindFile, 0644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	out := gofuse.EntryOut{}
	if status := raw.Lookup(nil, &gofuse.InHeader{NodeId: 1}, "file", &out); !status.Ok() {
		t.Fatal(status)
	}
	if out.Ino != entry.Inode || root.GetChild("file") == nil {
		t.Fatal("lookup did not register stable inode")
	}
	raw.Forget(out.NodeId, 1)
	if root.GetChild("file") != nil {
		t.Fatal("FORGET retained an unreferenced metadata adapter")
	}
	if _, err := fixtureStorage(root).Namespace().Get(entry.Inode); err != nil {
		t.Fatalf("forget removed persisted inode: %v", err)
	}
	again := gofuse.EntryOut{}
	if status := raw.Lookup(nil, &gofuse.InHeader{NodeId: 1}, "file", &again); !status.Ok() || again.Ino != entry.Inode {
		t.Fatalf("lookup after forget: %v %+v", status, again)
	}
}

func TestDirectoryHandlePagingAndSeek(t *testing.T) {
	root, _ := metadataFixture(t, option.WithDirectoryPageSize(2))
	ctx := context.Background()
	for i := 6; i >= 0; i-- {
		if _, err := fixtureStorage(root).Namespace().Create(ctx, 1, fmt.Sprintf("f%d", i), meta.KindFile, 0644, 0, 0); err != nil {
			t.Fatal(err)
		}
	}
	fh, _, status := root.OpendirHandle(ctx, 0)
	if status != 0 {
		t.Fatal(status)
	}
	h := fh.(*directoryHandle)
	for i, name := range []string{".", ".."} {
		entry, status := h.Readdirent(ctx)
		if status != 0 || entry.Name != name || entry.Off != uint64(i+1) || entry.Ino != 1 {
			t.Fatalf("dot entry %d: %v %v", i, entry, status)
		}
	}
	for i := 0; i < 5; i++ {
		entry, status := h.Readdirent(ctx)
		if status != 0 || entry.Name != fmt.Sprintf("f%d", i) || entry.Off != uint64(i+3) {
			t.Fatalf("entry %d: %v %v", i, entry, status)
		}
		if len(h.page) > 2 {
			t.Fatal("unbounded handle page")
		}
	}
	if status := h.Seekdir(ctx, 4); status != 0 {
		t.Fatal(status)
	}
	entry, status := h.Readdirent(ctx)
	if status != 0 || entry.Name != "f2" {
		t.Fatal(entry, status)
	}
	if status := h.Seekdir(ctx, 6); status != 0 {
		t.Fatal(status)
	}
	entry, status = h.Readdirent(ctx)
	if status != 0 || entry.Name != "f4" {
		t.Fatal(entry, status)
	}
	if status := h.Seekdir(ctx, 0); status != 0 {
		t.Fatal(status)
	}
	entry, status = h.Readdirent(ctx)
	if status != 0 || entry.Name != "." {
		t.Fatal(entry, status)
	}
	current, _ := fixtureStorage(root).Namespace().LookupAttr(1, "f0")
	current.Size = 1234
	current.Mode = 0600
	if err := fixtureStorage(root).Namespace().Update(ctx, current); err != nil {
		t.Fatal(err)
	}
	out := gofuse.EntryOut{}
	if _, status := root.Lookup(ctx, "f0", &out); status != 0 || out.Size != 1234 || out.Mode&0777 != 0600 {
		t.Fatalf("stale plus attr: %+v %v", out, status)
	}
	if err := fixtureStorage(root).Namespace().Rename(ctx, current.Inode, 1, "renamed"); err != nil {
		t.Fatal(err)
	}
	if _, status := root.Lookup(ctx, "f0", &out); status != syscall.ENOENT {
		t.Fatalf("plus resurrected a moved dentry: %v", status)
	}
	h.Releasedir(ctx, 0)
	if len(h.page) != 0 {
		t.Fatal("release retained page")
	}
}

func TestRawReadDirPlusBufferBoundariesAndReplay(t *testing.T) {
	root, raw := metadataFixture(t, option.WithDirectoryPageSize(7))
	ctx := context.Background()
	want := []string{".", ".."}
	for i := 0; i < 301; i++ {
		name := fmt.Sprintf("file-%06d", i)
		want = append(want, name)
		if _, err := fixtureStorage(root).Namespace().Create(ctx, 1, name, meta.KindFile, 0644, 0, 0); err != nil {
			t.Fatal(err)
		}
	}
	open := gofuse.OpenOut{}
	in := gofuse.OpenIn{}
	in.NodeId = 1
	if status := raw.OpenDir(nil, &in, &open); !status.Ok() {
		t.Fatal(status)
	}
	release := gofuse.ReleaseIn{Fh: open.Fh}
	release.NodeId = 1
	defer raw.ReleaseDir(&release)
	read := func(off uint64) []gofuse.DirEntry {
		t.Helper()
		in := gofuse.ReadIn{Fh: open.Fh, Offset: off}
		in.NodeId = 1
		list := gofuse.NewDirEntryList(make([]byte, 430), off)
		if status := raw.ReadDirPlus(nil, &in, list); !status.Ok() {
			t.Fatal(status)
		}
		entries, attrs, err := gofuse.ParseDirLookupEntries(list.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		for i, entry := range entries {
			if entry.Name == "." || entry.Name == ".." {
				if attrs[i] != (gofuse.EntryOut{}) {
					t.Fatalf("dot acquired lookup attributes: %v %+v", entry, attrs[i])
				}
				continue
			}
			if attrs[i].NodeId == 0 || attrs[i].Ino != entry.Ino || attrs[i].Mode&syscall.S_IFMT != syscall.S_IFREG {
				t.Fatalf("bad plus reply: %v %+v", entry, attrs[i])
			}
		}
		return entries
	}
	first := read(0)
	replay := read(0)
	if !reflect.DeepEqual(first, replay) {
		t.Fatalf("interrupted read replay: %v %v", first, replay)
	}
	var got []string
	var offset uint64
	for {
		entries := read(offset)
		if len(entries) == 0 {
			break
		}
		for _, entry := range entries {
			got = append(got, entry.Name)
			offset = entry.Off
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("paged plus lost entries: %d != %d", len(got), len(want))
	}
}

func TestRawReadDirPlusExistingBatchReplayIsBounded(t *testing.T) {
	root, raw := metadataFixture(t, option.WithDirectoryPageSize(40))
	ctx := context.Background()
	for i := 0; i < 40; i++ {
		if _, err := fixtureStorage(root).Namespace().Create(ctx, 1, fmt.Sprintf("batch-%03d", i), meta.KindFile, 0644, 0, 0); err != nil {
			t.Fatal(err)
		}
	}
	open := gofuse.OpenOut{}
	if status := raw.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: 1}}, &open); !status.Ok() {
		t.Fatal(status)
	}
	release := gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: 1}, Fh: open.Fh}
	defer raw.ReleaseDir(&release)
	read := func() []gofuse.DirEntry {
		list := gofuse.NewDirEntryList(make([]byte, 32<<10), 0)
		input := gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: 1}, Fh: open.Fh}
		if status := raw.ReadDirPlus(nil, &input, list); !status.Ok() {
			t.Fatal(status)
		}
		entries, _, err := gofuse.ParseDirLookupEntries(list.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		return entries
	}
	first := read()
	replay := read()
	if !reflect.DeepEqual(first, replay) {
		t.Fatalf("existing batch replay changed entries: first=%d replay=%d", len(first), len(replay))
	}
	adapter := raw.(*rawFileSystem)
	adapter.mu.Lock()
	dir := adapter.dirs[open.Fh]
	adapter.mu.Unlock()
	if dir == nil {
		t.Fatal("directory handle disappeared before release")
	}
	dir.mu.Lock()
	defer dir.mu.Unlock()
	if len(dir.existingBatch) != 0 || len(dir.existingBatchRequests) != 0 || len(dir.existingBatchResults) != 0 {
		t.Fatalf("batch window retained pending records: records=%d requests=%d results=%d", len(dir.existingBatch), len(dir.existingBatchRequests), len(dir.existingBatchResults))
	}
	if cap(dir.existingBatch) > existingLookupBatchSize || cap(dir.existingBatchRequests) > existingLookupBatchSize || cap(dir.existingBatchResults) > existingLookupBatchSize {
		t.Fatalf("batch window exceeded bound: records=%d requests=%d results=%d", cap(dir.existingBatch), cap(dir.existingBatchRequests), cap(dir.existingBatchResults))
	}
}

func TestRawDirectoryPartialConsumptionAndModeSwitch(t *testing.T) {
	root, raw := metadataFixture(t, option.WithDirectoryPageSize(31))
	ctx := context.Background()
	const files = 3101
	for i := 0; i < files; i++ {
		if _, err := fixtureStorage(root).Namespace().Create(ctx, 1, fmt.Sprintf("f%09d", i), meta.KindFile, 0644, 0, 0); err != nil {
			t.Fatal(err)
		}
	}
	open := gofuse.OpenOut{}
	in := gofuse.OpenIn{}
	in.NodeId = 1
	if status := raw.OpenDir(nil, &in, &open); !status.Ok() {
		t.Fatal(status)
	}
	release := gofuse.ReleaseIn{Fh: open.Fh}
	release.NodeId = 1
	defer raw.ReleaseDir(&release)
	var off uint64
	step := 0
	for off < files+2 {
		input := gofuse.ReadIn{Fh: open.Fh, Offset: off}
		input.NodeId = 1
		list := gofuse.NewDirEntryList(make([]byte, 4096+(step%3)*4096), off)
		var entries []gofuse.DirEntry
		var err error
		var status gofuse.Status
		if step%3 == 0 {
			status = raw.ReadDir(nil, &input, list)
			entries, err = gofuse.ParseDirEntries(list.Bytes())
		} else {
			status = raw.ReadDirPlus(nil, &input, list)
			entries, _, err = gofuse.ParseDirLookupEntries(list.Bytes())
		}
		if !status.Ok() || err != nil || len(entries) == 0 {
			t.Fatalf("offset %d: %v %v", off, status, err)
		}
		for i, entry := range entries {
			index := int(off) + i
			name := "."
			if index == 1 {
				name = ".."
			} else if index > 1 {
				name = fmt.Sprintf("f%09d", index-2)
			}
			if entry.Name != name || entry.Off != off+uint64(i)+1 {
				t.Fatalf("gap at offset %d step %d entry %d: %+v", off, step, i, entry)
			}
		}
		consumed := len(entries)
		if step%4 != 0 {
			consumed = 1 + (step % len(entries))
		}
		off = entries[consumed-1].Off
		step++
	}
}

func TestRawMetadataRequestAccounting(t *testing.T) {
	root, raw := metadataFixture(t)
	if _, err := fixtureStorage(root).Namespace().Create(context.Background(), 1, "file", meta.KindFile, 0644, 0, 0); err != nil {
		t.Fatal(err)
	}
	header := gofuse.InHeader{NodeId: 1}
	entry := gofuse.EntryOut{}
	if status := raw.Lookup(nil, &header, "file", &entry); !status.Ok() {
		t.Fatal(status)
	}
	attr := gofuse.AttrOut{}
	if status := raw.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: entry.NodeId}}, &attr); !status.Ok() {
		t.Fatal(status)
	}
	open := gofuse.OpenOut{}
	if status := raw.OpenDir(nil, &gofuse.OpenIn{InHeader: header}, &open); !status.Ok() {
		t.Fatal(status)
	}
	defer raw.ReleaseDir(&gofuse.ReleaseIn{InHeader: header, Fh: open.Fh})
	input := gofuse.ReadIn{InHeader: header, Fh: open.Fh}
	if status := raw.ReadDirPlus(nil, &input, gofuse.NewDirEntryList(make([]byte, 8192), 0)); !status.Ok() {
		t.Fatal(status)
	}
	if status := raw.ReadDir(nil, &input, gofuse.NewDirEntryList(make([]byte, 8192), 0)); !status.Ok() {
		t.Fatal(status)
	}
	if _, status := raw.GetXAttr(nil, &header, "user.test", nil); status != gofuse.ENOATTR {
		t.Fatal("missing xattr must not disable the mount capability", status)
	}
	got := fixtureStorage(root).StatsSnapshot().FuseMetadata
	want := core.FuseMetadataStats{LookupRequests: 1, GetattrRequests: 1, OpenDirRequests: 1, ReadDirRequests: 1, ReadDirPlusRequests: 1, GetXattrRequests: 1}
	if got != want {
		t.Fatalf("internal READDIRPLUS lookup counted as independent request: got %+v want %+v", got, want)
	}
}

func TestRawUnsupportedSystemXattrMutationCapabilities(t *testing.T) {
	root, raw := metadataFixture(t)
	entry, err := fixtureStorage(root).Namespace().Create(context.Background(), 1, "file", meta.KindFile, 0644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	out := gofuse.EntryOut{}
	if status := raw.Lookup(nil, &gofuse.InHeader{NodeId: 1}, "file", &out); !status.Ok() {
		t.Fatal(status)
	}
	header := gofuse.InHeader{NodeId: out.NodeId}
	// POSIX ACLs are a separate capability. Per-name EOPNOTSUPP must not
	// disable implemented user/trusted/security operations for the whole mount.
	for _, flags := range []uint32{0, 1, 2} { // normal, XATTR_CREATE, XATTR_REPLACE
		input := gofuse.SetXAttrIn{InHeader: header, Flags: flags}
		if status := raw.SetXAttr(nil, &input, "system.posix_acl_access", []byte("value")); status != gofuse.ENOTSUP {
			t.Fatalf("setxattr flags=%d: got %v, want EOPNOTSUPP", flags, status)
		}
	}
	if status := raw.RemoveXAttr(nil, &header, "system.posix_acl_access"); status != gofuse.ENOTSUP {
		t.Fatalf("removexattr: got %v, want EOPNOTSUPP", status)
	}
	after, err := fixtureStorage(root).Namespace().Get(entry.Inode)
	if err != nil || !reflect.DeepEqual(entry, after) {
		t.Fatalf("unsupported xattr changed metadata: before=%+v after=%+v err=%v", entry, after, err)
	}
}
