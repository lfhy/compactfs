package files

import (
	"bytes"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
)

func TestCreateDataWithLeaseMultiParentBatchCommitsOneRangeAndPublishesPerParent(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := createLeaseClient(t, f.files)
	if !client.info.CreateWithLeaseMultiParentBatch || !client.HasCreateWithLeaseMultiParentBatch() {
		t.Fatal("create-with-lease multi-parent batch capability was not advertised")
	}
	dir, err := f.namespace.Create(f.ctx, 1, "batch-other-parent", meta.KindDirectory, 0o755, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	items := []CreateBatchItem{
		{Parent: 1, Name: "multi-a", Size: 512},
		{Parent: dir.Inode, Name: "multi-b", Size: 1024},
		{Parent: 1, Name: "multi-c", Size: 2048},
	}
	files, err := client.CreateDataWithLeaseBatchMultiParent(f.ctx, items)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != len(items) {
		t.Fatalf("batch returned %d files, want %d", len(files), len(items))
	}
	if calls.count("create_data_with_lease_multi_parent_batch") != 1 || calls.count("create_data_with_lease_batch") != 0 || calls.count("create_data_with_lease") != 0 {
		t.Fatalf("multi-parent batch RPCs=%v", calls.methods)
	}
	groups := f.groupSnapshot()
	if len(groups) != 1 || len(groups[0].payloads) != len(items)+1 {
		t.Fatalf("multi-parent batch groups=%+v", groups)
	}
	for index, item := range items {
		remote := files[index].(*File)
		if !remote.HasFirstWriteLease() || remote.createPlan == nil || remote.Entry().Parent != item.Parent || remote.Entry().Name != item.Name {
			t.Fatalf("multi-parent file %d entry=%+v", index, remote.Entry())
		}
		entry, err := f.namespace.LookupAttr(item.Parent, item.Name)
		if err != nil || entry.Inode != remote.Inode() || entry.Size != item.Size {
			t.Fatalf("multi-parent namespace %q=%+v err=%v", item.Name, entry, err)
		}
		body := bytes.Repeat([]byte{byte('a' + index)}, int(item.Size))
		if n, err := files[index].WriteAt(f.ctx, body, 0); err != nil || n != len(body) {
			t.Fatalf("multi-parent first write %d n=%d err=%v", index, n, err)
		}
		publishCommitReadback(t, f.files, files[index].Inode(), body)
	}
}

func TestCreateDataWithLeaseMultiParentBatchRejectsDuplicateNameInOneParent(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := createLeaseClient(t, f.files)
	dir, err := f.namespace.Create(f.ctx, 1, "batch-dup-other-parent", meta.KindDirectory, 0o755, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.CreateDataWithLeaseBatchMultiParent(f.ctx, []CreateBatchItem{
		{Parent: 1, Name: "multi-dup", Size: 1},
		{Parent: dir.Inode, Name: "multi-dup", Size: 1},
		{Parent: 1, Name: "multi-dup", Size: 1},
	})
	if err == nil {
		t.Fatal("duplicate name in one parent was accepted")
	}
	if calls.count("create_data_with_lease_multi_parent_batch") != 0 {
		t.Fatalf("invalid batch reached the server: %v", calls.methods)
	}
}
