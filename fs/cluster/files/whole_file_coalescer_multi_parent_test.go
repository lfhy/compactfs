package files

import (
	"fmt"
	"sync"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
)

func TestWholeFileCoalescerMergesParentsWithMultiParentCapability(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	dir, err := f.namespace.Create(f.ctx, 1, "coalesced-multi-parent-dir", meta.KindDirectory, 0o755, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	client, calls := newWholeFileClient(t, f.files, false, nil)
	if !client.HasWholeFileCloseMultiParentBatch() {
		t.Fatal("whole-file multi-parent batch capability not negotiated")
	}
	enableWholeFileCoalescer(t, client, 4)

	const writers = 4
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make([]error, writers)
	for index := 0; index < writers; index++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			<-start
			parent := uint64(1)
			if index%2 == 1 {
				parent = dir.Inode
			}
			result, err := client.CreateDataWriteClose(f.ctx, parent, fmt.Sprintf("coalesced-multi-%d", index), []byte("multi-parent coalesced body"))
			if err == nil && (!result.Closed || result.Outcome != WholeFileCloseDurableClosed) {
				err = fmt.Errorf("item %d not durably closed: %+v", index, result)
			}
			errs[index] = err
		}(index)
	}
	close(start)
	wg.Wait()
	for index, err := range errs {
		if err != nil {
			t.Fatalf("writer %d: %v", index, err)
		}
	}
	if calls.count("create_data_with_lease_multi_parent_batch") != 1 || calls.count("create_data_with_lease_batch") != 0 {
		t.Fatalf("coalesced multi-parent creates=%v", calls.methods)
	}
	if calls.count(publishCloseBatchMethod) != 1 {
		t.Fatalf("coalesced multi-parent publishes=%v", calls.methods)
	}
	for index := 0; index < writers; index++ {
		parent := uint64(1)
		if index%2 == 1 {
			parent = dir.Inode
		}
		entry, err := f.namespace.LookupAttr(parent, fmt.Sprintf("coalesced-multi-%d", index))
		if err != nil || entry.Size != int64(len("multi-parent coalesced body")) {
			t.Fatalf("lookup multi item %d=%+v err=%v", index, entry, err)
		}
	}
}
