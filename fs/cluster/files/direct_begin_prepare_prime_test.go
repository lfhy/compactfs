package files

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster/placement"
)

// placementVolumeOnlyGroup reports whether every payload in one recorded
// Authority range is a pure volume seal/create mutation. Such a group can only
// come from the cold-slot capacity prime; it carries no descriptor, upload or
// lease identity.
func placementVolumeOnlyGroup(payloads [][]byte) bool {
	if len(payloads) == 0 {
		return false
	}
	for _, payload := range payloads {
		var mutation struct {
			Volume *placement.DataVolume `json:"volume"`
			Record *placement.Record     `json:"record"`
			Delete bool                  `json:"delete"`
		}
		if err := json.Unmarshal(payload, &mutation); err != nil || mutation.Volume == nil || mutation.Record != nil || mutation.Delete {
			return false
		}
	}
	return true
}

func useProductVolumeGeometry(t *testing.T, objects, slots int) {
	t.Helper()
	previousObjects, previousSlots := cdcConsensusDataVolumeObjects, cdcConsensusDataVolumeSlots
	cdcConsensusDataVolumeObjects, cdcConsensusDataVolumeSlots = objects, slots
	t.Cleanup(func() {
		cdcConsensusDataVolumeObjects, cdcConsensusDataVolumeSlots = previousObjects, previousSlots
	})
}

func primeBatchItems(prefix string, count int) []WholeFileWriteItem {
	items := make([]WholeFileWriteItem, count)
	for i := range items {
		body := bytes.Repeat([]byte("p"), 4096)
		copy(body, fmt.Sprintf("%s-item-%02d", prefix, i))
		items[i] = WholeFileWriteItem{Name: fmt.Sprintf("%s-item-%02d.bin", prefix, i), Body: body}
	}
	return items
}

func TestDirectBeginPrepareBatchPrimesColdVolumeSlotsOnce(t *testing.T) {
	useProductVolumeGeometry(t, 64, 64)
	f := newConsensusFixture(t, false, true, true, nil)
	client, _ := newWholeFileClient(t, f.files, false, nil)
	items := primeBatchItems("prime-cold", maxDirectBeginPrepareBatch)
	results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, items)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != len(items) {
		t.Fatalf("results=%d want %d", len(results), len(items))
	}
	for index, result := range results {
		if !result.Closed || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined ||
			result.File == nil || result.Object == nil {
			t.Fatalf("result %d=%+v", index, result)
		}
	}
	readbackBodies := make([][]byte, len(items))
	for index, item := range items {
		readbackBodies[index] = item.Body
	}
	for index, result := range results {
		publishCommitReadback(t, f.files, result.File.Inode(), readbackBodies[index])
	}
	groups := f.groupSnapshot()
	var volumeGroups []cdcConsensusGroup
	for _, group := range groups {
		if placementVolumeOnlyGroup(group.payloads) {
			volumeGroups = append(volumeGroups, group)
		}
	}
	if len(volumeGroups) != 1 {
		t.Fatalf("cold-slot prime ranges=%d want 1 (all groups=%d)", len(volumeGroups), len(groups))
	}
	if len(volumeGroups[0].payloads) < 2 {
		t.Fatalf("prime range carried %d volume mutations, want at least 2 distinct slots", len(volumeGroups[0].payloads))
	}
	if len(groups) != 3 {
		t.Fatalf("batch ranges=%d want create+prime+publish=3", len(groups))
	}
	if err := f.wait(func() bool { return len(f.files.server.cleanupSlots) == 0 }); err != nil {
		t.Fatal(err)
	}
}

func TestDirectBeginPrepareBatchPrimeSkipsSingleItemAndDuplicates(t *testing.T) {
	useProductVolumeGeometry(t, 64, 64)
	previous := prepareVolumePrime
	var calls int
	prepareVolumePrime = func(ctx context.Context, store *placement.Store, requests []placement.PrepareVolumeRequest) error {
		calls++
		return previous(ctx, store, requests)
	}
	t.Cleanup(func() { prepareVolumePrime = previous })

	f := newConsensusFixture(t, false, true, true, nil)
	client, _ := newWholeFileClient(t, f.files, false, nil)
	results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, primeBatchItems("prime-single", 1))
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || !results[0].Closed || results[0].Outcome != WholeFileCloseDurableClosed {
		t.Fatalf("single-item batch=%+v", results)
	}
	if calls != 0 {
		t.Fatalf("single-item batch primed %d times, want 0", calls)
	}
	duplicate := []WholeFileWriteItem{
		{Name: "prime-duplicate", Body: []byte("a")},
		{Name: "prime-duplicate", Body: []byte("b")},
	}
	if _, err := client.CreateDataWriteCloseBatch(f.ctx, 1, duplicate); err == nil {
		t.Fatal("duplicate batch unexpectedly succeeded")
	}
	if calls != 0 {
		t.Fatalf("duplicate batch primed %d times, want 0", calls)
	}
}

func TestDirectBeginPrepareBatchPrimeConcurrentWritersKeepOwnership(t *testing.T) {
	useProductVolumeGeometry(t, 64, 64)
	f := newConsensusFixture(t, false, true, true, nil)
	client, _ := newWholeFileClient(t, f.files, false, nil)
	type outcome struct {
		items   []WholeFileWriteItem
		results []WholeFileCloseResult
		err     error
	}
	outcomes := make([]outcome, 2)
	var wg sync.WaitGroup
	for index := range outcomes {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			items := primeBatchItems(fmt.Sprintf("prime-concurrent-%d", index), 4)
			results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, items)
			outcomes[index] = outcome{items: items, results: results, err: err}
		}(index)
	}
	wg.Wait()
	allBodies := make(map[uint64][]byte, 8)
	for index, result := range outcomes {
		if result.err != nil {
			t.Fatalf("concurrent batch %d: %v", index, result.err)
		}
		if len(result.results) != len(result.items) {
			t.Fatalf("concurrent batch %d results=%d want %d", index, len(result.results), len(result.items))
		}
		for item, written := range result.results {
			if !written.Closed || written.Outcome != WholeFileCloseDurableClosed || written.Path != WholeFileClosePathCombined {
				t.Fatalf("concurrent batch %d item %d=%+v", index, item, written)
			}
			allBodies[written.File.Inode()] = result.items[item].Body
		}
	}
	for inode, body := range allBodies {
		publishCommitReadback(t, f.files, inode, body)
	}
	volumeGroups := 0
	for _, group := range f.groupSnapshot() {
		if placementVolumeOnlyGroup(group.payloads) {
			volumeGroups++
		}
	}
	if volumeGroups != len(outcomes) {
		t.Fatalf("concurrent prime ranges=%d want %d", volumeGroups, len(outcomes))
	}
}
