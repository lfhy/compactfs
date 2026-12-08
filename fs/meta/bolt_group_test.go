package meta

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
)

// TestBoltConcurrentSynchronousUpdatesShareCommits measures how many real
// bbolt commits a fixed set of concurrent synchronous Update callers produces.
// It has no latency or throughput assertion: the point is to keep the grouping
// behavior visible and to reject a regression where every caller commits alone.
func TestBoltConcurrentSynchronousUpdatesShareCommits(t *testing.T) {
	e, err := OpenBolt(filepath.Join(t.TempDir(), "metadata"), BoltOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	const writers, ops = 32, 20
	before := e.commitSeq.Load()
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			key := []byte{byte('a' + w%26)}
			for i := 0; i < ops; i++ {
				if err := e.Update(context.Background(), func(tx Tx) error {
					return tx.Put([]byte("group"), key, []byte{byte(i)})
				}); err != nil {
					errs <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	commits := e.commitSeq.Load() - before
	total := uint64(writers * ops)
	t.Logf("synchronous updates=%d commits=%d (%.3f commits/write)", total, commits, float64(commits)/float64(total))
	if commits == 0 || commits >= total {
		t.Fatalf("concurrent synchronous updates did not share any commit: %d/%d", commits, total)
	}
}
