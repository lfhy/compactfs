package clustermeta

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

// This benchmarks the consensus read fence, with actual persistent WALs and
// HTTP peers. It does not measure filesystem payload I/O or disk bandwidth.
func BenchmarkWeightedRaftLinearRead(b *testing.B) {
	for _, delay := range []time.Duration{0, 3 * time.Millisecond} {
		b.Run(fmt.Sprintf("rpc_rtt_%dms", delay/time.Millisecond), func(b *testing.B) {
			c := newWeightedHTTPCluster(b, []WeightedMember{{ID: "a", Weight: 1, Priority: 10}, {ID: "b", Weight: 1, Priority: 1}, {ID: "c", Weight: 1, Priority: 1}})
			c.mu.Lock()
			c.rpcDelay = delay
			c.mu.Unlock()
			leader := c.leader("a", "b", "c")
			logBytes := func() int64 {
				var size int64
				err := leader.db.View(func(tx *bolt.Tx) error {
					return tx.Bucket(weightedLogBucket).ForEach(func(k, v []byte) error { size += int64(len(k) + len(v)); return nil })
				})
				if err != nil {
					b.Fatal(err)
				}
				return size
			}
			beforeLog, beforeBytes := leader.Status().Last, logBytes()
			beforeFile, err := os.Stat(filepath.Join(leader.cfg.Directory, "weighted-raft.db"))
			if err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				err := leader.ReadBarrier(ctx)
				cancel()
				if err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			afterFile, err := os.Stat(filepath.Join(leader.cfg.Directory, "weighted-raft.db"))
			if err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(leader.Status().Last-beforeLog)/float64(b.N), "log-entries/op")
			b.ReportMetric(float64(logBytes()-beforeBytes)/float64(b.N), "log-bytes/op")
			b.ReportMetric(float64(afterFile.Size()-beforeFile.Size())/float64(b.N), "file-growth-B/op")
		})
	}
}
