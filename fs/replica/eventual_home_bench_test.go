package replica

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
)

// BenchmarkEventualHomeCommit compares a durable base transaction with an
// eventual Home commit while no sender or remote peer exists. Both variants
// use the default SyncInterval policy and an explicit engine Sync boundary. The one hot
// business key stays fixed; Home's durable outbox intentionally grows because
// no event is acknowledged. Preparation, validation and cleanup are untimed.
// With GOMAXPROCS=8, serial has one caller and parallel has eight callers.
func BenchmarkEventualHomeCommit(b *testing.B) {
	for _, kind := range []string{meta.EngineNative, meta.EngineBolt} {
		for _, payloadSize := range []int{256, 4096} {
			for _, homeMode := range []bool{false, true} {
				for _, parallel := range []bool{false, true} {
					mode, concurrency := "base", "serial"
					if homeMode {
						mode = "home"
					}
					if parallel {
						concurrency = "parallel"
					}
					b.Run(fmt.Sprintf("%s/%d/%s/%s", kind, payloadSize, mode, concurrency), func(b *testing.B) {
						benchmarkEventualHomeCommit(b, kind, payloadSize, homeMode, parallel)
					})
				}
			}
		}
	}
}

func benchmarkEventualHomeCommit(b *testing.B, kind string, payloadSize int, homeMode, parallel bool) {
	b.Helper()
	ctx := context.Background()
	base, err := meta.Open(meta.Options{Path: filepath.Join(b.TempDir(), "metadata"), Engine: kind, SyncPolicy: meta.SyncInterval})
	if err != nil {
		b.Fatal(err)
	}
	config := meta.HomeConfig{Domain: "namespace", HomeIncarnation: "bench-home", HomeEpoch: "bench-epoch", MaxPendingBytes: 1 << 30}
	engine := base
	var home *HomeEngine
	if homeMode {
		home, err = NewHomeEngine(ctx, base, config)
		if err != nil {
			_ = base.Close()
			b.Fatal(err)
		}
		engine = home
	}
	b.Cleanup(func() {
		if err := engine.Close(); err != nil {
			b.Errorf("close metadata: %v", err)
		}
	})
	outbox, err := meta.NewOutbox(base, config.Domain)
	if err != nil {
		b.Fatal(err)
	}
	before, err := outbox.State(ctx)
	if err != nil || before != (meta.OutboxState{}) {
		b.Fatalf("initial outbox=%+v error=%v", before, err)
	}
	payload := bytes.Repeat([]byte{0x5a}, payloadSize)
	mutate := func(tx meta.Tx) error {
		return tx.Put([]byte("eventual-home-benchmark-values"), []byte("hot"), payload)
	}
	commit := func() error {
		if err := engine.Update(ctx, mutate); err != nil {
			return err
		}
		if homeMode {
			// Home.Update already performs the explicit local Sync barrier.
			return nil
		}
		return base.(meta.Syncer).Sync(ctx)
	}
	var completed atomic.Uint64
	var firstErr error
	var recordError sync.Once
	one := func() {
		if err := commit(); err != nil {
			recordError.Do(func() { firstErr = err })
			return
		}
		completed.Add(1)
	}
	b.ReportAllocs()
	b.SetBytes(int64(payloadSize))
	b.ResetTimer()
	if parallel {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				one()
			}
		})
	} else {
		for i := 0; i < b.N; i++ {
			one()
		}
	}
	b.StopTimer()
	if firstErr != nil || completed.Load() != uint64(b.N) {
		b.Fatalf("completed=%d want=%d error=%v", completed.Load(), b.N, firstErr)
	}
	if err := engine.View(ctx, func(tx meta.ReadTx) error {
		value, err := tx.Get([]byte("eventual-home-benchmark-values"), []byte("hot"))
		if err != nil {
			return err
		}
		if !bytes.Equal(value, payload) {
			return fmt.Errorf("business value mismatch: got %d bytes, want %d", len(value), len(payload))
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}
	state, err := outbox.State(ctx)
	if err != nil {
		b.Fatal(err)
	}
	cursor, err := outbox.AckCursor(ctx, "offline-peer")
	if err != nil || cursor != 0 {
		b.Fatalf("offline ACK cursor=%d error=%v", cursor, err)
	}
	if homeMode {
		position, err := home.Position(ctx)
		if err != nil || position.Sequence != uint64(b.N) || position.HomeIncarnation != config.HomeIncarnation || position.HomeEpoch != config.HomeEpoch {
			b.Fatalf("Home position=%+v want sequence=%d error=%v", position, b.N, err)
		}
		if state.Head != uint64(b.N) || state.TrimmedThrough != 0 || state.Bytes <= before.Bytes {
			b.Fatalf("outbox=%+v want head=%d, untrimmed, growing pending bytes", state, b.N)
		}
	} else if state != before {
		b.Fatalf("base transaction unexpectedly created outbox state: %+v", state)
	}
	pending := state.Bytes - before.Bytes
	b.ReportMetric(float64(pending), "pending-bytes")
	if b.N > 0 {
		b.ReportMetric(float64(pending)/float64(b.N), "pending-bytes/op")
	}
	if seconds := b.Elapsed().Seconds(); seconds > 0 {
		b.ReportMetric(float64(b.N)/seconds, "commits/s")
	}
}
