package replica

import (
	"bytes"
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/meta"
)

// BenchmarkEventualReplicationRoundTrip measures one complete durable event:
// HomeEngine.Update, HMAC WebSocket status/apply, receiver Sync and sender ACK.
// The benchmark intentionally keeps the production sender and receiver on the
// path so that the result includes metadata serialization and both durability
// barriers. It is a local transport baseline; it does not represent a physical
// Gateway link. Set -benchtime explicitly when comparing hosts.
func BenchmarkEventualReplicationRoundTrip(b *testing.B) {
	for _, kind := range []string{meta.EngineNative, meta.EngineBolt} {
		for _, payloadSize := range []int{256, 4096, 65536} {
			name := fmt.Sprintf("%s/%d", kind, payloadSize)
			b.Run(name, func(b *testing.B) {
				fixture := newEventualPerfFixture(b, kind)
				sender := fixture.sender(b)
				payload := make([]byte, payloadSize)
				for i := 0; i < 4; i++ {
					if err := fixture.append(payload); err != nil {
						b.Fatal(err)
					}
					if progress, err := sender.ReplicateOnce(context.Background()); err != nil || !progress {
						b.Fatalf("warmup progress=%t error=%v", progress, err)
					}
				}
				b.ReportAllocs()
				b.SetBytes(int64(payloadSize))
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if err := fixture.append(payload); err != nil {
						b.Fatal(err)
					}
					if progress, err := sender.ReplicateOnce(context.Background()); err != nil || !progress {
						b.Fatalf("progress=%t error=%v", progress, err)
					}
				}
				b.StopTimer()
				fixture.verify(b, payload, uint64(b.N+4))
				seconds := b.Elapsed().Seconds()
				if seconds > 0 {
					b.ReportMetric(float64(b.N)/seconds, "events/s")
					b.ReportMetric(float64(b.N*payloadSize)/seconds, "payload-bytes/s")
				}
			})
		}
	}
}

// TestEventualReplicationLatency emits percentile data for the same complete
// event path as the benchmark. It is opt-in because a percentile run performs
// synchronous disk writes and should never lengthen the normal test suite.
//
//	COMPACTFS_EVENTUAL_PERF=1 go test ./fs/replica -run TestEventualReplicationLatency -v
//	COMPACTFS_EVENTUAL_PERF_SAMPLES=500 ...
func TestEventualReplicationLatency(t *testing.T) {
	if os.Getenv("COMPACTFS_EVENTUAL_PERF") != "1" {
		t.Skip("set COMPACTFS_EVENTUAL_PERF=1 to run the event replication measurement")
	}
	samples := 100
	if raw := os.Getenv("COMPACTFS_EVENTUAL_PERF_SAMPLES"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 10 {
			t.Fatalf("COMPACTFS_EVENTUAL_PERF_SAMPLES must be >= 10: %q", raw)
		}
		samples = value
	}
	for _, kind := range []string{meta.EngineNative, meta.EngineBolt} {
		for _, payloadSize := range []int{256, 4096, 65536} {
			t.Run(fmt.Sprintf("%s/%d", kind, payloadSize), func(t *testing.T) {
				fixture := newEventualPerfFixture(t, kind)
				sender := fixture.sender(t)
				payload := make([]byte, payloadSize)
				for i := 0; i < 8; i++ {
					if err := fixture.append(payload); err != nil {
						t.Fatal(err)
					}
					if progress, err := sender.ReplicateOnce(context.Background()); err != nil || !progress {
						t.Fatalf("warmup progress=%t error=%v", progress, err)
					}
				}
				latencies := make([]int64, samples)
				started := time.Now()
				for i := range latencies {
					one := time.Now()
					if err := fixture.append(payload); err != nil {
						t.Fatal(err)
					}
					if progress, err := sender.ReplicateOnce(context.Background()); err != nil || !progress {
						t.Fatalf("progress=%t error=%v", progress, err)
					}
					latencies[i] = time.Since(one).Nanoseconds()
				}
				total := time.Since(started)
				fixture.verify(t, payload, uint64(samples+8))
				sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
				eventsPerSecond := float64(samples) / total.Seconds()
				bytesPerSecond := eventsPerSecond * float64(payloadSize)
				t.Logf("engine=%s payload_bytes=%d samples=%d events/s=%.2f payload_bytes/s=%.0f p50=%s p95=%s p99=%s total=%s", kind, payloadSize, samples, eventsPerSecond, bytesPerSecond, formatLatency(percentile(latencies, 0.50)), formatLatency(percentile(latencies, 0.95)), formatLatency(percentile(latencies, 0.99)), total)
			})
		}
	}
}

// TestEventualBacklogDrain measures catch-up independently from Home generation.
// A single warm event establishes the HMAC WebSocket session, then 100 events
// are committed locally before timing starts. The measured path remains one
// ReplicateOnce call per event; it does not batch or overlap event delivery.
func TestEventualBacklogDrain(t *testing.T) {
	if os.Getenv("COMPACTFS_EVENTUAL_PERF") != "1" {
		t.Skip("set COMPACTFS_EVENTUAL_PERF=1 to run the backlog drain measurement")
	}
	const backlog = 100
	for _, payloadSize := range []int{256, 4096, 65536} {
		t.Run(strconv.Itoa(payloadSize), func(t *testing.T) {
			fixture := newEventualPerfFixture(t, meta.EngineNative)
			sender := fixture.sender(t)
			payload := bytes.Repeat([]byte{0x5a}, payloadSize)
			if err := fixture.append(payload); err != nil {
				t.Fatal(err)
			}
			if progress, err := sender.ReplicateOnce(context.Background()); err != nil || !progress {
				t.Fatalf("warmup progress=%t error=%v", progress, err)
			}
			for i := 0; i < backlog; i++ {
				if err := fixture.append(payload); err != nil {
					t.Fatal(err)
				}
			}
			before, err := fixture.outbox.State(context.Background())
			if err != nil || before.Head != backlog+1 || before.TrimmedThrough != 0 || before.Bytes == 0 {
				t.Fatalf("before drain outbox=%+v error=%v", before, err)
			}
			beforeAck, err := fixture.outbox.AckCursor(context.Background(), "replica-b")
			if err != nil || beforeAck != 1 {
				t.Fatalf("before drain ACK=%d want=1 error=%v", beforeAck, err)
			}
			latencies := make([]int64, backlog)
			started := time.Now()
			for i := range latencies {
				one := time.Now()
				if progress, err := sender.ReplicateOnce(context.Background()); err != nil || !progress {
					t.Fatalf("drain progress=%t error=%v", progress, err)
				}
				latencies[i] = time.Since(one).Nanoseconds()
			}
			elapsed := time.Since(started)
			fixture.verify(t, payload, backlog+1)
			after, err := fixture.outbox.State(context.Background())
			if err != nil || after != before {
				t.Fatalf("after drain outbox=%+v want=%+v error=%v", after, before, err)
			}
			afterAck, err := fixture.outbox.AckCursor(context.Background(), "replica-b")
			if err != nil || afterAck != backlog+1 {
				t.Fatalf("after drain ACK=%d want=%d error=%v", afterAck, backlog+1, err)
			}
			// This fixture has exactly one configured peer; prune only after its
			// exact durable cursor is verified, and keep pruning out of timing.
			pruned, err := fixture.outbox.Prune(context.Background(), after.Head, []string{"replica-b"}, backlog+1)
			if err != nil || pruned != after.Head {
				t.Fatalf("pruned through=%d want=%d error=%v", pruned, after.Head, err)
			}
			retained, err := fixture.outbox.State(context.Background())
			if err != nil || retained.Head != after.Head || retained.TrimmedThrough != after.Head || retained.Bytes != 0 {
				t.Fatalf("after prune outbox=%+v want head=trimmed=%d bytes=0 error=%v", retained, after.Head, err)
			}
			sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
			eventsPerSecond := float64(backlog) / elapsed.Seconds()
			t.Logf("engine=native payload_bytes=%d backlog=%d drain_events/s=%.2f payload_bytes/s=%.0f p50=%s p95=%s p99=%s drain=%s before_head=%d before_ack=%d before_bytes=%d after_head=%d after_ack=%d after_bytes=%d after_prune_bytes=%d", payloadSize, backlog, eventsPerSecond, eventsPerSecond*float64(payloadSize), formatLatency(percentile(latencies, 0.50)), formatLatency(percentile(latencies, 0.95)), formatLatency(percentile(latencies, 0.99)), elapsed, before.Head, beforeAck, before.Bytes, after.Head, afterAck, after.Bytes, retained.Bytes)
		})
	}
}

type eventualPerfFixture struct {
	config   meta.HomeConfig
	home     *HomeEngine
	outbox   *meta.Outbox
	target   meta.Engine
	receiver *EventualReceiver
	rpc      *cluster.RPCServer
	server   *httptest.Server
}

func newEventualPerfFixture(t testing.TB, kind string) *eventualPerfFixture {
	t.Helper()
	root := t.TempDir()
	config := meta.HomeConfig{Domain: "namespace", HomeIncarnation: "bench-home", HomeEpoch: "bench-epoch"}
	open := func(name string) (meta.Engine, error) {
		return meta.Open(meta.Options{Path: filepath.Join(root, name), Engine: kind, SyncPolicy: meta.SyncInterval})
	}
	base, err := open("home")
	if err != nil {
		t.Fatalf("open home: %v", err)
	}
	home, err := NewHomeEngine(context.Background(), base, config)
	if err != nil {
		_ = base.Close()
		t.Fatalf("new home: %v", err)
	}
	outbox, err := meta.NewOutbox(home.Base(), config.Domain)
	if err != nil {
		_ = home.Close()
		t.Fatalf("new outbox: %v", err)
	}
	target, err := open("target")
	if err != nil {
		_ = home.Close()
		t.Fatalf("open target: %v", err)
	}
	receiver, err := NewEventualReceiver(context.Background(), EventualReceiverConfig{Engine: target, ReplicaID: "replica-b", Home: config, SourcePrincipal: "home-a"})
	if err != nil {
		_ = target.Close()
		_ = home.Close()
		t.Fatalf("new receiver: %v", err)
	}
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: "eventual-benchmark", NodeID: "meta-b", MaxMessageBytes: EventualRPCMessageBytes,
		Handler: receiver.HandleRPC,
		Keys:    map[string]cluster.Identity{"source": {Principal: "home-a", SecretAccessKey: eventualTestSecret, Roles: []string{"meta"}}},
	})
	if err != nil {
		_ = receiver.Close()
		_ = target.Close()
		_ = home.Close()
		t.Fatalf("new rpc: %v", err)
	}
	server := httptest.NewServer(rpc)
	f := &eventualPerfFixture{config: config, home: home, outbox: outbox, target: target, receiver: receiver, rpc: rpc, server: server}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := f.rpc.Close(ctx); err != nil {
			t.Errorf("close rpc: %v", err)
		}
		f.server.Close()
		if err := f.receiver.Close(); err != nil {
			t.Errorf("close receiver: %v", err)
		}
		if err := f.target.Close(); err != nil {
			t.Errorf("close target: %v", err)
		}
		if err := f.home.Close(); err != nil {
			t.Errorf("close home: %v", err)
		}
	})
	return f
}

func (f *eventualPerfFixture) sender(t testing.TB) *EventualSender {
	t.Helper()
	sender, err := NewEventualSender(EventualSenderConfig{
		Outbox: f.outbox, Home: f.config, ReplicaID: "replica-b", Endpoint: f.server.URL,
		RPC:     cluster.RPCClientConfig{ClusterID: "eventual-benchmark", NodeID: "meta-b", AccessKeyID: "source", SecretAccessKey: eventualTestSecret},
		Timeout: 5 * time.Second, RetryInterval: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("new sender: %v", err)
	}
	t.Cleanup(func() { _ = sender.Close() })
	return sender
}

func (f *eventualPerfFixture) append(payload []byte) error {
	return f.home.Update(context.Background(), func(tx meta.Tx) error {
		return tx.Put([]byte("eventual-benchmark-values"), []byte("hot"), payload)
	})
}

// verify runs outside each measurement's timed window. An RPC success alone
// must not stand in for exact applied business data and durable stream cursors.
func (f *eventualPerfFixture) verify(t testing.TB, payload []byte, sequence uint64) {
	t.Helper()
	ctx := context.Background()
	if err := f.target.View(ctx, func(tx meta.ReadTx) error {
		value, err := tx.Get([]byte("eventual-benchmark-values"), []byte("hot"))
		if err != nil {
			return err
		}
		if !bytes.Equal(value, payload) {
			return fmt.Errorf("replica business value mismatch: got %d bytes, want %d", len(value), len(payload))
		}
		return nil
	}); err != nil {
		t.Fatalf("verify replica data: %v", err)
	}
	position, err := meta.ReadMutationPosition(ctx, f.target, f.config.Domain)
	if err != nil || position.Sequence != sequence || position.HomeIncarnation != f.config.HomeIncarnation || position.HomeEpoch != f.config.HomeEpoch {
		t.Fatalf("replica position=%+v want sequence=%d error=%v", position, sequence, err)
	}
	cursor, err := f.outbox.AckCursor(ctx, "replica-b")
	if err != nil || cursor != sequence {
		t.Fatalf("ACK cursor=%d want=%d error=%v", cursor, sequence, err)
	}
	state, err := f.outbox.State(ctx)
	if err != nil || state.Head != sequence || state.TrimmedThrough != 0 {
		t.Fatalf("outbox=%+v want head=%d untrimmed error=%v", state, sequence, err)
	}
}

func percentile(sorted []int64, quantile float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	index := int(float64(len(sorted)-1) * quantile)
	return time.Duration(sorted[index])
}

func formatLatency(value time.Duration) string {
	return value.Round(time.Microsecond).String()
}
