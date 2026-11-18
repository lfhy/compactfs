package replica

import (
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
				sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
				eventsPerSecond := float64(samples) / total.Seconds()
				bytesPerSecond := eventsPerSecond * float64(payloadSize)
				t.Logf("engine=%s payload_bytes=%d samples=%d events/s=%.2f payload_bytes/s=%.0f p50=%s p95=%s p99=%s total=%s", kind, payloadSize, samples, eventsPerSecond, bytesPerSecond, formatLatency(percentile(latencies, 0.50)), formatLatency(percentile(latencies, 0.95)), formatLatency(percentile(latencies, 0.99)), total)
			})
		}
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
		return meta.Open(meta.Options{Path: filepath.Join(root, name), Engine: kind, SyncPolicy: meta.SyncAlways})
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
