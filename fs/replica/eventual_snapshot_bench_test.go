//go:build linux

package replica

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/meta"
)

// These benchmarks intentionally separate source preparation from the measured
// operation. Capture includes the Home Sync/View and canonical stream encoding;
// Install includes target validation, durable receipt, reopen and atomic
// publication. The RPC case includes capture, 1 MiB HMAC WebSocket chunks and
// receiver installation. Setup, temporary directory cleanup and process
// startup are outside the timer. Run with -benchtime=1x for a bounded cold
// recovery sample, or a larger -benchtime for in-process steady state.
func BenchmarkEventualSnapshotCapture(b *testing.B) {
	for _, kind := range []string{meta.EngineNative, meta.EngineBolt} {
		for _, records := range []int{1000, 10000, 50000} {
			b.Run(fmt.Sprintf("%s/%d", kind, records), func(b *testing.B) {
				home, config := benchmarkSnapshotHome(b, kind, records)
				defer home.Close()
				b.ReportAllocs()
				b.ResetTimer()
				var bytesWritten uint64
				for range b.N {
					info, err := home.CaptureMutationSnapshot(context.Background(), io.Discard, meta.MutationSnapshotLimits{})
					if err != nil {
						b.Fatal(err)
					}
					bytesWritten = info.Bytes
				}
				b.StopTimer()
				b.ReportMetric(float64(bytesWritten), "snapshot_bytes/op")
				elapsed := b.Elapsed()
				if elapsed > 0 {
					b.ReportMetric(float64(bytesWritten)*float64(b.N)/elapsed.Seconds()/(1<<20), "MiB/s")
					b.ReportMetric(elapsed.Seconds()*1e6/float64(b.N), "capture_us/op")
				}
				_ = config
			})
		}
	}
}

func BenchmarkEventualSnapshotInstall(b *testing.B) {
	for _, kind := range []string{meta.EngineNative, meta.EngineBolt} {
		for _, records := range []int{1000, 10000, 50000} {
			b.Run(fmt.Sprintf("%s/%d", kind, records), func(b *testing.B) {
				wire, info, config := benchmarkSnapshotWire(b, kind, records)
				root := b.TempDir()
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					path := filepath.Join(root, "destination-"+strconv.Itoa(i))
					result, err := meta.InstallMutationSnapshot(context.Background(), bytes.NewReader(wire), config, meta.Options{Path: path, Engine: kind}, meta.MutationSnapshotLimits{})
					if err != nil {
						b.Fatal(err)
					}
					if !result.Published || !result.Durable || result.Info != info {
						b.Fatalf("install result=%+v want published durable exact info", result)
					}
					b.StopTimer()
					if err := os.RemoveAll(path); err != nil {
						b.Fatal(err)
					}
					b.StartTimer()
				}
				b.StopTimer()
				b.ReportMetric(float64(info.Bytes), "snapshot_bytes/op")
				elapsed := b.Elapsed()
				if elapsed > 0 {
					b.ReportMetric(float64(info.Bytes)*float64(b.N)/elapsed.Seconds()/(1<<20), "MiB/s")
					b.ReportMetric(elapsed.Seconds()*1e6/float64(b.N), "install_us/op")
				}
			})
		}
	}
}

func BenchmarkEventualSnapshotRPC(b *testing.B) {
	for _, records := range []int{1000, 10000, 50000} {
		b.Run(strconv.Itoa(records), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			var bytesTransferred uint64
			for range b.N {
				b.StopTimer()
				fixture := newSnapshotBenchmarkFixture(b, records)
				b.StartTimer()
				sender, err := NewEventualSender(EventualSenderConfig{
					Outbox: fixture.outbox, Home: fixture.config, ReplicaID: "replica-b", Endpoint: fixture.server.URL,
					RPC:     cluster.RPCClientConfig{ClusterID: "snapshot-benchmark", NodeID: "meta-b", AccessKeyID: "source", SecretAccessKey: eventualTestSecret},
					Timeout: 30 * time.Second, SnapshotTimeout: 5 * time.Minute,
					CaptureSnapshot: fixture.capture,
				})
				if err != nil {
					b.Fatal(err)
				}
				progress, err := sender.ReplicateOnce(context.Background())
				if err != nil || !progress {
					b.StopTimer()
					_ = sender.Close()
					b.Fatal(progress, err)
				}
				if sender.config.CaptureSnapshot == nil {
					b.StopTimer()
					_ = sender.Close()
					b.Fatal("snapshot capture was not configured")
				}
				bytesTransferred = fixture.info.Bytes
				b.StopTimer()
				if err := sender.Close(); err != nil {
					b.Fatal(err)
				}
				fixture.close(b)
				b.StartTimer()
			}
			b.StopTimer()
			b.ReportMetric(float64(bytesTransferred), "snapshot_bytes/op")
			elapsed := b.Elapsed()
			if elapsed > 0 {
				b.ReportMetric(float64(bytesTransferred)*float64(b.N)/elapsed.Seconds()/(1<<20), "MiB/s")
				b.ReportMetric(elapsed.Seconds()*1e6/float64(b.N), "rpc_us/op")
			}
		})
	}
}

func benchmarkSnapshotHome(b *testing.B, kind string, records int) (*HomeEngine, meta.HomeConfig) {
	b.Helper()
	path := filepath.Join(b.TempDir(), "home")
	base, err := meta.Open(meta.Options{Path: path, Engine: kind, SyncPolicy: meta.SyncAlways})
	if err != nil {
		b.Fatal(err)
	}
	config := meta.HomeConfig{Domain: "namespace", HomeIncarnation: "bench-home", HomeEpoch: "bench-epoch", MaxPendingBytes: 256 << 20}
	home, err := NewHomeEngine(context.Background(), base, config)
	if err != nil {
		_ = base.Close()
		b.Fatal(err)
	}
	value := bytes.Repeat([]byte("v"), 128)
	err = home.Update(context.Background(), func(tx meta.Tx) error {
		for i := 0; i < records; i++ {
			key := []byte(fmt.Sprintf("k%08d", i))
			if err := tx.Put([]byte("snapshot-benchmark-values"), key, value); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		_ = home.Close()
		b.Fatal(err)
	}
	return home, config
}

func benchmarkSnapshotWire(b *testing.B, kind string, records int) ([]byte, meta.MutationSnapshotInfo, meta.HomeConfig) {
	b.Helper()
	home, config := benchmarkSnapshotHome(b, kind, records)
	defer home.Close()
	var wire bytes.Buffer
	info, err := home.CaptureMutationSnapshot(context.Background(), &wire, meta.MutationSnapshotLimits{})
	if err != nil {
		b.Fatal(err)
	}
	return wire.Bytes(), info, config
}

type snapshotBenchmarkFixture struct {
	config   meta.HomeConfig
	home     *HomeEngine
	outbox   *meta.Outbox
	store    *ReplicaStore
	receiver *EventualReceiver
	rpc      *cluster.RPCServer
	server   *httptest.Server
	info     meta.MutationSnapshotInfo
	capture  func(context.Context) (*EventualSnapshot, error)
}

func newSnapshotBenchmarkFixture(b *testing.B, records int) *snapshotBenchmarkFixture {
	b.Helper()
	root := b.TempDir()
	base, err := meta.Open(meta.Options{Path: filepath.Join(root, "home"), Engine: meta.EngineNative, SyncPolicy: meta.SyncAlways})
	if err != nil {
		b.Fatal(err)
	}
	config := meta.HomeConfig{Domain: "namespace", HomeIncarnation: "bench-home", HomeEpoch: "bench-epoch", MaxPendingBytes: 256 << 20}
	home, err := NewHomeEngine(context.Background(), base, config)
	if err != nil {
		_ = base.Close()
		b.Fatal(err)
	}
	value := bytes.Repeat([]byte("v"), 128)
	if err := home.Update(context.Background(), func(tx meta.Tx) error {
		for i := 0; i < records; i++ {
			if err := tx.Put([]byte("snapshot-benchmark-values"), []byte(fmt.Sprintf("k%08d", i)), value); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		_ = home.Close()
		b.Fatal(err)
	}
	outbox, err := meta.NewOutbox(home.Base(), config.Domain)
	if err != nil {
		_ = home.Close()
		b.Fatal(err)
	}
	events, err := outbox.Read(context.Background(), 0, 8)
	if err != nil || len(events) == 0 {
		_ = home.Close()
		b.Fatalf("benchmark events=%d err=%v", len(events), err)
	}
	last := events[len(events)-1]
	if err := outbox.Ack(context.Background(), "retention-peer", last.Sequence, last.Hash); err != nil {
		_ = home.Close()
		b.Fatal(err)
	}
	if _, err := outbox.Prune(context.Background(), last.Sequence, []string{"retention-peer"}, 8); err != nil {
		_ = home.Close()
		b.Fatal(err)
	}
	store, err := OpenReplicaStore(context.Background(), ReplicaStoreConfig{Options: meta.Options{Path: filepath.Join(root, "target"), Engine: meta.EngineNative}, Home: config})
	if err != nil {
		_ = home.Close()
		b.Fatal(err)
	}
	receiver, err := NewEventualReceiver(context.Background(), EventualReceiverConfig{Engine: store, ReplicaID: "replica-b", Home: config, SourcePrincipal: "home-a", Snapshot: &EventualSnapshotReceiverConfig{Store: store, Directory: root}})
	if err != nil {
		_ = store.Close()
		_ = home.Close()
		b.Fatal(err)
	}
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "snapshot-benchmark", NodeID: "meta-b", MaxMessageBytes: EventualRPCMessageBytes, Handler: receiver.HandleRPC, Keys: map[string]cluster.Identity{"source": {Principal: "home-a", SecretAccessKey: eventualTestSecret, Roles: []string{"meta"}}}})
	if err != nil {
		_ = receiver.Close()
		_ = store.Close()
		_ = home.Close()
		b.Fatal(err)
	}
	server := httptest.NewServer(rpc)
	fixture := &snapshotBenchmarkFixture{config: config, home: home, outbox: outbox, store: store, receiver: receiver, rpc: rpc, server: server}
	fixture.capture = func(ctx context.Context) (*EventualSnapshot, error) {
		var wire bytes.Buffer
		info, err := home.CaptureMutationSnapshot(ctx, &wire, meta.MutationSnapshotLimits{})
		if err != nil {
			return nil, err
		}
		fixture.info = info
		return &EventualSnapshot{Info: info, Reader: io.NopCloser(bytes.NewReader(wire.Bytes()))}, nil
	}
	return fixture
}

func (f *snapshotBenchmarkFixture) close(b *testing.B) {
	b.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := f.rpc.Close(ctx); err != nil {
		b.Fatal(err)
	}
	f.server.Close()
	if err := f.receiver.Close(); err != nil {
		b.Fatal(err)
	}
	if err := f.store.Close(); err != nil {
		b.Fatal(err)
	}
	if err := f.home.Close(); err != nil {
		b.Fatal(err)
	}
}
