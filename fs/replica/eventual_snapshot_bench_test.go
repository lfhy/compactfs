//go:build linux

package replica

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/meta"
)

// Source preparation and independent result validation are outside the timer.
// Capture/discard is the Home Sync/View, validation, encoding and XXH3 lower
// bound. Capture/spool additionally creates, writes, Syncs and rewinds a local
// temporary file, like the server's capture callback. Neither variant measures
// core quiescence or staged-data drain, and spool Sync happens after the Home
// capture gate is released; capture_us is not an application pause measurement.
// Install builds a fresh destination through meta.InstallMutationSnapshot.
// RPC uses a cold HMAC WebSocket connection and includes disk-spool capture,
// 1 MiB chunks, receiver spool Sync, ReplicaStore replacement and durable ACK.
// Fixture setup, independent full-KV checks and fixture cleanup are excluded.
// Snapshot Reader.Close and its owned temporary-file deletion are part of RPC.
// B/op reports total timed allocation, not peak RSS or live heap.
func BenchmarkEventualSnapshotCapture(b *testing.B) {
	for _, kind := range []string{meta.EngineNative, meta.EngineBolt} {
		for _, records := range []int{1000, 10000, 50000} {
			for _, destination := range []string{"discard", "spool"} {
				b.Run(fmt.Sprintf("%s/%d/%s", kind, records, destination), func(b *testing.B) {
					home, config := benchmarkSnapshotHome(b, kind, records)
					defer home.Close()
					spoolDirectory := b.TempDir()
					want, err := home.CaptureMutationSnapshot(context.Background(), io.Discard, meta.MutationSnapshotLimits{})
					if err != nil {
						b.Fatal(err)
					}
					verifySnapshotBenchmarkInfo(b, want, config, records)
					b.ReportAllocs()
					b.ResetTimer()
					for range b.N {
						var info meta.MutationSnapshotInfo
						var snapshot *EventualSnapshot
						if destination == "spool" {
							snapshot, err = captureSnapshotBenchmarkSpool(context.Background(), home, spoolDirectory)
							if snapshot != nil {
								info = snapshot.Info
							}
						} else {
							info, err = home.CaptureMutationSnapshot(context.Background(), io.Discard, meta.MutationSnapshotLimits{})
						}
						b.StopTimer()
						if err != nil {
							b.Fatal(err)
						}
						if info != want {
							b.Fatalf("capture info=%+v; want %+v", info, want)
						}
						if snapshot != nil {
							if err := snapshot.Reader.Close(); err != nil {
								b.Fatal(err)
							}
						}
						b.StartTimer()
					}
					b.StopTimer()
					b.ReportMetric(float64(want.Bytes), "snapshot_bytes/op")
					elapsed := b.Elapsed()
					if elapsed > 0 {
						b.ReportMetric(float64(want.Bytes)*float64(b.N)/elapsed.Seconds()/(1<<20), "MiB/s")
						b.ReportMetric(elapsed.Seconds()*1e6/float64(b.N), "capture_us/op")
					}
				})
			}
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
					options := meta.Options{Path: path, Engine: kind, SyncPolicy: meta.SyncInterval}
					result, err := meta.InstallMutationSnapshot(context.Background(), bytes.NewReader(wire), config, options, meta.MutationSnapshotLimits{})
					b.StopTimer()
					if err != nil {
						b.Fatal(err)
					}
					if !result.Published || !result.Durable || result.Info != info {
						b.Fatalf("install result=%+v want published durable exact info", result)
					}
					target, err := meta.Open(options)
					if err != nil {
						b.Fatal(err)
					}
					verifySnapshotBenchmarkReplica(b, target, info, records)
					if err := target.Close(); err != nil {
						b.Fatal(err)
					}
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
				b.StopTimer()
				if err != nil || !progress {
					_ = sender.Close()
					b.Fatal(progress, err)
				}
				if fixture.captures != 1 {
					b.Fatalf("snapshot captures=%d; want 1", fixture.captures)
				}
				verifySnapshotBenchmarkInfo(b, fixture.info, fixture.config, records)
				verifySnapshotBenchmarkReplica(b, fixture.store, fixture.info, records)
				cursor, err := fixture.outbox.AckCursor(context.Background(), "replica-b")
				if err != nil || cursor != fixture.info.Sequence {
					b.Fatalf("source ACK=%d err=%v; want %d", cursor, err, fixture.info.Sequence)
				}
				if pending, found, err := fixture.outbox.PendingSnapshot(context.Background(), "replica-b"); err != nil || found {
					b.Fatalf("unconfirmed source offer=%+v found=%t err=%v", pending, found, err)
				}
				if _, err := os.Lstat(fixture.spoolPath); !errors.Is(err, os.ErrNotExist) {
					b.Fatalf("source snapshot file not removed: %q err=%v", fixture.spoolPath, err)
				}
				bytesTransferred = fixture.info.Bytes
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
	base, err := meta.Open(meta.Options{Path: path, Engine: kind, SyncPolicy: meta.SyncInterval})
	if err != nil {
		b.Fatal(err)
	}
	config := meta.HomeConfig{Domain: "namespace", HomeIncarnation: "bench-home", HomeEpoch: "bench-epoch", MaxPendingBytes: 256 << 20}
	home, err := NewHomeEngine(context.Background(), base, config)
	if err != nil {
		_ = base.Close()
		b.Fatal(err)
	}
	err = home.Update(context.Background(), func(tx meta.Tx) error {
		for i := 0; i < records; i++ {
			if err := tx.Put([]byte(snapshotBenchmarkBucket), snapshotBenchmarkKey(i), snapshotBenchmarkValue(i)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		_ = home.Close()
		b.Fatal(err)
	}
	verifySnapshotBenchmarkValues(b, home, records)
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
	verifySnapshotBenchmarkInfo(b, info, config, records)
	return wire.Bytes(), info, config
}

type snapshotBenchmarkFixture struct {
	config    meta.HomeConfig
	home      *HomeEngine
	outbox    *meta.Outbox
	store     *ReplicaStore
	receiver  *EventualReceiver
	rpc       *cluster.RPCServer
	server    *httptest.Server
	info      meta.MutationSnapshotInfo
	capture   func(context.Context) (*EventualSnapshot, error)
	captures  int
	spoolPath string
}

func newSnapshotBenchmarkFixture(b *testing.B, records int) *snapshotBenchmarkFixture {
	b.Helper()
	root := b.TempDir()
	base, err := meta.Open(meta.Options{Path: filepath.Join(root, "home"), Engine: meta.EngineNative, SyncPolicy: meta.SyncInterval})
	if err != nil {
		b.Fatal(err)
	}
	config := meta.HomeConfig{Domain: "namespace", HomeIncarnation: "bench-home", HomeEpoch: "bench-epoch", MaxPendingBytes: 256 << 20}
	home, err := NewHomeEngine(context.Background(), base, config)
	if err != nil {
		_ = base.Close()
		b.Fatal(err)
	}
	if err := home.Update(context.Background(), func(tx meta.Tx) error {
		for i := 0; i < records; i++ {
			if err := tx.Put([]byte(snapshotBenchmarkBucket), snapshotBenchmarkKey(i), snapshotBenchmarkValue(i)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		_ = home.Close()
		b.Fatal(err)
	}
	verifySnapshotBenchmarkValues(b, home, records)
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
	store, err := OpenReplicaStore(context.Background(), ReplicaStoreConfig{Options: meta.Options{Path: filepath.Join(root, "target"), Engine: meta.EngineNative, SyncPolicy: meta.SyncInterval}, Home: config})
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
		snapshot, err := captureSnapshotBenchmarkSpool(ctx, home, root)
		if err != nil {
			return nil, err
		}
		fixture.captures++
		fixture.info = snapshot.Info
		fixture.spoolPath = snapshot.Reader.(*snapshotBenchmarkReader).file.Name()
		return snapshot, nil
	}
	return fixture
}

const snapshotBenchmarkBucket = "snapshot-benchmark-values"

func snapshotBenchmarkKey(index int) []byte {
	return []byte(fmt.Sprintf("k%08d", index))
}

// Distinct deterministic values let the untimed full scan detect missing,
// duplicated and misassigned records instead of accepting one repeated value.
func snapshotBenchmarkValue(index int) []byte {
	value := make([]byte, 128)
	for i := range value {
		value[i] = byte(uint64(index)*131 + uint64(i)*17)
	}
	binary.BigEndian.PutUint64(value[:8], uint64(index))
	return value
}

func verifySnapshotBenchmarkInfo(b *testing.B, info meta.MutationSnapshotInfo, config meta.HomeConfig, records int) {
	b.Helper()
	if err := info.Validate(); err != nil {
		b.Fatal(err)
	}
	if info.Domain != config.Domain || info.HomeIncarnation != config.HomeIncarnation || info.HomeEpoch != config.HomeEpoch || info.Sequence != 1 || info.Records != uint64(records) {
		b.Fatalf("snapshot info=%+v; want fixed Home sequence 1 and %d records", info, records)
	}
}

func verifySnapshotBenchmarkValues(b *testing.B, engine meta.Engine, records int) {
	b.Helper()
	err := engine.View(context.Background(), func(tx meta.ReadTx) error {
		seen := 0
		if err := tx.ForEach([]byte(snapshotBenchmarkBucket), nil, func(key, value []byte) error {
			if seen >= records || !bytes.Equal(key, snapshotBenchmarkKey(seen)) || !bytes.Equal(value, snapshotBenchmarkValue(seen)) {
				return fmt.Errorf("snapshot fixture mismatch at record %d: key=%q", seen, key)
			}
			seen++
			return nil
		}); err != nil {
			return err
		}
		if seen != records {
			return fmt.Errorf("snapshot fixture has %d records; want %d", seen, records)
		}
		return nil
	})
	if err != nil {
		b.Fatal(err)
	}
}

func verifySnapshotBenchmarkReplica(b *testing.B, engine meta.Engine, info meta.MutationSnapshotInfo, records int) {
	b.Helper()
	receipt, found, err := meta.ReadMutationSnapshotReceipt(context.Background(), engine, info.Domain)
	if err != nil || !found || receipt != info {
		b.Fatalf("target receipt=%+v found=%t err=%v; want %+v", receipt, found, err, info)
	}
	position, err := meta.ReadMutationPosition(context.Background(), engine, info.Domain)
	want := meta.MutationPosition{HomeIncarnation: info.HomeIncarnation, HomeEpoch: info.HomeEpoch, Sequence: info.Sequence}
	if err != nil || position != want {
		b.Fatalf("target position=%+v err=%v; want %+v", position, err, want)
	}
	verifySnapshotBenchmarkValues(b, engine, records)
}

// captureSnapshotBenchmarkSpool approximates the server's local spool path,
// without its file-service quiescence, maintenance serial or staging drain.
// The caller owns directory; success transfers only the newly created file to
// the returned reader. Reader.Close closes and removes that one owned file.
func captureSnapshotBenchmarkSpool(ctx context.Context, home *HomeEngine, directory string) (_ *EventualSnapshot, err error) {
	file, err := os.CreateTemp(directory, "snapshot-benchmark-image-*")
	if err != nil {
		return nil, err
	}
	transferred := false
	defer func() {
		if !transferred {
			err = errors.Join(err, file.Close(), os.Remove(file.Name()))
		}
	}()
	info, err := home.CaptureMutationSnapshot(ctx, file, meta.MutationSnapshotLimits{})
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := file.Sync(); err != nil {
		return nil, err
	}
	stat, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if stat.Size() < 0 || uint64(stat.Size()) != info.Bytes {
		return nil, fmt.Errorf("snapshot spool size=%d; want %d", stat.Size(), info.Bytes)
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	transferred = true
	return &EventualSnapshot{Info: info, Reader: &snapshotBenchmarkReader{file: file}}, nil
}

type snapshotBenchmarkReader struct {
	file *os.File
	once sync.Once
	err  error
}

func (r *snapshotBenchmarkReader) Read(p []byte) (int, error) { return r.file.Read(p) }

func (r *snapshotBenchmarkReader) Close() error {
	r.once.Do(func() {
		r.err = errors.Join(r.file.Close(), os.Remove(r.file.Name()))
	})
	return r.err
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
