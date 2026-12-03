package authority_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
)

type nativeWALRealSyncEngine struct {
	*meta.BoltEngine
	syncs     atomic.Uint64
	afterSync func()
}

func (e *nativeWALRealSyncEngine) Sync(ctx context.Context) error {
	if err := e.BoltEngine.Sync(ctx); err != nil {
		return err
	}
	e.syncs.Add(1)
	if e.afterSync != nil {
		e.afterSync()
	}
	return nil
}

// Real native ApplyReplication and real writerlease Stage own the same edges
// as production. This is a committed local FSM/reopen test, not a quorum test.
func TestNativeWALSuffixRealDomainsFailureAndReopen(t *testing.T) {
	for _, mode := range []string{"stage-malformed", "completion-rollback", "success"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			ctx := context.Background()
			cfg := cm.Config{Directory: filepath.Join(root, "authority"), ClusterID: "real-native-wal", NodeID: "a", PeerNodeID: "b", Incarnation: "real-generation", Epoch: 1, Role: cm.Leader, Weighted: true, Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1}
			open := func() (*cm.Authority, *replica.Engine, *nativeWALRealSyncEngine, *writerlease.Manager) {
				a, err := cm.Open(cfg)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = a.Close() })
				base, err := meta.OpenBolt(filepath.Join(root, "native.db"), meta.BoltOptions{SyncPolicy: meta.SyncAlways})
				if err != nil {
					t.Fatal(err)
				}
				native := &nativeWALRealSyncEngine{BoltEngine: base}
				e, err := replica.NewEngine(native, a, "namespace")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = e.Close() })
				leases, err := writerlease.New(a, 64)
				if err != nil {
					t.Fatal(err)
				}
				if err := a.RegisterNativeWALSuffix("namespace", writerlease.Domain); err != nil {
					t.Fatal(err)
				}
				return a, e, native, leases
			}
			a, e, native, leases := open()
			payload, err := e.PrepareReplication(ctx, func(tx meta.Tx) error { return tx.Put([]byte("real-native-wal"), []byte("created"), []byte("durable")) })
			if err != nil {
				t.Fatal(err)
			}
			requests := make([]writerlease.Request, 8)
			for i := range requests {
				requests[i] = writerlease.Request{NamespaceID: "test", FileID: uint64(i + 2), WriterID: "writer", SessionID: "session", HandleID: fmt.Sprintf("handle-%d", i), Start: 0, End: 1024, Exclusive: true, TTL: time.Minute}
			}
			plans, err := leases.PrepareAcquireBatch(ctx, requests)
			if err != nil {
				t.Fatal(err)
			}
			payloads := []cm.DomainPayload{{Domain: "namespace", Payload: payload}}
			for i, plan := range plans {
				if err := plan.Bind(uint64(i + 2)); err != nil {
					t.Fatal(err)
				}
				payloads = append(payloads, cm.DomainPayload{Domain: writerlease.Domain, Payload: plan.Payload()})
			}
			if mode == "stage-malformed" {
				payloads[1].Payload = []byte(`{"broken":`)
			}
			commands := cm.NativeWALSuffixCommandsForTest(t, a, payloads)
			fault := errors.New("completion rollback")
			if mode == "completion-rollback" {
				cm.NativeWALSuffixHooksForTest(a, func() error { return fault }, nil)
			}
			entered, release := make(chan struct{}), make(chan struct{})
			native.afterSync = func() { close(entered); <-release }
			type result struct {
				n   int
				err error
			}
			done := make(chan result, 1)
			go func() { n, err := cm.NativeWALSuffixApplyForTest(ctx, a, commands); done <- result{n, err} }()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("native Sync boundary was not reached")
			}
			// Native has really synced, but its Apply has not returned. No suffix
			// Stage/Publish or Authority Applied completion is allowed yet.
			state := leases.SnapshotState()
			status := a.Status()
			if state.Applied != 0 || len(state.Leases) != 0 || status.Applied != 0 || status.Last != 1 || !status.Pending {
				close(release)
				<-done
				t.Fatalf("early publication leases=%+v status=%+v", state, status)
			}
			close(release)
			r := <-done
			native.afterSync = nil
			state = leases.SnapshotState()
			status = a.Status()
			if native.syncs.Load() != 1 {
				t.Fatalf("native Sync=%d", native.syncs.Load())
			}
			if mode == "success" {
				if r.n != 9 || r.err != nil || state.Applied != 9 || len(state.Leases) != 8 || status.Applied != 9 || status.Pending {
					t.Fatalf("success=%+v leases=%+v status=%+v", r, state, status)
				}
			} else {
				if r.n != 1 || r.err == nil || state.Applied != 0 || len(state.Leases) != 0 || status.Applied != 1 || status.DomainApplied["namespace"] != 1 {
					t.Fatalf("failed prefix=%+v leases=%+v status=%+v", r, state, status)
				}
				if mode == "stage-malformed" && (status.Last != 9 || !status.Pending) {
					t.Fatalf("stage lost committed suffix: %+v", status)
				}
				if mode == "completion-rollback" && (!errors.Is(r.err, fault) || status.Last != 1 || status.Pending) {
					t.Fatalf("rollback lost prefix: %+v err=%v", status, r.err)
				}
			}
			if err := e.Close(); err != nil {
				t.Fatal(err)
			}
			if err := a.Close(); err != nil {
				t.Fatal(err)
			}
			a, e, native, leases = open()
			if err := a.ReplayDomain(ctx, writerlease.Domain); (mode == "stage-malformed") != (err != nil) {
				t.Fatalf("cold suffix replay err=%v mode=%s", err, mode)
			}
			marker, err := meta.ReadReplicatedSequence(ctx, native, "namespace")
			if err != nil || marker != 1 {
				t.Fatalf("cold native marker=%d err=%v", marker, err)
			}
			if mode == "stage-malformed" {
				if leases.SnapshotState().Applied != 0 || len(leases.SnapshotState().Leases) != 0 {
					t.Fatal("malformed cold suffix published lease")
				}
			} else {
				if n, err := cm.NativeWALSuffixApplyForTest(ctx, a, commands); err != nil || n != 9 {
					t.Fatalf("cold original replay prefix=%d err=%v", n, err)
				}
				if leases.SnapshotState().Applied != 9 || len(leases.SnapshotState().Leases) != 8 || native.syncs.Load() != 1 {
					t.Fatalf("cold replay state=%+v Sync=%d", leases.SnapshotState(), native.syncs.Load())
				}
			}
			if err := e.Close(); err != nil {
				t.Fatal(err)
			}
			if err := a.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
