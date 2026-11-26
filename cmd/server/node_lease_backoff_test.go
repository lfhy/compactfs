package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/lfhy/compactfs/utils/raft"
)

type nodeLeaseBackoffFixture struct {
	ctx       context.Context
	authority *cm.Authority
	lease     atomic.Int64
	held      atomic.Bool
	failed    chan struct{}
	expired   atomic.Int64
	probe     func() (int, string)
	data      *clusterdata.Server
}

// This fixture uses real authenticated registration RPC, a running single
// voter Authority, and the Data HTTP handler. Holding ViewBarrier reproduces
// the gate used by backup capture, without claiming a full backup or RF3 run.
func newNodeLeaseBackoffFixture(t *testing.T) *nodeLeaseBackoffFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	cfg, gate := nodeFailoverConfig(t)
	a, err := cm.Open(cm.Config{Directory: filepath.Join(t.TempDir(), "authority"), ClusterID: cfg.ClusterID,
		NodeID: "voter", PeerNodeID: "raft:lease-retry", Incarnation: cfg.Incarnation, Epoch: cfg.AuthEpoch,
		Role: cm.Follower, Weighted: true, ReplicationTimeout: time.Second})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	f := &nodeLeaseBackoffFixture{ctx: ctx, authority: a, failed: make(chan struct{}, 64)}
	var rpc *cluster.RPCServer
	var metaHTTP, dataHTTP *httptest.Server
	var done chan struct{}
	// Install ownership before any later constructor or assertion can fail.
	t.Cleanup(func() {
		cancel()
		if done != nil {
			<-done
		}
		if rpc != nil {
			stop, stopCancel := context.WithTimeout(context.Background(), time.Second)
			_ = rpc.Close(stop)
			stopCancel()
		}
		if metaHTTP != nil {
			metaHTTP.Close()
		}
		if dataHTTP != nil {
			dataHTTP.Close()
		}
		if f.data != nil {
			_ = f.data.Close()
		}
		_ = a.Close()
	})
	if err := a.StartWeightedRaft(ctx, raft.Config{ClusterID: "lease-retry", NodeID: "voter", Bootstrap: true,
		Members: []raft.Member{{ID: "voter", Weight: 1, Priority: 1}}, ElectionTimeout: 60 * time.Millisecond,
		HeartbeatInterval: 10 * time.Millisecond, RPCTimeout: 30 * time.Millisecond}, func(context.Context, cm.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	waitNodeCondition(t, func() bool { return a.Status().Active })
	registry, err := cluster.NewRegistry(500 * time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	rpc, err = cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: cfg.ClusterID, NodeID: cfg.MetaNodeID,
		Keys: map[string]cluster.Identity{cfg.AccessKeyID: {Principal: cfg.NodeID, SecretAccessKey: cfg.SecretAccessKey, Roles: []string{"node"}}},
		Handler: func(call context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
			if method != "node.register" && method != "node.heartbeat" {
				return nil, cluster.Error(cluster.CodePermissionDenied, "not a node lease operation")
			}
			if err := a.LeaderBarrier(call); err != nil {
				if f.held.Load() {
					select {
					case f.failed <- struct{}{}:
					default:
					}
				}
				return nil, cluster.Error(cluster.CodeUnavailable, "Meta is not quorum leader")
			}
			return registry.Handle(call, p, method, raw)
		}})
	if err != nil {
		t.Fatal(err)
	}
	metaHTTP = httptest.NewServer(rpc)
	cfg.MetaServer = metaHTTP.URL
	done = make(chan struct{})
	go func() {
		defer close(done)
		(&Command{action: "data", heartbeat: 30 * time.Millisecond}).registerNode(ctx, cfg,
			cluster.NodeRegistration{NodeID: cfg.NodeID, StorageIncarnation: "disk-1", Endpoints: []string{"http://127.0.0.1:7441"}}, &f.lease, gate, nil)
	}()
	objects, err := backend.NewLocal(filepath.Join(t.TempDir(), "objects"))
	if err != nil {
		t.Fatal(err)
	}
	f.data, err = clusterdata.NewServer(clusterdata.ServerConfig{NodeID: cfg.NodeID, StorageIncarnation: "disk-1", Backend: objects,
		Authorize: func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer) error {
			// The same lease check and verifier as runData, before body admission.
			if time.Now().UnixNano() >= f.lease.Load() {
				f.expired.Add(1)
				return cluster.Error(cluster.CodeUnavailable, "node lease expired")
			}
			return verifyDataRequest(gate.Authority(), r, op, tr)
		}, SignResponse: signDataResponse(gate.Authority())})
	if err != nil {
		t.Fatal(err)
	}
	dataHTTP = httptest.NewServer(f.data)
	descriptor, err := clusterdata.NewDescriptor(chunk.Hash([]byte("x")), 1, "raw", []byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	transfer := clusterdata.Transfer{Descriptor: descriptor, NodeID: cfg.NodeID, StorageIncarnation: "disk-1", UploadID: "upload", AttemptID: "attempt"}
	credential, err := gate.Authority().Issue("writer", cluster.Grant{TargetNodeID: cfg.NodeID, StorageIncarnation: "disk-1", Operation: string(clusterdata.Write),
		PlanID: "plan", UploadID: transfer.UploadID, AttemptID: transfer.AttemptID, Objects: []cluster.ObjectScope{clusterdata.TransferObject(transfer)}, Expires: time.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	f.probe = func() (int, string) {
		r, err := http.NewRequestWithContext(ctx, http.MethodHead, dataHTTP.URL+"/v1/data/"+descriptor.ObjectID, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := clusterdata.SetTransfer(r, transfer); err != nil {
			t.Fatal(err)
		}
		if err := cluster.SignRequest(r, credential, cluster.RequestScope{TargetNodeID: cfg.NodeID, Operation: string(clusterdata.Write), Object: clusterdata.TransferObject(transfer), RequestID: "probe"}); err != nil {
			t.Fatal(err)
		}
		response, err := dataHTTP.Client().Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		return response.StatusCode, response.Header.Get(clusterdata.AuthorizationCodeHeader)
	}
	waitNodeCondition(t, func() bool { return f.lease.Load() > time.Now().Add(350*time.Millisecond).UnixNano() })
	if status, code := f.probe(); status != http.StatusOK || code != "" {
		t.Fatalf("initial valid node lease rejected: status=%d auth_code=%q", status, code)
	}
	return f
}

func (f *nodeLeaseBackoffFixture) holdBarrier(t *testing.T) func() {
	t.Helper()
	ready, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		done <- f.authority.ViewBarrier(f.ctx, func(cm.Status) error {
			f.held.Store(true)
			close(ready)
			defer f.held.Store(false)
			select {
			case <-release:
				return nil
			case <-f.ctx.Done():
				return f.ctx.Err()
			}
		})
	}()
	select {
	case <-ready:
	case err := <-done:
		t.Fatalf("could not hold actual Authority ViewBarrier: %v", err)
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	var once sync.Once
	finish := func() {
		once.Do(func() {
			close(release)
			if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("barrier release: %v", err)
			}
		})
	}
	t.Cleanup(finish)
	return finish
}

func TestNodeRegistrationRecoversSingleBarrierTimeoutBeforeLeaseExpiry(t *testing.T) {
	f := newNodeLeaseBackoffFixture(t)
	release := f.holdBarrier(t)
	select {
	case <-f.failed:
	case <-f.ctx.Done():
		t.Fatal("heartbeat never timed out behind the actual Authority barrier")
	}
	// The registration loop is serial. After its blocked call failed, every
	// earlier ACK has been consumed; none can masquerade as a later renewal.
	oldExpiry := f.lease.Load()
	release()
	deadline := time.Unix(0, oldExpiry).Add(-40 * time.Millisecond)
	for f.lease.Load() <= oldExpiry && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if f.lease.Load() <= oldExpiry {
		// Preserve direct classification evidence for the old 1s backoff.
		time.Sleep(max(0, time.Until(time.Unix(0, oldExpiry).Add(10*time.Millisecond))))
		status, code := f.probe()
		t.Fatalf("released barrier did not renew before original 500ms expiry: status=%d auth_code=%q expired_rejections=%d", status, code, f.expired.Load())
	}
	if status, code := f.probe(); status != http.StatusOK || code != "" {
		t.Fatalf("renewed lease rejected: status=%d auth_code=%q", status, code)
	}
}

func TestNodeRegistrationStillRejectsDataWhileBarrierOutlivesLease(t *testing.T) {
	f := newNodeLeaseBackoffFixture(t)
	release := f.holdBarrier(t)
	select {
	case <-f.failed:
	case <-f.ctx.Done():
		t.Fatal("heartbeat never timed out behind the actual Authority barrier")
	}
	oldExpiry := f.lease.Load()
	time.Sleep(max(0, time.Until(time.Unix(0, oldExpiry).Add(10*time.Millisecond))))
	if status, code := f.probe(); status != http.StatusForbidden || code != cluster.CodeUnavailable || f.expired.Load() != 1 {
		t.Fatalf("expired node lease was not rejected: status=%d auth_code=%q expired_rejections=%d", status, code, f.expired.Load())
	}
	if f.lease.Load() != oldExpiry {
		t.Fatal("blocked registration extended a node lease without an ACK")
	}
	release()
	waitNodeCondition(t, func() bool { return f.lease.Load() > oldExpiry && time.Now().UnixNano() < f.lease.Load() })
	if status, code := f.probe(); status != http.StatusOK || code != "" {
		t.Fatalf("lease did not recover after barrier release: status=%d auth_code=%q", status, code)
	}
	if f.data.Stats().Puts != 0 {
		t.Fatal("HEAD diagnostics mutated the object backend")
	}
}
