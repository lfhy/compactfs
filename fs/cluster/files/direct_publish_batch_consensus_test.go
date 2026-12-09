package files

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
	"github.com/lfhy/compactfs/utils/raft"
	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

// Three actual authenticated TCP/WebSocket weighted voters have independent
// Authority, namespace and placement databases. Three additional Data HTTP
// servers use Local backends and real request/response/receipt HMACs. Only the
// leader exposes Files. This is one-process mechanism evidence, not three
// product processes, a benchmark, cross-host or physical power-loss evidence.
//
// The Files package cannot access placement's private syncIndex hook. It counts
// successful original Store.Apply calls, explicit Store.ApplyBatch callbacks
// and actual native bbolt transactions. The exact native Sync count is covered
// by placement's own three-voter tests. The ordinary constructor keeps scalar
// native Apply; newNativeBatchConsensusFixture explicitly selects production's
// registered native range callback.
type cdcConsensusNode struct {
	a                   *cm.Authority
	store               *placement.Store
	engine              *replica.Engine
	leases              *writerlease.Manager
	directory           string
	index               string
	objects             atomic.Uint64
	nativeBatches       atomic.Uint64
	nativeBatchCommands atomic.Uint64
	nativeApplies       atomic.Uint64
	nativeNamespace     *cdcConsensusNativeEngine
}

// Count the original native namespace Sync method after its real return.
// The embedded Bolt engine still owns Update/Sync/Close and durable bytes.
// This does not count Bolt's internal synchronous Update separately.
type cdcConsensusNativeEngine struct {
	*meta.BoltEngine
	syncs atomic.Uint64
}

var (
	_ meta.Snapshotter  = (*cdcConsensusNativeEngine)(nil)
	_ meta.Barrier      = (*cdcConsensusNativeEngine)(nil)
	_ meta.AsyncUpdater = (*cdcConsensusNativeEngine)(nil)
)

func (e *cdcConsensusNativeEngine) Sync(ctx context.Context) error {
	if err := e.BoltEngine.Sync(ctx); err != nil {
		return err
	}
	e.syncs.Add(1)
	return nil
}

type cdcConsensusLink struct {
	mu     sync.Mutex
	client *cluster.RPCClient
}

type cdcConsensusGroup struct {
	first, last    uint64
	payloads       [][]byte
	raftTx         uint64
	nativeTx       map[string]uint64
	authorityTx    map[string]uint64
	namespaceTx    map[string]uint64
	namespaceSyncs map[string]uint64
	namespace      uint64
}

type cdcConsensusFixture struct {
	ctx            context.Context
	cancel         context.CancelFunc
	files          *directFixture
	core           *core.FileSystem
	namespace      *meta.Namespace
	nodes          map[string]*cdcConsensusNode
	links          map[string]*cdcConsensusLink
	rpcs           map[string]*cluster.RPCServer
	servers        map[string]*httptest.Server
	dataHTTP       []*httptest.Server
	allowNamespace bool
	data           map[string]*clusterdata.Server
	local          map[string]*backend.Local
	client         *clusterdata.Client
	groupsMu       sync.Mutex
	groups         []cdcConsensusGroup
	dataPuts       atomic.Int64
	once           sync.Once
}

const cdcConsensusSecret = "cdc-consensus-test-secret-at-least-32-bytes-"

func newCDCConsensusFixture(t testing.TB, batch bool) *cdcConsensusFixture {
	t.Helper()
	return newConsensusFixture(t, true, batch, false, nil)
}

// newConsensusFixture builds the same three authenticated voters. cdc selects
// the FastCDC format; allowNamespace admits one in-range namespace command so a
// combined placement+mapping publication can be observed as one Raft group.
func newConsensusFixture(t testing.TB, cdc, batch, allowNamespace bool, configureServer func(*ServerConfig)) *cdcConsensusFixture {
	t.Helper()
	return newConsensusFixtureMode(t, cdc, batch, allowNamespace, false, configureServer)
}

// newNativeBatchConsensusFixture preserves the ordinary fixture's topology and
// original commands but explicitly registers placement's production native
// ApplyBatch edge. Existing scalar fixtures keep their per-command semantics.
func newNativeBatchConsensusFixture(t testing.TB, cdc, batch, allowNamespace bool, configureServer func(*ServerConfig)) *cdcConsensusFixture {
	t.Helper()
	return newConsensusFixtureMode(t, cdc, batch, allowNamespace, true, configureServer)
}

type cdcConsensusNodeHooks struct {
	AfterLeaseRegistration func(string, *cdcConsensusNode)
	BeforeNativeBatch      func(string, *cdcConsensusNode, []cm.BatchCommand)
	AfterNativeBatch       func(string, *cdcConsensusNode, []cm.BatchCommand)
}

func newConsensusFixtureMode(t testing.TB, cdc, batch, allowNamespace, nativeBatch bool, configureServer func(*ServerConfig)) *cdcConsensusFixture {
	t.Helper()
	// Register TempDir cleanup before any owner cleanup, including early fatal paths.
	return newConsensusFixtureAtRoot(t, t.TempDir(), true, cdc, batch, allowNamespace, nativeBatch, cdcConsensusNodeHooks{}, configureServer)
}

// newConsensusFixtureAtRoot owns all services but borrows root. Reopen never
// provisions voting identity or replaces the original durable databases. Hooks
// observe only the public native callback edges, not Store's internal Tx/Sync.
func newConsensusFixtureAtRoot(t testing.TB, root string, fresh, cdc, batch, allowNamespace, nativeBatch bool, hooks cdcConsensusNodeHooks, configureServer func(*ServerConfig)) *cdcConsensusFixture {
	t.Helper()
	return newConsensusFixtureAtRootWithNativeRange(t, root, fresh, cdc, batch, allowNamespace, nativeBatch, false, hooks, configureServer)
}

// nativeRange independently opts into the production placement->namespace
// Authority journal grouping. All original constructors retain old prefixes.
// cdcConsensusFixtureTimeout bounds the in-process fixture's request context.
// Benchmarks may raise it for a deliberately saturated concurrency cell; tests
// keep the default so a stuck fixture still fails promptly.
var cdcConsensusFixtureTimeout = 30 * time.Second

// cdcConsensusDataConcurrency overrides the fixture's Data operation slots.
// Zero keeps the production default so ordinary tests exercise it; the
// concurrent whole-file matrix raises it deliberately so Data capacity is not
// the measured variable.
var cdcConsensusDataConcurrency int

// cdcConsensusLeaseCapacity overrides the fixture writer-lease bound. The
// ordinary fixture keeps 64 to fail fast; the concurrent whole-file matrix uses
// the production 4096 so the matrix measures lanes, not the test shortcut.
var cdcConsensusLeaseCapacity = 64

// cdcConsensusMaxPlans raises the fixture Files plan budget for a matrix that
// deliberately exceeds the production default of 64 live plans.
var cdcConsensusMaxPlans int

// cdcConsensusDataVolumeObjects/Slots override the fixture placement volume
// geometry. Production defaults are 64 objects and 64 slots; tests keep the
// historical single-slot 256-object fixture unless a matrix opts in.
var cdcConsensusDataVolumeObjects = 256
var cdcConsensusDataVolumeSlots = 1

func newConsensusFixtureAtRootWithNativeRange(t testing.TB, root string, fresh, cdc, batch, allowNamespace, nativeBatch, nativeRange bool, hooks cdcConsensusNodeHooks, configureServer func(*ServerConfig)) *cdcConsensusFixture {
	t.Helper()
	if nativeRange && !nativeBatch {
		t.Fatal("native range requires explicit native placement batching")
	}
	if root == "" {
		t.Fatal("consensus fixture root required")
	}
	if !fresh {
		for _, id := range []string{"a", "b", "c"} {
			for _, name := range []string{"authority.db", "native.db", "placement.db", filepath.Join("raft", "weighted-raft.db")} {
				path := filepath.Join(root, id, name)
				info, err := os.Stat(path)
				if err != nil || !info.Mode().IsRegular() {
					t.Fatalf("reopen requires original regular state %s: %v", path, err)
				}
			}
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), cdcConsensusFixtureTimeout)
	f := &cdcConsensusFixture{ctx: ctx, cancel: cancel, nodes: map[string]*cdcConsensusNode{},
		links: map[string]*cdcConsensusLink{}, rpcs: map[string]*cluster.RPCServer{},
		servers: map[string]*httptest.Server{}, data: map[string]*clusterdata.Server{}, local: map[string]*backend.Local{},
		allowNamespace: allowNamespace}
	// Register before partial construction. All listeners/owners are recorded
	// before the next fallible step and joined before their stores are closed.
	t.Cleanup(func() { f.close(t) })
	f.files = newDirectFixtureConfigured(t, cdc, func(cfg *ServerConfig) {
		members := f.makeData(t, cfg, root)
		var err error
		f.client, err = clusterdata.NewClient(clusterdata.ClientConfig{
			Authorize: func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer) error {
				credentials, err := cfg.Authority.Issue("meta", cluster.Grant{TargetNodeID: tr.NodeID,
					StorageIncarnation: tr.StorageIncarnation, Operation: string(op), PlanID: "meta",
					UploadID: tr.UploadID, AttemptID: tr.AttemptID, Objects: []cluster.ObjectScope{clusterdata.TransferObject(tr)}, Expires: time.Now().Add(time.Minute)})
				if err != nil {
					return err
				}
				return cluster.SignRequest(r, credentials, cluster.RequestScope{TargetNodeID: tr.NodeID,
					Operation: string(op), Object: clusterdata.TransferObject(tr), RequestID: "cdc-consensus"})
			},
			VerifyReceipt: func(r clusterdata.Receipt) error {
				return cluster.VerifyReceipt(cfg.DataKeys[r.NodeID].ReceiptKey, clusterdata.ReceiptBytes(r), r.Signature)
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		// Preserve the single electable candidate for cold-reopen coverage;
		// this configuration uses local-first Raft append and two WAL writes.
		raftMembers := []raft.Member{{ID: "a", Weight: 1, Priority: 100}, {ID: "b", Weight: 1}, {ID: "c", Weight: 1}}
		identities := map[string]cluster.Identity{}
		for _, member := range raftMembers {
			id := member.ID
			identities[id+"-ak"] = cluster.Identity{Principal: id, SecretAccessKey: cdcConsensusSecret + id, Roles: []string{"meta"}}
			n := &cdcConsensusNode{directory: filepath.Join(root, id), index: filepath.Join(root, id, "placement.db")}
			f.nodes[id] = n
			n.a, err = cm.Open(cm.Config{Directory: n.directory, ClusterID: "cdc-consensus", NodeID: id,
				PeerNodeID: "raft:cdc-consensus", Incarnation: "generation", Epoch: 1, Role: cm.Follower, Weighted: true, ReplicationTimeout: 3 * time.Second})
			if err != nil {
				t.Fatal(err)
			}
			n.store, err = placement.Open(placement.Config{Path: n.index, Nodes: func() []placement.Member { return members }, Client: f.client,
				MaxObjectBytes: 64 << 10, DataVolumeBytes: 4 << 20, DataVolumeObjects: cdcConsensusDataVolumeObjects, DataVolumeSlots: cdcConsensusDataVolumeSlots})
			if err != nil {
				t.Fatal(err)
			}
			countObject := func(payload []byte) error {
				var mutation struct {
					Record *placement.Record `json:"record"`
				}
				if err := json.Unmarshal(payload, &mutation); err != nil {
					return err
				}
				if mutation.Record != nil {
					n.objects.Add(1)
				}
				return nil
			}
			apply := func(call context.Context, seq uint64, payload []byte) error {
				if err := n.store.Apply(call, seq, payload); err != nil {
					return err
				}
				n.nativeApplies.Add(1)
				return countObject(payload)
			}
			if nativeBatch {
				err = n.a.RegisterNativeBatch("placement", apply, func(call context.Context, commands []cm.BatchCommand) error {
					n.nativeBatches.Add(1)
					if hooks.BeforeNativeBatch != nil {
						hooks.BeforeNativeBatch(id, n, commands)
					}
					if err := n.store.ApplyBatch(call, commands); err != nil {
						return err
					}
					if hooks.AfterNativeBatch != nil {
						hooks.AfterNativeBatch(id, n, commands)
					}
					n.nativeBatchCommands.Add(uint64(len(commands)))
					for _, command := range commands {
						if err := countObject(command.Payload); err != nil {
							return err
						}
					}
					return nil
				})
			} else {
				err = n.a.Register("placement", apply)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := n.a.RegisterWatermark("placement", n.store.AppliedSequence); err != nil {
				t.Fatal(err)
			}
			n.store.SetCommitter(func(call context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
				before, err := f.retryCut(n)
				if err != nil {
					return err
				}
				var payload []byte
				result, err := n.a.Transact(call, "placement", func(call context.Context, seq uint64) ([]byte, error) {
					value, err := prepare(call, seq)
					payload = append([]byte(nil), value...)
					return value, err
				})
				if err != nil {
					return err
				}
				var mutation struct {
					Record *placement.Record `json:"record"`
				}
				if err := json.Unmarshal(payload, &mutation); err != nil {
					return err
				}
				if mutation.Record != nil {
					return f.recordGroup(n, before, result.Sequence, [][]byte{payload})
				}
				return nil
			})
			if batch {
				n.store.SetBatchCommitter(func(call context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) error {
					before, err := f.retryCut(n)
					if err != nil {
						return err
					}
					var payloads [][]byte
					results, err := n.a.TransactBatch(call, func(call context.Context, seq uint64) ([]cm.DomainPayload, error) {
						values, err := prepare(call, seq)
						if err != nil {
							return nil, err
						}
						for _, value := range values {
							payloads = append(payloads, append([]byte(nil), value.Payload...))
						}
						return values, nil
					})
					if err != nil {
						return err
					}
					if len(results) != len(payloads) || len(results) == 0 {
						return fmt.Errorf("incomplete publication range")
					}
					return f.recordGroup(n, before, results[0].Sequence, payloads)
				})
			}
			base, err := meta.OpenBolt(filepath.Join(n.directory, "native.db"), meta.BoltOptions{SyncPolicy: meta.SyncAlways})
			if err != nil {
				t.Fatal(err)
			}
			n.nativeNamespace = &cdcConsensusNativeEngine{BoltEngine: base}
			n.engine, err = replica.NewEngine(n.nativeNamespace, n.a, "namespace")
			if err != nil {
				_ = base.Close()
				t.Fatal(err)
			}
			if nativeRange {
				if err := n.a.RegisterNativeRange("placement", "namespace"); err != nil {
					t.Fatal(err)
				}
			}
			n.leases, err = writerlease.New(n.a, cdcConsensusLeaseCapacity)
			if err != nil {
				t.Fatal(err)
			}
			if hooks.AfterLeaseRegistration != nil {
				hooks.AfterLeaseRegistration(id, n)
			}
		}
		for _, member := range raftMembers {
			id := member.ID
			rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "cdc-consensus", NodeID: "meta", Keys: identities, Handler: f.nodes[id].a.HandleRPC})
			if err != nil {
				t.Fatal(err)
			}
			f.rpcs[id], f.servers[id] = rpc, httptest.NewServer(rpc)
			for _, other := range raftMembers {
				if id != other.ID {
					f.links[id+":"+other.ID] = &cdcConsensusLink{}
				}
			}
		}
		for _, member := range raftMembers {
			id := member.ID
			consensus := raft.Config{Directory: filepath.Join(f.nodes[id].directory, "raft"), ClusterID: "cdc-raft", NodeID: id, Members: raftMembers,
				ElectionTimeout: 300 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 200 * time.Millisecond,
				Call: func(call context.Context, target string, request raft.Request) (raft.Response, error) {
					return f.call(call, id, target, request)
				}}
			if fresh {
				if err := raft.Initialize(consensus); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.nodes[id].a.StartWeightedRaft(ctx, consensus, func(context.Context, cm.Status) error { return nil }); err != nil {
				t.Fatal(err)
			}
		}
		if err := f.wait(func() bool { return f.nodes["a"].a.Status().Active }); err != nil {
			t.Fatal(err)
		}
		leader := f.nodes["a"]
		if _, err := leader.leases.FenceAll(ctx, "activate CDC consensus Files"); err != nil {
			t.Fatal(err)
		}
		f.namespace, err = meta.OpenNamespace(ctx, leader.engine)
		if err != nil {
			t.Fatal(err)
		}
		encoder, _ := chunk.CPUCodec("raw")
		policy := chunk.ChunkingOptions{}
		if cdc {
			policy = chunk.ChunkingOptions{Mode: chunk.FastCDC, MinSize: 4 << 10, AvgSize: 16 << 10, MaxSize: 32 << 10}
		}
		f.core, err = core.New(core.Config{Namespace: f.namespace, Chunks: &chunk.Store{Backend: leader.store, Codec: encoder, Chunking: policy},
			ChunkSize: 64 << 10, Chunking: policy, Workers: 1, WriteQueue: 4})
		if err != nil {
			t.Fatal(err)
		}
		cfg.FileSystem, cfg.Store, cfg.Gate = f.core, leader.store, leader.a.Check
		cfg.Leases, cfg.RequireDurableLeases = leader.leases, true
		cfg.CreateLeaseBatch = func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) ([]cm.Result, error) {
			consensus := leader.a
			for _, n := range f.nodes {
				if n.a.Status().Role == "leader" {
					consensus = n.a
					break
				}
			}
			node := f.nodes["a"]
			for _, n := range f.nodes {
				if n.a == consensus {
					node = n
					break
				}
			}
			before, err := f.retryCut(node)
			if err != nil {
				return nil, err
			}
			var payloads [][]byte
			results, err := consensus.TransactBatch(ctx, func(call context.Context, first uint64) ([]cm.DomainPayload, error) {
				commands, err := prepare(call, first)
				if err != nil {
					return nil, err
				}
				for _, command := range commands {
					payloads = append(payloads, append([]byte(nil), command.Payload...))
				}
				return commands, nil
			})
			if err != nil {
				return results, err
			}
			if len(results) != len(payloads) || len(results) == 0 {
				return results, fmt.Errorf("incomplete create-with-lease range")
			}
			return results, f.recordGroup(node, before, results[0].Sequence, payloads)
		}
		if configureServer != nil {
			configureServer(cfg)
		}
	}, "raw")
	f.files.core = f.core
	return f
}

func (f *cdcConsensusFixture) makeData(t testing.TB, cfg *ServerConfig, root string) []placement.Member {
	t.Helper()
	var members []placement.Member
	for _, id := range []string{"d0", "d1", "d2"} {
		local, err := backend.NewLocal(filepath.Join(root, id, "objects"))
		if err != nil {
			t.Fatal(err)
		}
		f.local[id] = local
		key := cfg.DataKeys[id]
		server, err := clusterdata.NewServer(clusterdata.ServerConfig{NodeID: id, StorageIncarnation: "disk", Backend: local, MaxConcurrent: cdcConsensusDataConcurrency,
			StagingDir: filepath.Join(root, id, "staging"), MaintenancePath: filepath.Join(root, id, "inventory.db"),
			Guard: func(_ context.Context, fn func() error) error { return fn() },
			Authorize: func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer) error {
				_, err := cfg.Authority.VerifyRequest(r, tr.NodeID, string(op), clusterdata.TransferObject(tr))
				return err
			},
			SignReceipt: func(r clusterdata.Receipt) (string, error) {
				if _, err := local.Stat(context.Background(), clusterdata.ObjectKey(r.Descriptor)); err != nil {
					return "", err
				}
				return cluster.SignReceipt(key.ReceiptKey, clusterdata.ReceiptBytes(r)), nil
			},
			SignResponse: func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer, h http.Header) error {
				_, secret, err := cfg.Authority.VerifyCredentials(r.Header.Get(cluster.HeaderAccessKey), r.Header.Get(cluster.HeaderSecurityToken), id)
				if err != nil {
					return err
				}
				h.Set(clusterdata.ResponseSignatureHeader, cluster.SignResponseProof(secret, clusterdata.ResponseProof(r, op, tr, h, http.StatusOK)))
				return nil
			}})
		if err != nil {
			t.Fatal(err)
		}
		f.data[id] = server
		h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut {
				f.dataPuts.Add(1)
			}
			server.ServeHTTP(w, r)
		}))
		f.dataHTTP = append(f.dataHTTP, h)
		members = append(members, placement.Member{NodeID: id, StorageIncarnation: "disk", Endpoints: []string{h.URL}, Healthy: true})
	}
	return members
}

func (f *cdcConsensusFixture) call(ctx context.Context, from, target string, request raft.Request) (raft.Response, error) {
	link := f.links[from+":"+target]
	link.mu.Lock()
	defer link.mu.Unlock()
	if link.client == nil {
		client, err := cluster.DialRPC(ctx, f.servers[target].URL, cluster.RPCClientConfig{ClusterID: "cdc-consensus", NodeID: "meta", AccessKeyID: from + "-ak", SecretAccessKey: cdcConsensusSecret + from})
		if err != nil {
			return raft.Response{}, err
		}
		link.client = client
	}
	var response raft.Response
	err := link.client.Call(ctx, "authority.raft", request, &response)
	if err != nil {
		select {
		case <-link.client.Done():
			link.client = nil
		default:
		}
	}
	return response, err
}

func (f *cdcConsensusFixture) wait(ready func() bool) error {
	ctx, cancel := context.WithTimeout(f.ctx, 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for !ready() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
	return nil
}

type cdcConsensusCut struct {
	term, raft      uint64
	native          map[string]uint64
	authority       map[string]uint64
	namespaceNative map[string]uint64
	namespaceSyncs  map[string]uint64
	namespace       uint64
}

func (f *cdcConsensusFixture) cut(leader *cdcConsensusNode) (cdcConsensusCut, error) {
	state := leader.a.Status()
	if err := f.wait(func() bool {
		for _, n := range f.nodes {
			// Concurrent ranges can advance another member past the sampled
			// target while this wait runs. Applied is monotonic, so "at least"
			// is the stable condition; equality would never settle under load.
			if n.a.Status().Applied < state.Applied {
				return false
			}
		}
		return true
	}); err != nil {
		return cdcConsensusCut{}, err
	}
	cut := cdcConsensusCut{term: state.Term, native: make(map[string]uint64), authority: make(map[string]uint64), namespaceNative: make(map[string]uint64), namespaceSyncs: make(map[string]uint64), namespace: state.DomainApplied["namespace"]}
	var err error
	cut.raft, err = cdcConsensusTxID(filepath.Join(leader.directory, "raft", "weighted-raft.db"))
	if err != nil {
		return cut, err
	}
	for id, n := range f.nodes {
		cut.authority[id], err = cdcConsensusTxID(filepath.Join(n.directory, "authority.db"))
		if err != nil {
			return cut, err
		}
		cut.namespaceNative[id], err = cdcConsensusTxID(filepath.Join(n.directory, "native.db"))
		if err != nil {
			return cut, err
		}
		cut.namespaceSyncs[id] = n.nativeNamespace.syncs.Load()
		cut.native[id], err = cdcConsensusTxID(n.index)
		if err != nil {
			return cut, err
		}
	}
	return cut, nil
}

// retryCut tolerates the raw page reads racing concurrent bbolt commits. The
// group accounting is diagnostic, so a transient torn page must not turn an
// already committed ordered range into an indeterminate client outcome.
func (f *cdcConsensusFixture) retryCut(leader *cdcConsensusNode) (cdcConsensusCut, error) {
	var lastErr error
	for attempt := 0; attempt < 50; attempt++ {
		cut, err := f.cut(leader)
		if err == nil {
			return cut, nil
		}
		lastErr = err
		select {
		case <-f.ctx.Done():
			return cdcConsensusCut{}, lastErr
		case <-time.After(2 * time.Millisecond):
		}
	}
	return cdcConsensusCut{}, lastErr
}

func (f *cdcConsensusFixture) recordGroup(leader *cdcConsensusNode, before cdcConsensusCut, first uint64, payloads [][]byte) error {
	last := first + uint64(len(payloads)) - 1
	if err := f.wait(func() bool {
		for _, n := range f.nodes {
			if n.a.Status().Applied < last {
				return false
			}
		}
		return true
	}); err != nil {
		return err
	}
	after, err := f.retryCut(leader)
	if err != nil {
		return err
	}
	if before.term != after.term || (before.namespace != after.namespace && !f.allowNamespace) {
		return fmt.Errorf("unrelated term/namespace changed within publication group")
	}
	group := cdcConsensusGroup{first: first, last: last, payloads: payloads, raftTx: after.raft - before.raft, nativeTx: map[string]uint64{}, authorityTx: map[string]uint64{}, namespaceTx: map[string]uint64{}, namespaceSyncs: map[string]uint64{}, namespace: after.namespace - before.namespace}
	for id := range f.nodes {
		group.nativeTx[id] = after.native[id] - before.native[id]
		group.authorityTx[id] = after.authority[id] - before.authority[id]
		group.namespaceTx[id] = after.namespaceNative[id] - before.namespaceNative[id]
		group.namespaceSyncs[id] = after.namespaceSyncs[id] - before.namespaceSyncs[id]
	}
	f.groupsMu.Lock()
	f.groups = append(f.groups, group)
	f.groupsMu.Unlock()
	return nil
}

func (f *cdcConsensusFixture) groupSnapshot() []cdcConsensusGroup {
	f.groupsMu.Lock()
	defer f.groupsMu.Unlock()
	return append([]cdcConsensusGroup(nil), f.groups...)
}

func (f *cdcConsensusFixture) close(t testing.TB) {
	t.Helper()
	f.once.Do(func() {
		if f.files != nil {
			_ = f.files.client.Close()
			_ = f.files.peer.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := f.files.server.Close(ctx); err != nil {
				t.Error(err)
			}
			cancel()
		}
		if f.core != nil {
			if err := f.core.Close(); err != nil {
				t.Error(err)
			}
		}
		f.cancel()
		for _, n := range f.nodes {
			if n.a != nil {
				if err := n.a.Close(); err != nil {
					t.Error(err)
				}
			}
		}
		for _, link := range f.links {
			link.mu.Lock()
			if link.client != nil {
				_ = link.client.Close()
			}
			link.mu.Unlock()
		}
		for id, rpc := range f.rpcs {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := rpc.Close(ctx); err != nil {
				t.Error(err)
			}
			cancel()
			f.servers[id].Close()
		}
		for _, n := range f.nodes {
			if n.engine != nil {
				if err := n.engine.Close(); err != nil {
					t.Error(err)
				}
			}
			if n.store != nil {
				if err := n.store.Close(); err != nil {
					t.Error(err)
				}
			}
		}
		if f.client != nil {
			f.client.Close()
		}
		for _, h := range f.dataHTTP {
			h.Close()
		}
		for _, server := range f.data {
			if err := server.Close(); err != nil {
				t.Error(err)
			}
		}
	})
}

// Validate both native-endian bbolt meta pages and their checksums, rather
// than inferring durable Raft transactions from an instrumentation counter.
func cdcConsensusTxID(path string) (uint64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	first := make([]byte, 80)
	if _, err := f.ReadAt(first, 0); err != nil {
		return 0, err
	}
	pageSize := binary.NativeEndian.Uint32(first[24:28])
	if pageSize < 1024 || pageSize > 1<<20 || pageSize&(pageSize-1) != 0 {
		return 0, fmt.Errorf("invalid bbolt page size: %s", path)
	}
	var best uint64
	for i := uint64(0); i < 2; i++ {
		page := make([]byte, 80)
		if _, err := f.ReadAt(page, int64(i)*int64(pageSize)); err != nil {
			return 0, err
		}
		hash := fnv.New64a()
		_, _ = hash.Write(page[16:72])
		txid, pgid := binary.NativeEndian.Uint64(page[64:72]), binary.NativeEndian.Uint64(page[56:64])
		root, freelist := binary.NativeEndian.Uint64(page[32:40]), binary.NativeEndian.Uint64(page[48:56])
		if binary.NativeEndian.Uint64(page[:8]) != i || binary.NativeEndian.Uint16(page[8:10]) != 4 ||
			binary.NativeEndian.Uint32(page[16:20]) != 0xED0CDAED || binary.NativeEndian.Uint32(page[20:24]) != 2 ||
			binary.NativeEndian.Uint32(page[24:28]) != pageSize || hash.Sum64() != binary.NativeEndian.Uint64(page[72:80]) ||
			txid%2 != i || pgid < 4 || root >= pgid || (freelist >= pgid && freelist != ^uint64(0)) {
			return 0, fmt.Errorf("invalid bbolt meta %d: %s", i, path)
		}
		best = max(best, txid)
	}
	return best, nil
}

func cdcConsensusJournal(t *testing.T, node *cdcConsensusNode) []cm.Entry {
	t.Helper()
	db, err := bolt.Open(filepath.Join(node.directory, "authority.db"), 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var entries []cm.Entry
	if err := db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket([]byte("authority-entries-v1"))
		if bucket == nil {
			return fmt.Errorf("missing Authority journal")
		}
		previous := ""
		return bucket.ForEach(func(key, raw []byte) error {
			var entry cm.Entry
			if len(key) != 8 || raw == nil || json.Unmarshal(raw, &entry) != nil {
				return fmt.Errorf("malformed Authority entry")
			}
			value := entry
			value.Hash, value.Decision = "", ""
			encoded, err := json.Marshal(value)
			if err != nil {
				return err
			}
			sum := xxh3.Hash128(encoded).Bytes()
			if entry.Sequence != uint64(len(entries)+1) || binary.BigEndian.Uint64(key) != entry.Sequence || entry.Previous != previous ||
				entry.Hash != hex.EncodeToString(sum[:]) || entry.Decision != "commit" || entry.Epoch != 1 || entry.Incarnation != "generation" {
				return fmt.Errorf("invalid complete Authority chain at %d", entry.Sequence)
			}
			entries = append(entries, entry)
			previous = entry.Hash
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	state := node.a.Status()
	if state.Last != uint64(len(entries)) || state.Applied != state.Last || state.Committed != state.Last || state.Pending ||
		(len(entries) > 0 && state.HeadHash != entries[len(entries)-1].Hash) {
		t.Fatalf("stopped Authority cut incomplete: %+v, entries=%d", state, len(entries))
	}
	return entries
}

func TestDirectPublishBatchThreeVotersCDCOriginalCommandsAndMapping(t *testing.T) {
	// Identical bytes and CDC policy in the two paths. This is a functional
	// counterfactual, not a timed old/new throughput comparison.
	body := make([]byte, 64<<10)
	var state uint64 = 0x4f6c762ffacd2026
	for i := range body {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		body[i] = byte(state)
	}
	policy := chunk.ChunkingOptions{Mode: chunk.FastCDC, MinSize: 4 << 10, AvgSize: 16 << 10, MaxSize: 32 << 10}
	spans, err := policy.ContentSpans(body)
	if err != nil || len(spans) < 2 || len(spans) > placement.MaxPublishBatch {
		t.Fatalf("test requires bounded multi-leaf CDC input: spans=%d err=%v", len(spans), err)
	}
	for _, batch := range []bool{false, true} {
		t.Run(fmt.Sprintf("batch=%t", batch), func(t *testing.T) {
			f := newCDCConsensusFixture(t, batch)
			client, calls := newPublishCommitClient(t, f.files, false, nil)
			if client.info.PublishBatch != batch {
				t.Fatalf("batch capability=%t want %t", client.info.PublishBatch, batch)
			}
			remote := publishCommitFile(t, client, "multi-leaf")
			calls.reset()
			if n, err := remote.WriteAt(f.ctx, body, 0); err != nil || n != len(body) {
				t.Fatalf("CDC WriteAt n=%d err=%v", n, err)
			}
			groups := f.groupSnapshot()
			wantGroups, wantScalar := len(spans), len(spans)
			if batch {
				wantGroups, wantScalar = 1, 0
			}
			if len(groups) != wantGroups || calls.count("direct.publish") != wantScalar || calls.count("direct.publish_batch") != map[bool]int{false: 0, true: 1}[batch] ||
				calls.count("direct.publish_commit") != 0 || calls.count("direct.commit") != 1 {
				t.Fatalf("publication groups=%d scalar=%d batch=%d combined=%d mapping=%d", len(groups), calls.count("direct.publish"), calls.count("direct.publish_batch"), calls.count("direct.publish_commit"), calls.count("direct.commit"))
			}
			var published uint64
			var original [][]byte
			for _, group := range groups {
				if group.raftTx != 2 {
					t.Fatalf("group[%d,%d] actual Raft Tx=%d want 2", group.first, group.last, group.raftTx)
				}
				for id, delta := range group.nativeTx {
					if delta != uint64(len(group.payloads)) {
						t.Fatalf("node %s native Tx=%d want %d", id, delta, len(group.payloads))
					}
				}
				for _, payload := range group.payloads {
					var mutation struct {
						Version     int               `json:"version"`
						Identity    string            `json:"identity"`
						Key         string            `json:"key"`
						Record      *placement.Record `json:"record"`
						VolumeEpoch uint64            `json:"volume_epoch"`
					}
					if json.Unmarshal(payload, &mutation) != nil || mutation.Version != 1 || mutation.Identity == "" || mutation.Key == "" || mutation.Record == nil || mutation.VolumeEpoch == 0 {
						t.Fatalf("changed original placement command: %s", payload)
					}
					original = append(original, payload)
				}
				published += uint64(len(group.payloads))
			}
			if published != uint64(len(spans)) {
				t.Fatalf("independent original publication commands=%d want %d", published, len(spans))
			}
			entry, err := f.namespace.Get(remote.Inode())
			if err != nil || entry.Size != int64(len(body)) || len(entry.Chunks) != 1 || entry.Chunks[0].Codec != chunk.CDCCodec || entry.Chunks[0].Hash != chunk.Hash(body) || entry.Chunks[0].RawSize != int64(len(body)) {
				t.Fatalf("missing CDC mapping: %+v err=%v", entry, err)
			}
			leaves, err := chunk.LeafRefs(entry.Chunks[0])
			if err != nil || len(leaves) != len(spans) {
				t.Fatalf("manifest leaves=%d want=%d err=%v", len(leaves), len(spans), err)
			}
			for i, leaf := range leaves {
				span := spans[i]
				if leaf.Hash != chunk.Hash(body[span.Start:span.End]) || leaf.RawSize != int64(span.End-span.Start) {
					t.Fatalf("manifest leaf %d differs from full CDC input", i)
				}
				key, _ := chunk.Key(leaf.Hash)
				record, err := f.nodes["a"].store.Lookup(f.ctx, key)
				if err != nil || record.Reference() != leaf {
					t.Fatalf("canonical manifest leaf %d record=%+v err=%v", i, record, err)
				}
				for id, node := range f.nodes {
					localRecord, err := node.store.Lookup(f.ctx, key)
					if err != nil || !reflect.DeepEqual(localRecord, record) {
						t.Fatalf("node %s native canonical leaf %d differs: err=%v", id, i, err)
					}
				}
				for id, local := range f.local {
					r, err := local.Get(f.ctx, clusterdata.ObjectKey(record.Descriptor))
					if err != nil {
						t.Fatal(id, err)
					}
					got, readErr := io.ReadAll(r)
					closeErr := r.Close()
					if readErr != nil || closeErr != nil || !bytes.Equal(got, body[span.Start:span.End]) {
						t.Fatalf("node %s full encoded leaf %d differs: read=%v close=%v", id, i, readErr, closeErr)
					}
				}
			}
			for id, server := range f.data {
				stats := server.Stats()
				if stats.Puts != uint64(len(spans)) || stats.WrittenBytes != uint64(len(body)) || stats.IntegrityFailures != 0 {
					t.Fatalf("node %s actual Data PUTs/bytes/integrity=%+v", id, stats)
				}
			}
			publishCommitReadback(t, f.files, remote.Inode(), body)
			if err := remote.CloseLocal(f.ctx); err != nil {
				t.Fatal(err)
			}
			// Join the additional authenticated Files client before stopping its
			// borrowed server/native owners; its helper cleanup remains idempotent.
			if err := client.Close(); err != nil {
				t.Fatal(err)
			}
			f.files.server.flushLeaseCleanup()
			waitCleanupTasks(t, f.files.server)
			leader := f.nodes["a"].a.Status()
			if err := f.wait(func() bool {
				for _, n := range f.nodes {
					s := n.a.Status()
					if s.Applied != leader.Applied || s.HeadHash != leader.HeadHash {
						return false
					}
				}
				return true
			}); err != nil {
				t.Fatal(err)
			}
			mappingKey := binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, remote.Inode()), 0)
			var mapping []byte
			for id, n := range f.nodes {
				if n.objects.Load() != published {
					t.Fatalf("node %s completed native object Apply=%d want %d", id, n.objects.Load(), published)
				}
				marker, err := n.store.AppliedSequence(f.ctx)
				if err != nil || marker != leader.DomainApplied["placement"] {
					t.Fatalf("node %s placement marker=%d err=%v", id, marker, err)
				}
				if err := n.engine.Base().View(f.ctx, func(tx meta.ReadTx) error {
					value, err := tx.Get([]byte("chunks"), mappingKey)
					if err != nil {
						return err
					}
					if mapping == nil {
						mapping = append([]byte(nil), value...)
					} else if !bytes.Equal(mapping, value) {
						return fmt.Errorf("node %s native mapping differs", id)
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				marker, err = meta.ReadReplicatedSequence(f.ctx, n.engine.Base(), "namespace")
				if err != nil || marker != leader.DomainApplied["namespace"] {
					t.Fatalf("node %s namespace marker=%d err=%v", id, marker, err)
				}
			}
			f.close(t)
			var canonical []cm.Entry
			for id, n := range f.nodes {
				journal := cdcConsensusJournal(t, n)
				if canonical == nil {
					canonical = journal
				} else if !reflect.DeepEqual(canonical, journal) {
					t.Fatalf("node %s full stopped journal differs", id)
				}
			}
			lastPublication := groups[len(groups)-1].last
			for _, group := range groups {
				for i, payload := range group.payloads {
					entry := canonical[group.first+uint64(i)-1]
					if entry.Domain != "placement" || !bytes.Equal(entry.Payload, payload) {
						t.Fatalf("original publication journal payload changed at %d", entry.Sequence)
					}
				}
			}
			mappingCount := 0
			for _, entry := range canonical {
				if entry.Domain != "namespace" {
					continue
				}
				var batch struct {
					Version    int `json:"version"`
					Operations []struct {
						Bucket, Key, Value []byte
						Delete             bool
					} `json:"operations"`
				}
				if json.Unmarshal(entry.Payload, &batch) != nil || batch.Version != 6 {
					t.Fatalf("changed original native namespace command at %d", entry.Sequence)
				}
				for _, op := range batch.Operations {
					if bytes.Equal(op.Bucket, []byte("chunks")) && bytes.Equal(op.Key, mappingKey) && !op.Delete && bytes.Equal(op.Value, mapping) {
						if entry.Sequence <= lastPublication {
							t.Fatal("mapping entered before every publication was confirmed")
						}
						mappingCount++
					}
				}
			}
			if mappingCount != 1 || len(original) != len(spans) {
				t.Fatalf("independent mapping commands=%d original publications=%d", mappingCount, len(original))
			}
			t.Logf("actual CDC leaves=%d publication Raft Tx=%d native object Apply/Tx=%d per voter; original v1 commands, separate native mapping, complete RF3 payload and stopped journals verified", len(spans), len(groups), published)
		})
	}
}

// TestDirectPublishCommitCombinedPlacementNamespaceSingleRange proves the
// optional direct.publish_commit form uses one weighted Raft range for the
// original placement command and its dependent namespace mapping. Both native
// domains still Apply and Sync independently; this is one fewer proposal round,
// not a merged native transaction or a weaker confirmation boundary.
func TestDirectPublishCommitCombinedPlacementNamespaceSingleRange(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newPublishCommitClient(t, f.files, false, nil)
	if !client.info.PublishCommit {
		t.Fatal("publish_commit capability not negotiated")
	}
	remote := publishCommitFile(t, client, "combined-window")
	body := make([]byte, 64<<10)
	for i := range body {
		body[i] = byte(i*7 + 3)
	}
	calls.reset()
	if n, err := remote.WriteAt(f.ctx, body, 0); err != nil || n != len(body) {
		t.Fatalf("combined WriteAt n=%d err=%v", n, err)
	}
	if got := calls.count("direct.publish_commit"); got != 1 {
		t.Fatalf("publish_commit RPCs=%d", got)
	}
	if calls.count("direct.publish") != 0 || calls.count("direct.commit") != 0 {
		t.Fatalf("combined path fell back to scalar publication")
	}
	groups := f.groupSnapshot()
	if len(groups) != 1 {
		t.Fatalf("publication groups=%d want one combined range", len(groups))
	}
	group := groups[0]
	if group.raftTx != 2 || len(group.payloads) != 2 {
		t.Fatalf("range [%d,%d] Raft Tx=%d commands=%d want 2/2", group.first, group.last, group.raftTx, len(group.payloads))
	}
	// nativeTx observes the placement index only. The namespace domain keeps
	// its own native Apply+Sync, proven below by the replicated marker.
	for id, delta := range group.nativeTx {
		if delta != 1 {
			t.Fatalf("node %s placement native Apply/Tx=%d want 1", id, delta)
		}
	}
	var placementSeen, namespaceSeen bool
	for i, payload := range group.payloads {
		var probe struct {
			Version    int               `json:"version"`
			Record     *placement.Record `json:"record"`
			Operations []json.RawMessage `json:"operations"`
		}
		if err := json.Unmarshal(payload, &probe); err != nil {
			t.Fatalf("payload %d: %v", i, err)
		}
		if i == 0 {
			if probe.Version != 1 || probe.Record == nil || len(probe.Operations) != 0 {
				t.Fatalf("first command is not the original placement mutation: %s", payload)
			}
			placementSeen = true
			continue
		}
		if probe.Version != 6 || probe.Record != nil || len(probe.Operations) == 0 {
			t.Fatalf("second command is not an original namespace mapping: %s", payload)
		}
		namespaceSeen = true
	}
	if !placementSeen || !namespaceSeen {
		t.Fatalf("combined range does not carry both original domains")
	}
	if group.last != group.first+1 {
		t.Fatalf("mapping sequence=%d want placement+1", group.last)
	}
	leader := f.nodes["a"]
	for id, n := range f.nodes {
		marker, err := meta.ReadReplicatedSequence(f.ctx, n.engine.Base(), "namespace")
		if err != nil || marker != group.last || marker != leader.a.Status().DomainApplied["namespace"] {
			t.Fatalf("node %s namespace marker=%d want %d err=%v", id, marker, group.last, err)
		}
		placement, err := n.store.AppliedSequence(f.ctx)
		if err != nil || placement != group.first {
			t.Fatalf("node %s placement marker=%d want %d err=%v", id, placement, group.first, err)
		}
	}
	publishCommitReadback(t, f.files, remote.Inode(), body)
	if err := remote.CloseLocal(f.ctx); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestDirectPublishCommitCombinedAdmissionFailurePublishesNothing proves a
// rejected lease/admission inside the dependent plan aborts before Authority
// allocates any index: neither the placement object nor the window mapping may
// become visible.
func TestDirectPublishCommitCombinedAdmissionFailurePublishesNothing(t *testing.T) {
	refused := errors.New("combined admission refused")
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		cfg.DirectCommitAdmission = func(context.Context) error { return refused }
	})
	client, _ := newPublishCommitClient(t, f.files, false, nil)
	remote := publishCommitFile(t, client, "combined-refused")
	body := bytes.Repeat([]byte{'r'}, 64<<10)
	if _, err := remote.WriteAt(f.ctx, body, 0); err == nil || !strings.Contains(err.Error(), refused.Error()) {
		t.Fatalf("refused combined write err=%v", err)
	}
	if groups := f.groupSnapshot(); len(groups) != 0 {
		t.Fatalf("refused admission committed %d ranges", len(groups))
	}
	key, _ := chunk.Key(chunk.Hash(body))
	for id, n := range f.nodes {
		if _, err := n.store.Lookup(f.ctx, key); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("node %s published a refused object: %v", id, err)
		}
	}
	entry, err := f.namespace.Get(remote.Inode())
	if err != nil || entry.Size != 0 || len(entry.Chunks) != 0 {
		t.Fatalf("refused admission changed the mapping: %+v err=%v", entry, err)
	}
	if err := remote.CloseLocal(f.ctx); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}
