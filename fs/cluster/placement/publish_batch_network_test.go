package placement

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

// These are real authenticated TCP/WebSocket voters and independent placement
// and Authority databases in one process. Data uploads use the existing real
// HTTP/Local fixture's receipt:<node> test signatures, not production HMAC.
// This is a mechanism test, not a multi-process, cross-host or throughput run.
type publicationNetworkNode struct {
	a         *clustermeta.Authority
	s         *Store
	directory string
	index     string
	applies   atomic.Uint64
	syncs     atomic.Uint64
}

type publicationNetworkLink struct {
	mu     sync.Mutex
	client *cluster.RPCClient
}

type publicationNetworkACK struct {
	from, target string
	term         uint64
	entries      []raft.Entry
}

type publicationNetwork struct {
	ctx       context.Context
	cancel    context.CancelFunc
	top       *topology
	nodes     map[string]*publicationNetworkNode
	servers   map[string]*httptest.Server
	rpc       map[string]*cluster.RPCServer
	links     map[string]*publicationNetworkLink
	closeOnce sync.Once
	ackMu     sync.Mutex
	acks      []publicationNetworkACK
	planned   [][]byte // Written synchronously by this test's only publisher.
	results   []clustermeta.Result
	prepares  int
}

const publicationNetworkSecret = "publication-network-test-secret-"

func newPublicationNetwork(t *testing.T) *publicationNetwork {
	t.Helper()
	top := newTopology(t, 3)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	f := &publicationNetwork{ctx: ctx, cancel: cancel, top: top,
		nodes: map[string]*publicationNetworkNode{}, servers: map[string]*httptest.Server{},
		rpc: map[string]*cluster.RPCServer{}, links: map[string]*publicationNetworkLink{}}
	t.Cleanup(func() { f.close(t) })
	root := t.TempDir()
	members := []raft.Member{{ID: "a", Weight: 1, Priority: 10}, {ID: "b", Weight: 1}, {ID: "c", Weight: 1}}
	keys := map[string]cluster.Identity{}
	for _, member := range members {
		id := member.ID
		keys[id+"-ak"] = cluster.Identity{Principal: id, SecretAccessKey: publicationNetworkSecret + id, Roles: []string{"meta"}}
		n := &publicationNetworkNode{directory: filepath.Join(root, id), index: filepath.Join(root, id, "placement.db")}
		var err error
		n.s, err = Open(Config{Path: n.index, Nodes: top.Members, Client: top.client,
			MaxObjectBytes: 64 << 10, DataVolumeBytes: 64 << 10, DataVolumeObjects: 8, DataVolumeSlots: 1})
		if err != nil {
			t.Fatal(err)
		}
		f.nodes[id] = n
		originalSync := n.s.syncIndex
		n.s.syncIndex = func() error {
			if err := originalSync(); err != nil {
				return err
			}
			n.syncs.Add(1)
			return nil
		}
		n.a, err = clustermeta.Open(clustermeta.Config{Directory: n.directory,
			ClusterID: "publication-network", NodeID: id, PeerNodeID: "raft:publication-network",
			Incarnation: "publication-generation", Epoch: 7, Role: clustermeta.Follower, Weighted: true,
			Engine: clustermeta.EngineWeightedRaft, EngineVersion: clustermeta.EngineVersionV1,
			ReplicationTimeout: 5 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		if err := n.a.RegisterNativeBatch(SnapshotDomain, func(ctx context.Context, seq uint64, payload []byte) error {
			n.applies.Add(1)
			return n.s.Apply(ctx, seq, payload)
		}, func(ctx context.Context, commands []clustermeta.BatchCommand) error {
			n.applies.Add(uint64(len(commands)))
			return n.s.ApplyBatch(ctx, commands)
		}); err != nil {
			t.Fatal(err)
		}
		if err := n.a.RegisterWatermark(SnapshotDomain, n.s.AppliedSequence); err != nil {
			t.Fatal(err)
		}
		n.s.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
			_, err := n.a.Transact(ctx, SnapshotDomain, prepare)
			return err
		})
		n.s.SetBatchCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) error {
			results, err := n.a.TransactBatch(ctx, func(call context.Context, first uint64) ([]clustermeta.DomainPayload, error) {
				payloads, err := prepare(call, first)
				if err != nil {
					return nil, err // Preserve the Store's private all-existing result.
				}
				f.prepares++
				f.planned = make([][]byte, len(payloads))
				for i, command := range payloads {
					f.planned[i] = append([]byte(nil), command.Payload...)
				}
				return payloads, nil
			})
			f.results = results
			return err
		})
	}
	for _, member := range members {
		id := member.ID
		rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "publication-network", NodeID: "meta", Keys: keys,
			Handler: func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
				var request raft.Request
				group := method == "authority.raft" && json.Unmarshal(raw, &request) == nil &&
					request.Operation == "append" && len(request.Entries) == 3
				response, err := f.nodes[id].a.HandleRPC(ctx, principal, method, raw)
				if r, ok := response.(raft.Response); err == nil && ok && group &&
					principal.ID == request.NodeID && r.Success && r.Term == request.Term && r.MatchIndex == request.Entries[2].Index {
					f.ackMu.Lock()
					f.acks = append(f.acks, publicationNetworkACK{request.NodeID, id, request.Term, request.Entries})
					f.ackMu.Unlock()
				}
				return response, err
			}})
		if err != nil {
			t.Fatal(err)
		}
		f.rpc[id], f.servers[id] = rpc, httptest.NewServer(rpc)
		for _, other := range members {
			if id != other.ID {
				f.links[id+":"+other.ID] = &publicationNetworkLink{}
			}
		}
	}
	for _, member := range members {
		id := member.ID
		cfg := raft.Config{Directory: filepath.Join(f.nodes[id].directory, "raft"), ClusterID: "publication-raft", NodeID: id, Members: members,
			ElectionTimeout: 300 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 200 * time.Millisecond,
			Call: func(ctx context.Context, target string, request raft.Request) (raft.Response, error) {
				return f.call(ctx, id, target, request)
			}}
		if err := raft.Initialize(cfg); err != nil {
			t.Fatal(err)
		}
		if err := f.nodes[id].a.StartWeightedRaft(ctx, cfg, func(context.Context, clustermeta.Status) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	publicationNetworkWait(t, ctx, func() bool { return f.nodes["a"].a.Status().Active }, "preferred leader activation")
	return f
}

func (f *publicationNetwork) call(ctx context.Context, from, target string, request raft.Request) (raft.Response, error) {
	link := f.links[from+":"+target]
	link.mu.Lock()
	defer link.mu.Unlock()
	if link.client == nil {
		client, err := cluster.DialRPC(ctx, f.servers[target].URL, cluster.RPCClientConfig{ClusterID: "publication-network", NodeID: "meta",
			AccessKeyID: from + "-ak", SecretAccessKey: publicationNetworkSecret + from})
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

func (f *publicationNetwork) close(t *testing.T) {
	t.Helper()
	f.closeOnce.Do(func() {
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
		for id, rpc := range f.rpc {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := rpc.Close(ctx); err != nil {
				t.Error(err)
			}
			cancel()
			f.servers[id].Close()
		}
		for _, n := range f.nodes {
			if err := n.s.Close(); err != nil {
				t.Error(err)
			}
		}
	})
}

func publicationNetworkWait(t *testing.T, ctx context.Context, ready func() bool, what string) {
	t.Helper()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for !ready() {
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", what, ctx.Err())
		case <-ticker.C:
		}
	}
}

// Observe actual bbolt v1.5.0 transaction IDs, checking both native-endian meta
// pages and their FNV checksums. The test admits no other application work in
// this interval and checks the leader term before interpreting the delta.
func publicationNetworkTxID(t *testing.T, path string) uint64 {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	first := make([]byte, 80)
	if _, err := f.ReadAt(first, 0); err != nil {
		t.Fatal(err)
	}
	pageSize := binary.NativeEndian.Uint32(first[24:28])
	if pageSize < 1024 || pageSize > 1<<20 || pageSize&(pageSize-1) != 0 {
		t.Fatalf("invalid bbolt page size %d: %s", pageSize, path)
	}
	var best uint64
	for i := uint64(0); i < 2; i++ {
		page := make([]byte, 80)
		if _, err := f.ReadAt(page, int64(i)*int64(pageSize)); err != nil {
			t.Fatal(err)
		}
		sum := fnv.New64a()
		_, _ = sum.Write(page[16:72])
		txid := binary.NativeEndian.Uint64(page[64:72])
		pgid := binary.NativeEndian.Uint64(page[56:64])
		root := binary.NativeEndian.Uint64(page[32:40])
		freelist := binary.NativeEndian.Uint64(page[48:56])
		if binary.NativeEndian.Uint64(page[:8]) != i || binary.NativeEndian.Uint16(page[8:10]) != 4 ||
			binary.NativeEndian.Uint32(page[16:20]) != 0xED0CDAED || binary.NativeEndian.Uint32(page[20:24]) != 2 ||
			binary.NativeEndian.Uint32(page[24:28]) != pageSize || sum.Sum64() != binary.NativeEndian.Uint64(page[72:80]) ||
			txid%2 != i || pgid < 4 || root >= pgid || (freelist >= pgid && freelist != ^uint64(0)) {
			t.Fatalf("invalid bbolt meta %d: %s", i, path)
		}
		best = max(best, txid)
	}
	return best
}

func publicationNetworkEntryHash(t *testing.T, entry clustermeta.Entry) string {
	t.Helper()
	entry.Hash, entry.Decision = "", ""
	raw, err := json.Marshal(entry)
	if err != nil {
		t.Fatal(err)
	}
	sum := xxh3.Hash128(raw).Bytes()
	return hex.EncodeToString(sum[:])
}

// Read the real stopped Authority journal, rather than an instrumentation
// counter or an independently constructed synthetic replay.
func publicationNetworkJournal(t *testing.T, n *publicationNetworkNode, want clustermeta.Status) []clustermeta.Entry {
	t.Helper()
	db, err := bolt.Open(filepath.Join(n.directory, "authority.db"), 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var entries []clustermeta.Entry
	if err := db.View(func(tx *bolt.Tx) error {
		state := tx.Bucket([]byte("authority-state-v1"))
		journal := tx.Bucket([]byte("authority-entries-v1"))
		if state == nil || journal == nil {
			return fmt.Errorf("missing Authority buckets")
		}
		var status clustermeta.Status
		if err := json.Unmarshal(state.Get([]byte("state")), &status); err != nil {
			return err
		}
		if status.Last != want.Last || status.Committed != want.Committed || status.Applied != want.Applied ||
			status.HeadHash != want.HeadHash || status.Pending || !reflect.DeepEqual(status.DomainApplied, want.DomainApplied) {
			return fmt.Errorf("stopped journal cut differs: %+v want %+v", status, want)
		}
		previous := ""
		return journal.ForEach(func(key, raw []byte) error {
			var entry clustermeta.Entry
			if len(key) != 8 || raw == nil {
				return fmt.Errorf("malformed Authority journal row")
			}
			if err := json.Unmarshal(raw, &entry); err != nil {
				return err
			}
			if entry.Sequence != uint64(len(entries)+1) || binary.BigEndian.Uint64(key) != entry.Sequence ||
				entry.Epoch != 7 || entry.Incarnation != "publication-generation" || entry.Domain != SnapshotDomain ||
				entry.Decision != "commit" || entry.Previous != previous || entry.Hash != publicationNetworkEntryHash(t, entry) {
				return fmt.Errorf("invalid original Authority journal row: %+v", entry)
			}
			var mutation indexMutation
			if err := json.Unmarshal(entry.Payload, &mutation); err != nil || mutation.Version != 1 {
				return fmt.Errorf("changed original placement mutation: %s: %v", entry.Payload, err)
			}
			entries = append(entries, entry)
			previous = entry.Hash
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	if uint64(len(entries)) != want.Last || (len(entries) > 0 && entries[len(entries)-1].Hash != want.HeadHash) {
		t.Fatalf("incomplete stopped journal: entries=%d cut=%+v", len(entries), want)
	}
	return entries
}

func TestPublishBatchThreeAuthenticatedVotersDurableNativeCommands(t *testing.T) {
	f := newPublicationNetwork(t)
	leader := f.nodes["a"]
	var publications []Publication
	bodies := [][]byte{[]byte("first uploaded leaf"), []byte("second uploaded leaf"), []byte("third uploaded leaf")}
	for i, body := range bodies {
		publications = append(publications, preparePublication(t, leader.s, f.top, fmt.Sprintf("network-leaf-%d", i), body))
	}
	initial := leader.a.Status()
	for id, n := range f.nodes {
		publicationNetworkWait(t, f.ctx, func() bool { return n.a.Status().Applied == initial.Applied }, id+" pre-publication catchup")
	}
	before := leader.a.RaftStatus()
	raftBefore := publicationNetworkTxID(t, filepath.Join(leader.directory, "raft", "weighted-raft.db"))
	type counters struct{ native, authority, apply, sync uint64 }
	baseline := map[string]counters{}
	for id, n := range f.nodes {
		if !n.s.db.NoSync {
			t.Fatal("fixture must preserve placement's explicit native Sync edge")
		}
		baseline[id] = counters{publicationNetworkTxID(t, n.index), publicationNetworkTxID(t, filepath.Join(n.directory, "authority.db")), n.applies.Load(), n.syncs.Load()}
	}
	records, err := leader.s.PublishBatch(f.ctx, publications)
	if err != nil || len(records) != len(publications) || f.prepares != 1 || len(f.planned) != 3 || len(f.results) != 3 {
		t.Fatalf("publication group failed: records=%d prepare=%d planned=%d results=%v err=%v", len(records), f.prepares, len(f.planned), f.results, err)
	}
	after := leader.a.RaftStatus()
	if before.Role != "leader" || after.Role != "leader" || before.Term != after.Term || after.Last != before.Last+3 || after.Commit != after.Last || after.Applied != after.Last {
		t.Fatalf("unstable or incomplete measured leader range: before=%+v after=%+v", before, after)
	}
	if delta := publicationNetworkTxID(t, filepath.Join(leader.directory, "raft", "weighted-raft.db")) - raftBefore; delta != 2 {
		t.Fatalf("actual leader Raft transactions=%d, want exactly two for three commands with priority-zero voters", delta)
	}
	final := map[string]clustermeta.Status{}
	for id, n := range f.nodes {
		publicationNetworkWait(t, f.ctx, func() bool { return n.a.Status().Applied == initial.Last+3 }, id+" full publication catchup")
		s := n.a.Status()
		marker, err := n.s.AppliedSequence(f.ctx)
		if err != nil || s.Last != initial.Last+3 || s.Committed != s.Last || s.Applied != s.Last || s.Pending || s.DomainApplied[SnapshotDomain] != s.Last || marker != s.Last {
			t.Fatalf("%s incomplete durable cut: status=%+v marker=%d err=%v", id, s, marker, err)
		}
		final[id] = s
		b := baseline[id]
		if apply, synced := n.applies.Load()-b.apply, n.syncs.Load()-b.sync; apply != 3 || synced != 1 {
			t.Fatalf("%s changed native Apply/Sync: %d/%d", id, apply, synced)
		}
		if native, authority := publicationNetworkTxID(t, n.index)-b.native, publicationNetworkTxID(t, filepath.Join(n.directory, "authority.db"))-b.authority; native != 1 || authority != 2 {
			t.Fatalf("%s changed actual native/Authority transactions: %d/%d, want 1/2", id, native, authority)
		}
		for i, publication := range publications {
			canonical, err := n.s.Lookup(f.ctx, publication.Prepared.Key)
			if err != nil || !reflect.DeepEqual(canonical, records[i]) || !reflect.DeepEqual(canonical, publication.Prepared.Record) {
				t.Fatalf("%s changed canonical record %d: got=%+v want=%+v err=%v", id, i, canonical, records[i], err)
			}
			if body := readObject(t, n.s, publication.Prepared.Key); !bytes.Equal(body, bodies[i]) {
				t.Fatalf("%s leaf %d full readback mismatch", id, i)
			}
		}
		volume, err := n.s.ResolveVolume(f.ctx, records[0].DataVolumeID)
		if err != nil || volume.Objects != 3 || volume.EncodedBytes != int64(len(bodies[0])+len(bodies[1])+len(bodies[2])) {
			t.Fatalf("%s changed cumulative shared-volume capacity: %+v err=%v", id, volume, err)
		}
		t.Logf("%s: actual native Tx+1/Sync+1, Authority Tx+2; marker=%d, canonical records=3", id, marker)
	}
	f.ackMu.Lock()
	acks := append([]publicationNetworkACK(nil), f.acks...)
	f.ackMu.Unlock()
	matched := 0
	for _, ack := range acks {
		if ack.from != "a" || ack.target == "a" || ack.term != before.Term || ack.entries[0].Index != before.Last+1 || ack.entries[2].Index != after.Last {
			continue
		}
		previous := initial.HeadHash
		for i, raw := range ack.entries {
			var entry clustermeta.Entry
			if err := json.Unmarshal(raw.Data, &entry); err != nil {
				t.Fatal(err)
			}
			legacy, err := json.Marshal(entry)
			if err != nil || !bytes.Equal(legacy, raw.Data) || entry.Sequence != initial.Last+uint64(i)+1 ||
				entry.Domain != SnapshotDomain || !bytes.Equal(entry.Payload, f.planned[i]) || entry.Decision != "" ||
				entry.Epoch != 7 || entry.Incarnation != "publication-generation" || entry.Previous != previous ||
				entry.Hash != publicationNetworkEntryHash(t, entry) || raw.Kind != "command" || raw.Term != before.Term {
				t.Fatalf("whole-tail remote ACK did not cover original legacy entry %d: %+v err=%v", i, entry, err)
			}
			previous = entry.Hash
		}
		if previous != final["a"].HeadHash {
			t.Fatal("whole-tail remote ACK hash differs from the applied durable journal")
		}
		matched++
	}
	if matched == 0 {
		t.Fatal("no real authenticated remote ACK covered the exact complete three-entry tail")
	}
	f.close(t) // Join every owned voter/connection/server before offline reads.
	var journal []clustermeta.Entry
	for _, id := range []string{"a", "b", "c"} {
		entries := publicationNetworkJournal(t, f.nodes[id], final[id])
		if journal != nil && !reflect.DeepEqual(journal, entries) {
			t.Fatalf("%s complete persisted journal differs from leader", id)
		}
		journal = entries
		for i := range publications {
			entry := entries[int(initial.Last)+i]
			if !bytes.Equal(entry.Payload, f.planned[i]) || f.results[i].Sequence != entry.Sequence || f.results[i].Epoch != entry.Epoch || f.results[i].Incarnation != entry.Incarnation {
				t.Fatalf("%s publication %d identity/payload changed in durable journal", id, i)
			}
		}
	}
	t.Logf("stable leader actual Raft Tx+2 with priority-zero voters; authenticated complete-tail remote ACKs=%d; all three complete journals equal; no file mapping or throughput claim", matched)
}
