package placement

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

func openVolumeStore(t *testing.T, top *topology, objects, slots int) *Store {
	t.Helper()
	s, err := Open(Config{Path: filepath.Join(t.TempDir(), "placement.db"), Nodes: top.Members, Client: top.client, MaxObjectBytes: 64 << 10, DataVolumeBytes: 64 << 10, DataVolumeObjects: objects, DataVolumeSlots: slots})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func uploadVolumePlan(t *testing.T, top *topology, p Prepared, payload []byte) []clusterdata.Receipt {
	t.Helper()
	var receipts []clusterdata.Receipt
	for _, replica := range p.Record.Replicas {
		member, ok := findMember(top.Members(), replica)
		if !ok {
			t.Fatal("planned member disappeared")
		}
		tr := clusterdata.Transfer{Descriptor: p.Record.Descriptor, NodeID: replica.NodeID, StorageIncarnation: replica.StorageIncarnation, UploadID: p.UploadID, AttemptID: p.AttemptID}
		r, err := top.client.Put(context.Background(), clusterdata.Node{NodeID: replica.NodeID, Endpoints: member.Endpoints}, tr, bytes.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		receipts = append(receipts, r)
	}
	return receipts
}

func TestDataVolumeCanonicalDedupSharesPendingAcrossRollAndCodecRace(t *testing.T) {
	ctx := context.Background()
	top := newTopology(t, 4)
	store := openVolumeStore(t, top, 1, 1)
	view, _ := store.Scope("a")
	raw := bytes.Repeat([]byte("same logical content across codecs"), 100)
	key, _ := chunk.Key(chunk.Hash(raw))
	d1, _ := clusterdata.NewScopedDescriptor("a", chunk.Hash(raw), int64(len(raw)), "raw", raw)
	codec, err := chunk.CPUCodec("gzip")
	if err != nil {
		t.Fatal(err)
	}
	var encoded bytes.Buffer
	if _, err := codec.Encode(ctx, raw, &encoded); err != nil {
		t.Fatal(err)
	}
	d2, err := clusterdata.NewScopedDescriptor("a", chunk.Hash(raw), int64(len(raw)), "gzip", encoded.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	p1, err := view.Prepare(ctx, key, d1)
	if err != nil {
		t.Fatal(err)
	}
	p2, err := view.Prepare(ctx, key, d2)
	if err != nil {
		t.Fatal(err)
	}
	other := []byte("roll the occupied slot")
	d3, _ := clusterdata.NewScopedDescriptor("a", chunk.Hash(other), int64(len(other)), "raw", other)
	p3, err := view.Prepare(ctx, "other", d3)
	if err != nil {
		t.Fatal(err)
	}
	p4, err := view.Prepare(ctx, key, d1)
	if err != nil {
		t.Fatal(err)
	}
	if p1.Record.DataVolumeID != p2.Record.DataVolumeID || p1.Record.DataVolumeID != p4.Record.DataVolumeID || p3.Record.DataVolumeID == p1.Record.DataVolumeID {
		t.Fatal("pending dedup moved across a rolled volume")
	}
	if got := store.pendingVolumes[p1.Record.DataVolumeID]; got.objects != 1 || got.bytes != int64(len(raw)) {
		t.Fatalf("duplicate reservation charged twice: %+v", got)
	}
	winner, err := view.Publish(ctx, p2, uploadVolumePlan(t, top, p2, encoded.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if p := store.volumePending(winner.DataVolumeID); p.objects != 0 || p.bytes != 0 {
		t.Fatalf("canonical winner left sibling capacity charged: %+v", p)
	}
	loser, err := view.Publish(ctx, p1, uploadVolumePlan(t, top, p1, raw))
	if err != nil {
		t.Fatal(err)
	}
	if winner.Reference() != loser.Reference() || winner.Descriptor.Codec != "gzip" {
		t.Fatal("codec race did not return complete canonical locator")
	}
	view.ReleasePrepared(p3)
	view.ReleasePrepared(p4)
	view.ReleasePrepared(p4)
	if len(store.reservations) != 0 || len(store.pendingVolumes) != 0 {
		t.Fatal("published/aborted reservation leaked")
	}
	existing, err := view.Prepare(ctx, key, d1)
	if err != nil || !existing.Existing || existing.Record.Reference() != winner.Reference() {
		t.Fatalf("dedup after roll=%+v err=%v", existing, err)
	}
	v, err := view.ResolveVolume(ctx, winner.DataVolumeID)
	if err != nil || v.Objects != 1 || v.EncodedBytes != int64(encoded.Len()) {
		t.Fatalf("canonical volume accounting=%+v err=%v", v, err)
	}
	ref, err := view.ResolveChunkReference(ctx, chunk.Hash(raw), int64(len(raw)))
	if err != nil || ref != winner.Reference() {
		t.Fatalf("canonical resolver=%+v %v", ref, err)
	}
}

func TestPublishReturnsCommittedRecordWithoutReadback(t *testing.T) {
	ctx := context.Background()
	top := newTopology(t, 3)
	store := openVolumeStore(t, top, 8, 1)
	view, _ := store.Scope("publish-readback")
	payload := []byte("publish result must not require a second bbolt read")
	descriptor, err := clusterdata.NewScopedDescriptor(view.NamespaceID(), chunk.Hash(payload), int64(len(payload)), "raw", payload)
	if err != nil {
		t.Fatal(err)
	}
	key, err := chunk.Key(descriptor.RawHash)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := view.Prepare(ctx, key, descriptor)
	if err != nil {
		t.Fatal(err)
	}
	receipts := uploadVolumePlan(t, top, prepared, payload)
	before := store.db.Stats().TxN
	got, err := view.Publish(ctx, prepared, receipts)
	if err != nil {
		t.Fatal(err)
	}
	if delta := store.db.Stats().TxN - before; delta != 1 {
		t.Fatalf("publish used %d writable bbolt transactions, want mutation only", delta)
	}
	if got.Reference() != prepared.Record.Reference() || len(got.Replicas) != Replicas {
		t.Fatalf("publish result=%+v prepared=%+v", got, prepared.Record)
	}
	got.Replicas[0].NodeID = "caller-mutated"
	resolved, err := view.ResolveReference(ctx, prepared.Record.Reference())
	if err != nil {
		t.Fatal(err)
	}
	if resolved.Replicas[0].NodeID == "caller-mutated" {
		t.Fatal("publish returned live replica storage")
	}
}

func TestDataVolumeResolveReferenceUsesRAMAndOwnsReturnedReplicas(t *testing.T) {
	ctx := context.Background()
	top := newTopology(t, 3)
	store := openVolumeStore(t, top, 8, 1)
	view, _ := store.Scope("a")
	other, _ := store.Scope("b")
	raw := []byte("immutable route reference")
	ref := chunk.Ref{Hash: chunk.Hash(raw), RawSize: int64(len(raw)), StoredSize: int64(len(raw)), Codec: "raw"}
	if err := view.PutChunk(ctx, ref, bytes.NewReader(raw)); err != nil {
		t.Fatal(err)
	}
	ref, err := view.ResolveChunkReference(ctx, ref.Hash, ref.RawSize)
	if err != nil {
		t.Fatal(err)
	}
	before := store.db.Stats().TxN
	record, err := view.ResolveReference(ctx, ref)
	if err != nil || record.Reference() != ref || store.db.Stats().TxN != before {
		t.Fatalf("RAM resolution=%+v err=%v", record, err)
	}
	if _, err := other.ResolveReference(ctx, ref); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("cross namespace locator=%v", err)
	}
	volume, err := view.ResolveVolume(ctx, ref.DataVolumeID)
	if err != nil {
		t.Fatal(err)
	}
	volume.Replicas[0].NodeID = "corrupted caller copy"
	record.Replicas[0].NodeID = "corrupted caller copy"
	again, err := view.ResolveReference(ctx, ref)
	if err != nil || again.Replicas[0].NodeID == "corrupted caller copy" {
		t.Fatal("caller mutated live routing table")
	}
	bad := ref
	bad.EncodedHash = chunk.Hash([]byte("wrong raw representation"))
	if _, err := view.ResolveReference(ctx, bad); err == nil {
		t.Fatal("invalid precise raw locator accepted")
	}
}

func TestDataVolumePutChunkPreservesCompressedIdentityAndRejectsTruncation(t *testing.T) {
	ctx := context.Background()
	top := newTopology(t, 3)
	store := openVolumeStore(t, top, 8, 1)
	raw := bytes.Repeat([]byte("compressed backend metadata must stay original"), 300)
	codec, _ := chunk.CPUCodec("gzip")
	var encoded bytes.Buffer
	if _, err := codec.Encode(ctx, raw, &encoded); err != nil {
		t.Fatal(err)
	}
	ref := chunk.Ref{Hash: chunk.Hash(raw), RawSize: int64(len(raw)), StoredSize: int64(encoded.Len()), Codec: "gzip"}
	if err := store.PutChunk(ctx, ref, bytes.NewReader(encoded.Bytes()[:encoded.Len()-1])); err == nil {
		t.Fatal("truncated encoded body published")
	}
	if _, err := store.ResolveChunkReference(ctx, ref.Hash, ref.RawSize); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("failed upload published: %v", err)
	}
	if err := store.PutChunk(ctx, ref, bytes.NewReader(encoded.Bytes())); err != nil {
		t.Fatal(err)
	}
	canonical, err := store.ResolveChunkReference(ctx, ref.Hash, ref.RawSize)
	if err != nil {
		t.Fatal(err)
	}
	if canonical.Codec != "gzip" || canonical.EncodedHash != chunk.Hash(encoded.Bytes()) || canonical.DataVolumeID == "" {
		t.Fatalf("lost encoded representation: %+v", canonical)
	}
	key, _ := chunk.Key(ref.Hash)
	payload := readObject(t, store, key)
	decoded, err := chunk.DecodeVerified(ctx, canonical, payload)
	if err != nil || !bytes.Equal(decoded, raw) {
		t.Fatalf("decode canonical=%v", err)
	}
	if err := store.PutChunk(ctx, ref, bytes.NewReader(encoded.Bytes())); !errors.Is(err, backend.ErrExists) {
		t.Fatalf("duplicate publication=%v", err)
	}
}

func TestDataVolumeReservationExpiryAndReopen(t *testing.T) {
	ctx := context.Background()
	top := newTopology(t, 3)
	store := openVolumeStore(t, top, 1, 1)
	d, _ := clusterdata.NewDescriptor(chunk.Hash([]byte("pending")), 7, "raw", []byte("pending"))
	p, err := store.Prepare(ctx, "pending", d)
	if err != nil {
		t.Fatal(err)
	}
	reservation := store.reservations[p.UploadID]
	reservation.expires = time.Now().Add(-time.Second)
	store.reservations[p.UploadID] = reservation
	other, err := store.Prepare(ctx, "other", d)
	if err != nil {
		t.Fatal(err)
	}
	if len(store.reservations) != 1 || other.Record.DataVolumeID != p.Record.DataVolumeID {
		t.Fatal("expired reservation prevented reusing available capacity")
	}
	store.ReleasePrepared(other)
	path := store.cfg.Path
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(Config{Path: path, Nodes: top.Members, Client: top.client, MaxObjectBytes: 64 << 10, DataVolumeBytes: 64 << 10, DataVolumeObjects: 1, DataVolumeSlots: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	v, err := reopened.ResolveVolume(ctx, p.Record.DataVolumeID)
	if err != nil || v.Objects != 0 || len(v.Replicas) != Replicas {
		t.Fatalf("persistent route=%+v %v", v, err)
	}
	if _, err := reopened.Publish(ctx, p, nil); !errors.Is(err, ErrPlacementChanged) {
		t.Fatalf("pre-restart upload plan resurrected=%v", err)
	}
}

func TestDataVolumeReleaseDoesNotWaitForAuthorityOrSync(t *testing.T) {
	ctx := context.Background()
	top := newTopology(t, 3)
	store := openVolumeStore(t, top, 1, 1)
	payload := []byte("first pending content")
	d, _ := clusterdata.NewDescriptor(chunk.Hash(payload), int64(len(payload)), "raw", payload)
	p, err := store.Prepare(ctx, "first", d)
	if err != nil {
		t.Fatal(err)
	}
	entered, proceed := make(chan struct{}), make(chan struct{})
	var calls atomic.Int64
	store.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		b, err := prepare(ctx, 0)
		if err != nil {
			return err
		}
		if calls.Add(1) == 1 {
			close(entered)
			<-proceed
		}
		return store.Apply(ctx, 0, b)
	})
	type result struct {
		p   Prepared
		err error
	}
	finished := make(chan result, 1)
	go func() {
		other, err := store.Prepare(ctx, "other", d)
		finished <- result{other, err}
	}()
	<-entered
	released := make(chan struct{})
	go func() { store.ReleasePrepared(p); close(released) }()
	select {
	case <-released:
	case <-time.After(time.Second):
		close(proceed)
		<-finished
		t.Fatal("RAM reservation release waited for authority I/O")
	}
	if store.reservationCount() != 0 {
		t.Fatal("reservation survived ReleasePrepared")
	}
	close(proceed)
	other := <-finished
	if other.err != nil {
		t.Fatal(other.err)
	}
	store.ReleasePrepared(other.p)
}

func TestDataVolumeFailedSyncBlocksRoutesUntilDuplicateReplayRebuildsRAM(t *testing.T) {
	ctx := context.Background()
	top := newTopology(t, 4)
	store := openVolumeStore(t, top, 8, 1)
	payload := []byte("durable route replay")
	ref := chunk.Ref{Hash: chunk.Hash(payload), RawSize: int64(len(payload)), StoredSize: int64(len(payload)), Codec: "raw"}
	if err := store.PutChunk(ctx, ref, bytes.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	ref, err := store.ResolveChunkReference(ctx, ref.Hash, ref.RawSize)
	if err != nil {
		t.Fatal(err)
	}
	old, err := store.ResolveVolume(ctx, ref.DataVolumeID)
	if err != nil {
		t.Fatal(err)
	}
	next := cloneVolume(old)
	next.Epoch++
	next.Sealed = true
	for _, member := range top.Members() {
		found := false
		for _, replica := range old.Replicas {
			found = found || replica.NodeID == member.NodeID
		}
		if !found {
			next.Replicas[0] = Replica{member.NodeID, member.StorageIncarnation}
			break
		}
	}
	const restoredIdentity = "clusterstore/v1:restored-authority-original-path"
	b, err := json.Marshal(indexMutation{Version: 1, Identity: restoredIdentity, Volume: &next, VolumeExpected: volumeFingerprint(old)})
	if err != nil {
		t.Fatal(err)
	}
	injected := errors.New("injected fdatasync failure")
	var calls int
	store.syncIndex = func() error {
		calls++
		if calls == 1 {
			return injected
		}
		return store.db.Sync()
	}
	if err := store.Apply(ctx, 77, b); !errors.Is(err, injected) {
		t.Fatalf("Sync failure=%v", err)
	}
	if _, err := store.ResolveReference(ctx, ref); !errors.Is(err, injected) {
		t.Fatalf("failed Sync exposed a stale RAM route: %v", err)
	}
	key, _ := chunk.Key(ref.Hash)
	if _, err := store.Lookup(ctx, key); !errors.Is(err, injected) {
		t.Fatalf("failed Sync exposed a native index row: %v", err)
	}
	if err := store.Put(ctx, "new", bytes.NewReader(payload), int64(len(payload))); !errors.Is(err, injected) {
		t.Fatalf("failed Sync admitted another publication: %v", err)
	}
	if err := store.Snapshot(ctx, &bytes.Buffer{}); !errors.Is(err, injected) {
		t.Fatalf("failed Sync exposed a native snapshot: %v", err)
	}
	if err := store.WalkRecords(ctx, nil); !errors.Is(err, injected) {
		t.Fatalf("failed Sync exposed an index walk: %v", err)
	}
	if err := store.Apply(ctx, 77, b); err != nil {
		t.Fatal(err)
	}
	routed, err := store.ResolveVolume(ctx, next.ID)
	if err != nil || volumeFingerprint(routed) != volumeFingerprint(next) {
		t.Fatalf("duplicate replay skipped RAM rebuild: %+v %v", routed, err)
	}
	if identity := store.StorageIdentity(); identity != restoredIdentity {
		t.Fatalf("duplicate replay skipped storage identity rebuild: %q", identity)
	}
	record, err := store.ResolveReference(ctx, ref)
	if err != nil || !sameReplicas(record.Replicas, next.Replicas) {
		t.Fatalf("recovered precise route=%+v %v", record, err)
	}
}

func TestDataVolumeMaintenanceMovesWholeGroupOrKeepsOldMap(t *testing.T) {
	ctx := context.Background()
	top := newTopology(t, 4)
	store := openVolumeStore(t, top, 8, 1)
	var refs []chunk.Ref
	for i := 0; i < 2; i++ {
		raw := []byte(fmt.Sprintf("volume member %d", i))
		key, _ := chunk.Key(chunk.Hash(raw))
		if err := store.Put(ctx, key, bytes.NewReader(raw), int64(len(raw))); err != nil {
			t.Fatal(err)
		}
		r, err := store.Lookup(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		refs = append(refs, r.Reference())
	}
	before, err := store.ResolveVolume(ctx, refs[0].DataVolumeID)
	if err != nil {
		t.Fatal(err)
	}
	if refs[0].DataVolumeID != refs[1].DataVolumeID {
		t.Fatal("fixture did not share a volume")
	}
	drain := before.Replicas[0]
	top.mu.Lock()
	for i := range top.members {
		if top.members[i].NodeID == drain.NodeID {
			top.members[i].Draining = true
		}
	}
	top.mu.Unlock()
	var target *testNode
	for id, node := range top.nodes {
		found := false
		for _, r := range before.Replicas {
			found = found || r.NodeID == id
		}
		if !found {
			target = node
		}
	}
	var puts atomic.Int32
	original := target.h.Config.Handler
	target.h.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && puts.Add(1) == 2 {
			http.Error(w, "second copy failed", 503)
			return
		}
		original.ServeHTTP(w, r)
	})
	opts := testMaintenanceOptions()
	opts.MaxObjects = 1
	if report, err := store.Rebalance(ctx, opts); err == nil || report.Copied != 0 {
		t.Fatalf("partial volume accepted budget: %+v %v", report, err)
	}
	opts.MaxObjects = 8
	if _, err := store.Rebalance(ctx, opts); err == nil {
		t.Fatal("partial volume upload changed route")
	}
	after, err := store.ResolveVolume(ctx, before.ID)
	if err != nil || !sameReplicas(before.Replicas, after.Replicas) {
		t.Fatalf("failed group moved: %+v %v", after, err)
	}
	for _, ref := range refs {
		r, err := store.ResolveReference(ctx, ref)
		if err != nil || !sameReplicas(r.Replicas, before.Replicas) {
			t.Fatal("one object escaped the old group")
		}
	}
	if report, err := store.Rebalance(ctx, opts); err != nil || report.Moved != 1 || report.Scanned != 2 || report.Copied != 2 {
		t.Fatalf("whole group move=%+v %v", report, err)
	}
	after, err = store.ResolveVolume(ctx, before.ID)
	if err != nil || sameReplicas(before.Replicas, after.Replicas) {
		t.Fatalf("group failed to move: %+v %v", after, err)
	}
	for _, ref := range refs {
		r, err := store.ResolveReference(ctx, ref)
		if err != nil || !sameReplicas(r.Replicas, after.Replicas) {
			t.Fatal("objects disagree on volume map")
		}
		key, _ := chunk.Key(ref.Hash)
		payload := readObject(t, store, key)
		if chunk.Hash(payload) != ref.Hash {
			t.Fatal("group migration corrupted bytes")
		}
	}
}
