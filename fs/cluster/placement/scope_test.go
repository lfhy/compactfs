package placement

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

func scopedStore(t *testing.T, s *Store, namespace string) *Store {
	t.Helper()
	view, err := s.Scope(namespace)
	if err != nil {
		t.Fatal(err)
	}
	return view
}

func TestScopedRF3BackendIsolationRestartAndMaintenanceSnapshot(t *testing.T) {
	ctx := context.Background()
	top := newTopology(t, 3)
	index := filepath.Join(t.TempDir(), "placement.db")
	root := top.Open(t, index)
	a, b := scopedStore(t, root, "namespace-a"), scopedStore(t, root, "namespace-b")
	if a.storeState != root.storeState || b.storeState != root.storeState {
		t.Fatal("scope copied root locks or authority state")
	}
	if a.StorageIdentity() == b.StorageIdentity() || a.StorageIdentity() == root.StorageIdentity() {
		t.Fatal("backend ownership identity crossed namespaces")
	}
	payload := []byte("identical bytes must remain distinct physical namespace objects")
	for _, view := range []*Store{root, a, b} {
		if err := view.PutImmutable(ctx, "chunks/same", bytes.NewReader(payload), int64(len(payload))); err != nil {
			t.Fatal(err)
		}
	}
	var ids []string
	for _, view := range []*Store{root, a, b} {
		if !bytes.Equal(readObject(t, view, "chunks/same"), payload) {
			t.Fatal("scope readback mismatch")
		}
		record, err := view.Lookup(ctx, "chunks/same")
		if err != nil || record.Descriptor.NamespaceID != view.NamespaceID() {
			t.Fatalf("descriptor scope: %+v %v", record, err)
		}
		ids = append(ids, record.Descriptor.ObjectID)
		listed, err := view.List(ctx, "")
		if err != nil || len(listed) != 1 || listed[0].Key != "chunks/same" {
			t.Fatalf("scope listing leaked other keys: %+v %v", listed, err)
		}
	}
	if ids[0] == ids[1] || ids[1] == ids[2] || ids[0] == ids[2] {
		t.Fatal("namespace representations deduplicated")
	}
	if err := a.PutImmutable(ctx, "private", bytes.NewReader([]byte("A")), 1); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Lookup(ctx, "private"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("cross scope lookup: %v", err)
	}
	if err := a.Delete(ctx, "chunks/same"); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Get(ctx, "chunks/same"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("scoped delete failed: %v", err)
	}
	if !bytes.Equal(readObject(t, b, "chunks/same"), payload) || !bytes.Equal(readObject(t, root, "chunks/same"), payload) {
		t.Fatal("delete crossed namespace")
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Stat(ctx, "chunks/same"); err != nil {
		t.Fatal("borrowed Close closed shared DB", err)
	}
	filename := filepath.Join(t.TempDir(), "snapshot.db")
	file, err := os.Create(filename)
	if err != nil {
		t.Fatal(err)
	}
	if err := root.Snapshot(ctx, file); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	seen := map[string]string{}
	if err := WalkSnapshotRecords(ctx, filename, SnapshotLimits{}, func(key string, record Record) error {
		ns, logical, err := UnscopeKey(key)
		if err != nil {
			return err
		}
		if ns != record.Descriptor.NamespaceID {
			t.Fatal("snapshot key/descriptor namespace diverged")
		}
		seen[key] = logical
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 3 {
		t.Fatalf("all-namespace snapshot count=%d", len(seen))
	}
	if err := root.Close(); err != nil {
		t.Fatal(err)
	}
	root = top.Open(t, index)
	defer root.Close()
	a, b = scopedStore(t, root, "namespace-a"), scopedStore(t, root, "namespace-b")
	if string(readObject(t, a, "private")) != "A" || !bytes.Equal(readObject(t, b, "chunks/same"), payload) {
		t.Fatal("scoped reopen lost content")
	}
}

func TestScopedPreparePublishRejectsCrossNamespaceAndSharesCommitter(t *testing.T) {
	ctx := context.Background()
	top := newTopology(t, 3)
	root := top.Open(t, filepath.Join(t.TempDir(), "index.db"))
	defer root.Close()
	a, b := scopedStore(t, root, "a"), scopedStore(t, root, "b")
	var mu sync.Mutex
	sequence := uint64(0)
	root.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		mu.Lock()
		defer mu.Unlock()
		sequence++
		payload, err := prepare(ctx, sequence)
		if err != nil {
			return err
		}
		return root.Apply(ctx, sequence, payload)
	})
	payload := []byte("published direct upload")
	d, err := clusterdata.NewScopedDescriptor("a", chunk.Hash(payload), int64(len(payload)), "raw", payload)
	if err != nil {
		t.Fatal(err)
	}
	p, err := a.Prepare(ctx, "chunk", d)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Prepare(ctx, "chunk", d); err == nil {
		t.Fatal("Prepare accepted foreign descriptor namespace")
	}
	legacy, _ := clusterdata.NewDescriptor(chunk.Hash(payload), int64(len(payload)), "raw", payload)
	if _, err := a.Prepare(ctx, "chunk", legacy); err == nil {
		t.Fatal("Prepare silently upgraded unbound descriptor")
	}
	var receipts []clusterdata.Receipt
	for _, replica := range p.Record.Replicas {
		receipts = append(receipts, clusterdata.Receipt{Transfer: clusterdata.Transfer{Descriptor: d, NodeID: replica.NodeID, StorageIncarnation: replica.StorageIncarnation, UploadID: p.UploadID, AttemptID: p.AttemptID}, DurableAt: time.Now()})
	}
	if _, err := b.Publish(ctx, p, receipts); err == nil {
		t.Fatal("Publish accepted foreign prepared namespace")
	}
	if _, err := a.Publish(ctx, p, receipts); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Lookup(ctx, "chunk"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatal("published record leaked to b", err)
	}
	var wg sync.WaitGroup
	failures := make(chan error, 2)
	for _, view := range []*Store{a, b} {
		wg.Add(1)
		go func(view *Store) {
			defer wg.Done()
			failures <- view.PutImmutable(ctx, "same-key", bytes.NewReader(payload), int64(len(payload)))
		}(view)
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		if err != nil {
			t.Fatal(err)
		}
	}
	if sequence != 6 {
		t.Fatalf("shared committer sequence=%d want 3 volumes plus 3 objects", sequence)
	}
	if seq, err := root.AppliedSequence(ctx); err != nil || seq != sequence {
		t.Fatalf("shared domain marker=%d err=%v", seq, err)
	}
	if a.StorageIdentity() == b.StorageIdentity() {
		t.Fatal("committer overwrote scoped identities")
	}
	key, _ := ScopedKey("a", "chunk")
	record, _ := a.Lookup(ctx, "chunk")
	record.Descriptor.NamespaceID = "b"
	record.Descriptor.ObjectID = record.Descriptor.ID()
	invalid, _ := json.Marshal(indexMutation{Version: 1, Key: key, Record: &record})
	if err := root.Apply(ctx, sequence+1, invalid); err == nil {
		t.Fatal("replication accepted cross-namespace physical index key")
	}
	if seq, _ := root.AppliedSequence(ctx); seq != sequence {
		t.Fatal("invalid namespace mutation advanced authority marker")
	}
}

func TestScopedKeyCannotBeAddressedFromDefaultBackend(t *testing.T) {
	key, err := ScopedKey("ns", "path/key")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ScopedKey("", key); err == nil {
		t.Fatal("default namespace accepted physical scoped key")
	}
	if ns, logical, err := UnscopeKey(key); err != nil || ns != "ns" || logical != "path/key" {
		t.Fatalf("scope key decode: %q %q %v", ns, logical, err)
	}
	for _, invalid := range []string{"../ns", "bad\x00id", "a/b", "a\\b"} {
		if _, err := ScopedKey(invalid, "key"); err == nil {
			t.Fatal("accepted invalid namespace", invalid)
		}
	}
}
