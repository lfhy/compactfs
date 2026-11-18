package files

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

type volumeCountingCodec struct {
	codec.Codec
	calls atomic.Int64
	ready chan<- struct{}
	gate  <-chan struct{}
}

func (c *volumeCountingCodec) Encode(ctx context.Context, raw []byte, dst io.Writer) (codec.Stats, error) {
	c.calls.Add(1)
	if c.ready != nil {
		select {
		case c.ready <- struct{}{}:
		case <-ctx.Done():
			return codec.Stats{}, ctx.Err()
		}
		select {
		case <-c.gate:
		case <-ctx.Done():
			return codec.Stats{}, ctx.Err()
		}
	}
	return c.Codec.Encode(ctx, raw, dst)
}

type volumeCountingTransport struct {
	http.RoundTripper
	puts atomic.Int64
	gets atomic.Int64
}

func (c *volumeCountingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	switch r.Method {
	case http.MethodPut:
		c.puts.Add(1)
	case http.MethodGet:
		c.gets.Add(1)
	}
	return c.RoundTripper.RoundTrip(r)
}

func volumeCountDataRequests(t *testing.T, client *Client) *volumeCountingTransport {
	t.Helper()
	original := client.http.Transport
	base := original
	if base == nil {
		base = http.DefaultTransport
	}
	counted := &volumeCountingTransport{RoundTripper: base}
	client.http.Transport = counted
	// Restore the concrete transport before fixture cleanup closes idle sockets.
	t.Cleanup(func() { client.http.Transport = original })
	return counted
}

func volumeDedupPayload(size int) []byte {
	raw := make([]byte, size)
	seed := uint32(0x4b1d21af)
	for i := range raw {
		raw[i] = byte(i / 4096 % 251)
		if i%4096 < 64 {
			seed ^= seed << 13
			seed ^= seed >> 17
			seed ^= seed << 5
			raw[i] = byte(seed)
		}
	}
	return raw
}

func volumeFileReferences(t *testing.T, f *directFixture, inode uint64) []chunk.Ref {
	t.Helper()
	entry, err := f.core.Namespace().GetDataEntry(inode)
	if err != nil {
		t.Fatal(err)
	}
	if len(entry.Chunks) == 0 {
		t.Fatal("committed file has no references")
	}
	for _, parent := range entry.Chunks {
		leaves, err := chunk.LeafRefs(parent)
		if err != nil {
			t.Fatal(err)
		}
		for _, ref := range leaves {
			if ref.DataVolumeID == "" || ref.EncodedHash == "" {
				t.Fatalf("committed leaf lacks its data locator: %+v", ref)
			}
			if err := chunk.ValidateLocation(ref); err != nil {
				t.Fatal(err)
			}
			record, err := f.server.cfg.Store.ResolveReference(context.Background(), ref)
			if err != nil || record.Reference() != ref {
				t.Fatalf("RAM volume route changed reference: record=%+v err=%v ref=%+v", record, err, ref)
			}
		}
	}
	return entry.Chunks
}

type volumeStorageUsage struct {
	records  int
	objects  int
	physical int64
	encoded  int64
}

// Inspect the real Data payloads, rather than inferring physical savings from
// the number of metadata references or the deduplication response alone.
func volumeMeasureStorage(t *testing.T, f *directFixture) volumeStorageUsage {
	t.Helper()
	ctx := context.Background()
	usage := volumeStorageUsage{}
	records := make(map[string]clusterstore.Record)
	err := f.server.cfg.Store.WalkRecords(ctx, func(_ string, record clusterstore.Record) error {
		id := record.Descriptor.ObjectID
		if _, ok := records[id]; ok {
			return fmt.Errorf("multiple content records for object %s", id)
		}
		if len(record.Replicas) != 3 {
			return fmt.Errorf("object %s has %d replicas, want RF3", id, len(record.Replicas))
		}
		records[id] = record
		usage.records++
		usage.encoded += record.Descriptor.EncodedSize
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	const prefix = "clusterdata/v1/objects/"
	seen := make(map[string]int)
	for node, storage := range f.dataBackends {
		objects, err := storage.List(ctx, prefix)
		if err != nil {
			t.Fatal(err)
		}
		for _, object := range objects {
			id := object.Key[len(prefix):]
			record, ok := records[id]
			if !ok {
				t.Fatalf("unindexed physical object %s on %s", id, node)
			}
			found := false
			for _, replica := range record.Replicas {
				found = found || replica.NodeID == node
			}
			if !found {
				t.Fatalf("object %s resides on unplanned replica %s", id, node)
			}
			reader, err := storage.Get(ctx, object.Key)
			if err != nil {
				t.Fatal(err)
			}
			encoded, err := io.ReadAll(reader)
			closeErr := reader.Close()
			if err != nil || closeErr != nil {
				t.Fatalf("read physical object: %v, close: %v", err, closeErr)
			}
			if object.Size != record.Descriptor.EncodedSize || int64(len(encoded)) != object.Size || chunk.Hash(encoded) != record.Descriptor.EncodedHash {
				t.Fatalf("physical object %s differs from canonical descriptor", id)
			}
			seen[id]++
			usage.objects++
			usage.physical += object.Size
		}
	}
	for id := range records {
		if seen[id] != 3 {
			t.Fatalf("object %s has %d physical copies, want RF3", id, seen[id])
		}
	}
	if usage.records == 0 || usage.objects != 3*usage.records || usage.physical != 3*usage.encoded {
		t.Fatalf("incorrect physical RF3 accounting: %+v", usage)
	}
	return usage
}

func volumeReadback(t *testing.T, ctx context.Context, client *Client, inode uint64, want []byte) {
	t.Helper()
	file, err := client.OpenData(ctx, inode)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := file.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	got := make([]byte, len(want))
	if n, err := file.ReadAt(ctx, got, 0); err != nil || n != len(want) || !bytes.Equal(got, want) {
		t.Fatalf("cross-client readback n=%d err=%v equal=%t", n, err, bytes.Equal(got, want))
	}
}

func TestDirectVolumeDedupSkipsEncodingAndUploads(t *testing.T) {
	for _, cdc := range []bool{false, true} {
		t.Run(fmt.Sprintf("cdc=%t", cdc), func(t *testing.T) {
			f := newDirectFixture(t, cdc)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			firstEncoder := &volumeCountingCodec{Codec: f.client.encoder}
			f.client.encoder = firstEncoder
			first, err := f.client.CreateData(ctx, 1, "first", 0600)
			if err != nil {
				t.Fatal(err)
			}
			raw := volumeDedupPayload(3*(64<<10) + 12<<10)
			if n, err := first.WriteAt(ctx, raw, 0); err != nil || n != len(raw) {
				t.Fatalf("initial write n=%d err=%v", n, err)
			}
			if firstEncoder.calls.Load() == 0 {
				t.Fatal("initial write did not exercise encoding")
			}
			firstRefs := volumeFileReferences(t, f, first.Inode())
			before := volumeMeasureStorage(t, f)
			secondEncoder := &volumeCountingCodec{Codec: f.peer.encoder}
			f.peer.encoder = secondEncoder
			dataRequests := volumeCountDataRequests(t, f.peer)
			second, err := f.peer.CreateData(ctx, 1, "second", 0600)
			if err != nil {
				t.Fatal(err)
			}
			beforeCalls := f.calls.Load()
			if n, err := second.WriteAt(ctx, raw, 0); err != nil || n != len(raw) {
				t.Fatalf("deduplicated write n=%d err=%v", n, err)
			}
			if got := secondEncoder.calls.Load(); got != 0 {
				t.Fatalf("dedup hit encoded %d leaves", got)
			}
			if dataRequests.puts.Load() != 0 || dataRequests.gets.Load() != 0 {
				t.Fatalf("dedup client transferred data: PUT=%d GET=%d", dataRequests.puts.Load(), dataRequests.gets.Load())
			}
			if !cdc && f.calls.Load() != beforeCalls {
				t.Fatalf("fixed dedup hit issued %d Data requests", f.calls.Load()-beforeCalls)
			}
			if refs := volumeFileReferences(t, f, second.Inode()); !reflect.DeepEqual(refs, firstRefs) {
				t.Fatalf("duplicate file did not reuse canonical references: first=%+v second=%+v", firstRefs, refs)
			}
			if after := volumeMeasureStorage(t, f); after != before {
				t.Fatalf("duplicate write increased physical storage: before=%+v after=%+v", before, after)
			}
			volumeReadback(t, ctx, f.peer, first.Inode(), raw)
			volumeReadback(t, ctx, f.client, second.Inode(), raw)
			if err := first.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if err := f.client.Unlink(ctx, 1, "first", meta.UnlinkNonDirectory); err != nil {
				t.Fatal(err)
			}
			volumeReadback(t, ctx, f.client, second.Inode(), raw)
			if after := volumeMeasureStorage(t, f); after != before {
				t.Fatalf("unlink changed shared physical objects: before=%+v after=%+v", before, after)
			}
			if err := second.Close(ctx); err != nil {
				t.Fatal(err)
			}
			t.Logf("shared %d content records / %d RF3 payloads: logical=%d bytes per file, encoded=%d bytes, physical=%d bytes", before.records, before.objects, len(raw), before.encoded, before.physical)
		})
	}
}

func TestDirectVolumeDedupPreservesStoredCodec(t *testing.T) {
	for _, cdc := range []bool{false, true} {
		for _, firstCodec := range []string{"raw", "gzip"} {
			t.Run(fmt.Sprintf("cdc=%t/first=%s", cdc, firstCodec), func(t *testing.T) {
				f := newDirectFixture(t, cdc, firstCodec)
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				first, err := f.client.CreateData(ctx, 1, "first-codec", 0600)
				if err != nil {
					t.Fatal(err)
				}
				raw := volumeDedupPayload(64 << 10)
				if n, err := first.WriteAt(ctx, raw, 0); err != nil || n != len(raw) {
					t.Fatalf("initial write n=%d err=%v", n, err)
				}
				firstRefs := volumeFileReferences(t, f, first.Inode())
				for _, parent := range firstRefs {
					leaves, err := chunk.LeafRefs(parent)
					if err != nil {
						t.Fatal(err)
					}
					for _, leaf := range leaves {
						if leaf.Codec != firstCodec {
							t.Fatalf("initial leaf codec %q, want %q", leaf.Codec, firstCodec)
						}
					}
				}
				before := volumeMeasureStorage(t, f)
				secondCodec := "gzip"
				if firstCodec == "gzip" {
					secondCodec = "raw"
				}
				encoder, err := chunk.CPUCodec(secondCodec)
				if err != nil {
					t.Fatal(err)
				}
				counted := &volumeCountingCodec{Codec: encoder}
				f.peer.encoder = counted
				requests := volumeCountDataRequests(t, f.peer)
				second, err := f.peer.CreateData(ctx, 1, "second-codec", 0600)
				if err != nil {
					t.Fatal(err)
				}
				if n, err := second.WriteAt(ctx, raw, 0); err != nil || n != len(raw) {
					t.Fatalf("cross-codec duplicate n=%d err=%v", n, err)
				}
				if counted.calls.Load() != 0 || requests.puts.Load() != 0 || requests.gets.Load() != 0 {
					t.Fatalf("cross-codec hit encoded or transferred data: encode=%d PUT=%d GET=%d", counted.calls.Load(), requests.puts.Load(), requests.gets.Load())
				}
				if refs := volumeFileReferences(t, f, second.Inode()); !reflect.DeepEqual(firstRefs, refs) {
					t.Fatalf("cross-codec hit replaced stored representation: first=%+v second=%+v", firstRefs, refs)
				}
				if after := volumeMeasureStorage(t, f); after != before {
					t.Fatalf("cross-codec duplicate increased disk usage: before=%+v after=%+v", before, after)
				}
				volumeReadback(t, ctx, f.client, second.Inode(), raw)
				if err := first.Close(ctx); err != nil {
					t.Fatal(err)
				}
				if err := second.Close(ctx); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestDirectVolumeConcurrentClientsPublishCanonicalLocator(t *testing.T) {
	f := newDirectFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ready := make(chan struct{}, 2)
	gate := make(chan struct{})
	var release sync.Once
	defer release.Do(func() { close(gate) })
	f.client.encoder = &volumeCountingCodec{Codec: f.client.encoder, ready: ready, gate: gate}
	f.peer.encoder = &volumeCountingCodec{Codec: f.peer.encoder, ready: ready, gate: gate}
	files := make([]core.DataFile, 2)
	for i, client := range []*Client{f.client, f.peer} {
		file, err := client.CreateData(ctx, 1, fmt.Sprintf("concurrent-%d", i), 0600)
		if err != nil {
			t.Fatal(err)
		}
		files[i] = file
	}
	raw := volumeDedupPayload(64 << 10)
	results := make(chan error, 2)
	for _, file := range files {
		go func(file core.DataFile) {
			n, err := file.WriteAt(ctx, raw, 0)
			if err == nil && n != len(raw) {
				err = io.ErrShortWrite
			}
			results <- err
		}(file)
	}
	for range files {
		select {
		case <-ready:
		case <-ctx.Done():
			t.Fatal("both independent clients did not reach their encoding barrier")
		}
	}
	release.Do(func() { close(gate) })
	for range files {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	first := volumeFileReferences(t, f, files[0].Inode())
	second := volumeFileReferences(t, f, files[1].Inode())
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("concurrent clients committed different canonical locators: first=%+v second=%+v", first, second)
	}
	usage := volumeMeasureStorage(t, f)
	if usage.records != 1 {
		t.Fatalf("concurrent same-content publication created %d records", usage.records)
	}
	volumeReadback(t, ctx, f.peer, files[0].Inode(), raw)
	volumeReadback(t, ctx, f.client, files[1].Inode(), raw)
	for _, file := range files {
		if err := file.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDirectVolumeIssueFailureReleasesPendingCapacity(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// Each Data node can admit exactly one window. A leaked first reservation
	// therefore prevents a different content key from writing after Auth recovers.
	for i := range f.server.cfg.Store.Members() {
		members := f.server.cfg.Store.Members()
		members[i].Capacity = 128 << 10
		members[i].FreeBytes = 64 << 10
	}
	var unavailable atomic.Bool
	unavailable.Store(true)
	f.server.mu.Lock()
	f.server.cfg.Issue = func(ctx context.Context, principal string, grant cluster.Grant) (cluster.Credentials, error) {
		if unavailable.Load() {
			return cluster.Credentials{}, errors.New("test Auth temporarily unavailable")
		}
		if err := ctx.Err(); err != nil {
			return cluster.Credentials{}, err
		}
		return f.server.cfg.Authority.Issue(principal, grant)
	}
	f.server.mu.Unlock()
	file, err := f.client.CreateData(ctx, 1, "auth-recovery", 0)
	if err != nil {
		t.Fatal(err)
	}
	raw := volumeDedupPayload(64 << 10)
	before := f.calls.Load()
	if n, err := file.WriteAt(ctx, raw, 0); err == nil || n != 0 {
		t.Fatalf("Auth failure confirmed write n=%d err=%v", n, err)
	}
	if f.calls.Load() != before {
		t.Fatal("Auth failure sent Data payload before obtaining its grant")
	}
	f.server.mu.Lock()
	leases := len(f.server.leases)
	f.server.mu.Unlock()
	if leases != 0 {
		t.Fatalf("failed write retained %d direct leases", leases)
	}
	entry, err := f.core.Namespace().GetDataEntry(file.Inode())
	if err != nil || entry.Size != 0 || len(entry.Chunks) != 0 {
		t.Fatalf("Auth failure published file data: %+v err=%v", entry, err)
	}
	unavailable.Store(false)
	raw[0] ^= 0xff // Avoid reusing the failed request's pending content key.
	if n, err := file.WriteAt(ctx, raw, 0); err != nil || n != len(raw) {
		t.Fatalf("Auth recovery could not reclaim pending capacity: n=%d err=%v", n, err)
	}
	usage := volumeMeasureStorage(t, f)
	if usage.records != 1 || usage.physical != 3*int64(len(raw)) {
		t.Fatalf("unexpected recovered physical usage: %+v", usage)
	}
	volumeReadback(t, ctx, f.peer, file.Inode(), raw)
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestDirectVolumeServerCloseReleasesPendingCapacity(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for i := range f.server.cfg.Store.Members() {
		members := f.server.cfg.Store.Members()
		members[i].Capacity = 128 << 10
		members[i].FreeBytes = 64 << 10
	}
	file, err := f.client.CreateData(ctx, 1, "unfinished", 0)
	if err != nil {
		t.Fatal(err)
	}
	raw := volumeDedupPayload(64 << 10)
	begin, err := file.(*File).call(ctx, "direct.begin", request{Offset: 0, Size: int64(len(raw))})
	if err != nil || begin.Direct == nil {
		t.Fatalf("begin unpublished upload: %v", err)
	}
	descriptor, err := clusterdata.NewDescriptor(chunk.Hash(raw), int64(len(raw)), "raw", raw)
	if err != nil {
		t.Fatal(err)
	}
	ref := chunk.Ref{Hash: descriptor.RawHash, RawSize: descriptor.RawSize, StoredSize: descriptor.EncodedSize, Codec: descriptor.Codec}
	prepared, err := file.(*File).call(ctx, "direct.prepare", request{Lease: begin.Direct.ID, Descriptor: &descriptor, Reference: toWire(ref)})
	if err != nil || prepared.Object == nil || prepared.Object.Existing || len(prepared.Object.Grants) != 3 {
		t.Fatalf("prepare unfinished RF3 upload: %+v err=%v", prepared.Object, err)
	}
	if err := f.server.Close(ctx); err != nil {
		t.Fatal(err)
	}
	f.server.mu.Lock()
	leases := len(f.server.leases)
	f.server.mu.Unlock()
	if leases != 0 {
		t.Fatalf("closed service retains %d direct leases", leases)
	}
	// The shared placement Store belongs to the caller and outlives this files
	// service. Its next owner must reclaim capacity before the old lease's TTL.
	raw[0] ^= 0xff
	descriptor, err = clusterdata.NewDescriptor(chunk.Hash(raw), int64(len(raw)), "raw", raw)
	if err != nil {
		t.Fatal(err)
	}
	key, _ := chunk.Key(descriptor.RawHash)
	next, err := f.server.cfg.Store.Prepare(ctx, key, descriptor)
	if err != nil {
		t.Fatalf("reusing Store after service Close leaked capacity: %v", err)
	}
	if next.Existing || next.Record.DataVolumeID == "" {
		t.Fatalf("new owner received invalid upload reservation: %+v", next)
	}
	if err := f.server.cfg.Store.Abort(ctx, next); err != nil {
		t.Fatal(err)
	}
}
