package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math/rand"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/lfhy/compactfs/fs/meta"
)

// This mechanism fixture retains the original authenticated Files/RF3 HTTP
// setup but installs an explicit local ordered committer before NewServer.
// It is not a quorum fixture; the separate consensus test supplies that proof.
func newPublishBatchFixture(t *testing.T, configure func(*ServerConfig), names ...string) *directFixture {
	t.Helper()
	return newDirectFixtureConfigured(t, true, func(cfg *ServerConfig) {
		store := cfg.Store
		sequence, err := store.AppliedSequence(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		gate := make(chan struct{}, 1)
		acquire := func(ctx context.Context) error {
			select {
			case gate <- struct{}{}:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		store.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
			if err := acquire(ctx); err != nil {
				return err
			}
			defer func() { <-gate }()
			payload, err := prepare(ctx, sequence+1)
			if err != nil {
				return err
			}
			if err := store.Apply(ctx, sequence+1, payload); err != nil {
				return err
			}
			sequence++
			return nil
		})
		store.SetBatchCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) error {
			if err := acquire(ctx); err != nil {
				return err
			}
			defer func() { <-gate }()
			payloads, err := prepare(ctx, sequence+1)
			if err != nil {
				return err
			}
			for _, command := range payloads {
				if err := store.Apply(ctx, sequence+1, command.Payload); err != nil {
					return err
				}
				sequence++
			}
			return nil
		})
		if configure != nil {
			configure(cfg)
		}
	}, names...)
}

func publicationBatchBody(size int) []byte {
	body := make([]byte, size)
	_, _ = rand.New(rand.NewSource(1946)).Read(body)
	return body
}

func TestDirectPublishBatchCDCWriteAndAppend(t *testing.T) {
	for _, appendMode := range []bool{false, true} {
		name := "write"
		if appendMode {
			name = "append"
		}
		t.Run(name, func(t *testing.T) {
			f := newPublishBatchFixture(t, nil, "raw")
			client, calls := newPublishCommitClient(t, f, false, nil)
			if !client.info.PublishBatch {
				t.Fatal("weighted-capable CDC store did not advertise publication batches")
			}
			remote := publishCommitFile(t, client, name)
			body := publicationBatchBody(64 << 10)
			if appendMode {
				body = publicationBatchBody(128 << 10)
			}
			calls.reset()
			if appendMode {
				off, n, err := remote.Append(t.Context(), body)
				if err != nil || off != 0 || n != len(body) {
					t.Fatalf("append offset=%d n=%d err=%v", off, n, err)
				}
			} else if n, err := remote.WriteAt(t.Context(), body, 0); err != nil || n != len(body) {
				t.Fatalf("write n=%d err=%v", n, err)
			}
			wantPages := 1
			if appendMode {
				wantPages = 2
			}
			if calls.count("direct.publish_batch") != wantPages || calls.count("direct.publish") != 0 || calls.count("direct.publish_commit") != 0 || calls.count("direct.commit") != 1 || calls.count("direct.prepare") < wantPages*2 {
				t.Fatalf("batch/scalar/combined/mapping/prepare=%d/%d/%d/%d/%d", calls.count("direct.publish_batch"), calls.count("direct.publish"), calls.count("direct.publish_commit"), calls.count("direct.commit"), calls.count("direct.prepare"))
			}
			got := make([]byte, len(body))
			if n, err := remote.ReadAt(t.Context(), got, 0); err != nil || n != len(got) || !bytes.Equal(got, body) {
				t.Fatalf("full payload readback n=%d err=%v", n, err)
			}
			// All canonical hits avoid both PUT and publication. The manifest
			// and mapping still go through the original final commit.
			if !appendMode {
				calls.reset()
				puts := &publicationBatchPUTCounter{base: client.http.Transport}
				client.http = &http.Client{Transport: puts}
				if n, err := remote.WriteAt(t.Context(), body, 0); err != nil || n != len(body) {
					t.Fatalf("all-existing write n=%d err=%v", n, err)
				}
				if calls.count("direct.publish_batch") != 0 || calls.count("direct.publish") != 0 || calls.count("direct.prepare") != 0 || calls.count("direct.commit") != 1 || puts.puts.Load() != 0 {
					t.Fatalf("all-existing CDC uploaded/published: PUT=%d batch=%d scalar=%d prepare=%d mapping=%d", puts.puts.Load(), calls.count("direct.publish_batch"), calls.count("direct.publish"), calls.count("direct.prepare"), calls.count("direct.commit"))
				}
			}
		})
	}
}

func TestDirectPublishBatchSingleCDCLeafRetainsScalar(t *testing.T) {
	f := newPublishBatchFixture(t, nil, "raw")
	client, calls := newPublishCommitClient(t, f, false, nil)
	remote := publishCommitFile(t, client, "one-leaf")
	if _, err := remote.WriteAt(t.Context(), []byte("one CDC leaf"), 0); err != nil {
		t.Fatal(err)
	}
	if calls.count("direct.publish_batch") != 0 || calls.count("direct.publish") != 1 || calls.count("direct.commit") != 1 {
		t.Fatal("single CDC leaf changed its original scalar lane")
	}
}

func TestDirectPublishBatchInvalidSuffixNeverPublishesPrefix(t *testing.T) {
	for _, scenario := range []string{"bad-last-signature", "duplicate-id", "unknown-id", "client-reference", "client-descriptor", "client-CAS", "too-many", "expired-prepared"} {
		t.Run(scenario, func(t *testing.T) {
			f := newPublishBatchFixture(t, nil, "raw")
			remote := publishCommitFile(t, f.client, scenario)
			body := publicationBatchBody(8 << 10)
			begun, err := remote.call(t.Context(), "direct.begin", request{Size: int64(len(body))})
			if err != nil || begun.Direct == nil {
				t.Fatalf("begin: %v", err)
			}
			plan := *begun.Direct
			defer remote.abortDirect(plan.ID)
			var publications []directPublication
			for _, raw := range [][]byte{body[:4<<10], body[4<<10:]} {
				obj, receipts, err := remote.uploadLeaf(t.Context(), &plan, raw, chunk.Hash(raw), directObject{})
				if err != nil || obj.Existing {
					t.Fatalf("RF3 upload: %v", err)
				}
				publications = append(publications, directPublication{ObjectID: obj.ID, Receipts: receipts})
			}
			q := request{Lease: plan.ID, Publications: publications}
			switch scenario {
			case "bad-last-signature":
				q.Publications[1].Receipts[2].Signature = "bad-signature"
			case "duplicate-id":
				q.Publications[1].ObjectID = q.Publications[0].ObjectID
			case "unknown-id":
				q.Publications[1].ObjectID = "outside-owned-plan"
			case "client-reference":
				q.Reference = toWire(chunk.Ref{Hash: chunk.Hash(body)})
			case "client-descriptor":
				q.Descriptor = &q.Publications[0].Receipts[0].Descriptor
			case "client-CAS":
				q.Expected = &meta.EntryVersion{}
			case "too-many":
				q.Publications = make([]directPublication, directPublishBatchObjects+1)
			case "expired-prepared":
				f.server.mu.Lock()
				f.server.leases[plan.ID].objects[q.Publications[1].ObjectID].prepared.Expires = time.Now().Add(-time.Second)
				f.server.mu.Unlock()
			}
			before, err := f.server.cfg.Store.AppliedSequence(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			result, err := remote.call(t.Context(), "direct.publish_batch", q)
			if err == nil || len(result.Objects) != 0 {
				t.Fatalf("invalid suffix returned canonical prefix: %+v err=%v", result, err)
			}
			after, err := f.server.cfg.Store.AppliedSequence(t.Context())
			if err != nil || before != after {
				t.Fatalf("invalid suffix advanced native marker %d -> %d: %v", before, after, err)
			}
			for _, raw := range [][]byte{body[:4<<10], body[4<<10:]} {
				key, _ := chunk.Key(chunk.Hash(raw))
				if _, err := f.server.cfg.Store.Lookup(t.Context(), key); !errors.Is(err, backend.ErrNotFound) {
					t.Fatalf("invalid suffix published a prefix: %v", err)
				}
			}
		})
	}
}

func TestDirectPublishBatchFailedOrMalformedReplyNeverFallsBack(t *testing.T) {
	for _, scenario := range []string{"lost-ACK", "short", "wrong-ID", "wrong-hash", "wrong-size", "unknown-codec", "extra-grant"} {
		t.Run(scenario, func(t *testing.T) {
			f := newPublishBatchFixture(t, nil, "raw")
			client, calls := newPublishCommitClient(t, f, false, func(ctx context.Context, method string, raw json.RawMessage, next func() (any, error)) (any, error) {
				result, err := next()
				if method != "direct.publish_batch" || err != nil {
					return result, err
				}
				r := result.(reply)
				if r.Errno != 0 || len(r.Objects) < 2 {
					return result, errors.New("publication did not complete before reply injection")
				}
				switch scenario {
				case "lost-ACK":
					return nil, cluster.Error(cluster.CodeUnavailable, "ACK deliberately withheld after durable publication")
				case "short":
					r.Objects = r.Objects[:1]
				case "wrong-ID":
					r.Objects[1].ID = "wrong-owned-ID"
				case "wrong-hash":
					r.Objects[1].Ref.Hash = chunk.Hash([]byte("wrong"))
				case "wrong-size":
					r.Objects[1].Ref.RawSize++
				case "unknown-codec":
					r.Objects[1].Ref.Codec = "unknown-publication-codec"
				case "extra-grant":
					r.Objects[1].Grants = []dataGrant{{}}
				}
				return r, nil
			})
			remote := publishCommitFile(t, client, scenario)
			body := publicationBatchBody(64 << 10)
			if n, err := remote.WriteAt(t.Context(), body, 0); err == nil || n != 0 {
				t.Fatalf("bad/unknown reply accepted n=%d err=%v", n, err)
			}
			if calls.count("direct.publish_batch") != 1 || calls.count("direct.publish") != 0 || calls.count("direct.commit") != 0 {
				t.Fatal("failed publication was replayed, scalar-fallback or mapped")
			}
			entry := publishCommitSnapshot(t, f, remote.Inode())
			if entry.Size != 0 || len(entry.Chunks) != 0 {
				t.Fatalf("failed reply published an inode mapping: %+v", entry)
			}
			options := chunk.ChunkingOptions{Mode: chunk.FastCDC, MinSize: 4 << 10, AvgSize: 16 << 10, MaxSize: 32 << 10}
			spans, err := options.ContentSpans(body)
			if err != nil {
				t.Fatal(err)
			}
			for _, span := range spans {
				key, _ := chunk.Key(chunk.Hash(body[span.Start:span.End]))
				if _, err := f.server.cfg.Store.Lookup(t.Context(), key); err != nil {
					t.Fatalf("failed ACK erased durable placement: %v", err)
				}
			}
		})
	}
}

func TestDirectPublishBatchRequestBoundsIncludeEnvelopeFields(t *testing.T) {
	f := newPublishBatchFixture(t, nil, "raw")
	remote := publishCommitFile(t, f.client, "bounds")
	page := make([]pendingPublication, directPublishBatchObjects)
	for i := range page {
		page[i].publication.ObjectID = "small-owned-ID"
	}
	if _, err := remote.publicationBatchRequest("lease", page); err != nil {
		t.Fatal(err)
	}
	if _, err := remote.publicationBatchRequest("lease", append(page, pendingPublication{})); !errors.Is(err, syscall.E2BIG) {
		t.Fatalf("65 items escaped bound: %v", err)
	}
	// ObjectID is deliberately near the JSON limit here, to check exact bytes
	// rather than a receipt-length estimate. Quotes require JSON escaping.
	page = page[:1]
	page[0].publication.ObjectID = strings.Repeat("\"", directPublishBatchBytes/2)
	if _, err := remote.publicationBatchRequest("lease", page); !errors.Is(err, syscall.E2BIG) {
		t.Fatalf("escaped fields and session/handle overhead escaped bound: %v", err)
	}
}

func TestDirectPublishBatchRequestSizeMatchesCanonicalMarshal(t *testing.T) {
	f := newPublishBatchFixture(t, nil, "raw")
	remote := publishCommitFile(t, f.client, "size")
	for _, count := range []int{1, 63, 64, 65} {
		page := make([]pendingPublication, count)
		for i := range page {
			publication := directPublication{
				ObjectID: strings.Repeat("quote\"\\", (i%3)+1),
				Receipts: []clusterdata.Receipt{
					{Transfer: clusterdata.Transfer{NodeID: "data-a"}, Signature: strings.Repeat("sig\"", 3)},
					{Transfer: clusterdata.Transfer{NodeID: "data-b"}, Signature: strings.Repeat("sig\\", 2)},
					{Transfer: clusterdata.Transfer{NodeID: "data-c"}, Signature: strings.Repeat("sig/", 2)},
				},
			}
			encoded, err := json.Marshal(publication)
			if err != nil {
				t.Fatal(err)
			}
			page[i] = pendingPublication{publication: publication, encodedSize: len(encoded)}
		}
		q, err := remote.publicationBatchRequest("lease-quote", page)
		if count > directPublishBatchObjects {
			if err == nil {
				t.Fatal("65-item request escaped object bound")
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		wire, err := json.Marshal(q)
		if err != nil {
			t.Fatal(err)
		}
		size, err := remote.publicationBatchRequestSize("lease-quote", page)
		if err != nil {
			t.Fatal(err)
		}
		if size != len(wire) {
			t.Fatalf("count=%d estimated=%d wire=%d", count, size, len(wire))
		}
	}
}

func TestDirectPublishBatchRequestSizeCacheTracksSession(t *testing.T) {
	f := newPublishBatchFixture(t, nil, "raw")
	remote := publishCommitFile(t, f.client, "size-cache")
	publication := directPublication{ObjectID: `quote"\\`, Receipts: []clusterdata.Receipt{
		{Transfer: clusterdata.Transfer{NodeID: "data-a"}, Signature: `sig"\\`},
		{Transfer: clusterdata.Transfer{NodeID: "data-b"}, Signature: `sig/`},
		{Transfer: clusterdata.Transfer{NodeID: "data-c"}, Signature: `sig`},
	}}
	encoded, err := json.Marshal(publication)
	if err != nil {
		t.Fatal(err)
	}
	var cache publicationBatchSizeCache
	for _, session := range []string{"session-a", "session-b"} {
		remote.client.connectionMu.Lock()
		remote.client.session = session
		remote.client.connectionMu.Unlock()
		size, err := remote.publicationBatchRequestSizeWithEncodedCached("lease", 1, len(encoded), &cache)
		if err != nil {
			t.Fatal(err)
		}
		q := request{Lease: "lease", Session: session, Handle: remote.id, Publications: []directPublication{publication}}
		wire, err := json.Marshal(q)
		if err != nil {
			t.Fatal(err)
		}
		if size != len(wire) {
			t.Fatalf("session=%q cached size=%d canonical size=%d", session, size, len(wire))
		}
		if cache.session != session || !cache.valid {
			t.Fatalf("cache did not bind session %q: %+v", session, cache)
		}
	}
}

func TestDirectPublishBatchCapabilityCannotChangeOnReconnect(t *testing.T) {
	for _, initial := range []bool{false, true} {
		f := newReconnectFixture(t, func(v *VolumeInfo, _ *ClientConfig) { v.PublishBatch = initial })
		v := *f.volume.Load()
		v.PublishBatch = !initial
		f.volume.Store(&v)
		f.disconnect()
		if _, err := f.client.GetAttr(t.Context(), 1); !errors.Is(err, syscall.ESTALE) {
			t.Fatalf("changed publication capability accepted: %v", err)
		}
		if f.client.connectionGeneration() != 1 || f.client.info.PublishBatch != initial {
			t.Fatal("reconnect changed immutable publication capability")
		}
	}
}
