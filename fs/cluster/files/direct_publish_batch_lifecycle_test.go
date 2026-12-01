package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
)

type publicationBatchPUTCounter struct {
	base http.RoundTripper
	puts atomic.Int64
}

func (c *publicationBatchPUTCounter) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method == http.MethodPut {
		c.puts.Add(1)
	}
	return c.base.RoundTrip(r)
}

func (c *publicationBatchPUTCounter) CloseIdleConnections() {
	if closer, ok := c.base.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}

// The spans are intentionally supplied directly to the leaf-page helper, so
// this tests the 63/64/65 publication boundary without changing volume CDC
// bounds or pretending the normal 64 KiB fixture creates 65 FastCDC leaves.
// Every leaf still receives real RF3 PUTs and a signed publication RPC.
func TestDirectPublishBatchLeafPages63Through65(t *testing.T) {
	for _, count := range []int{63, 64, 65} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			f := newPublishBatchFixture(t, nil, "raw")
			var pages []int
			client, calls := newPublishCommitClient(t, f, false, func(_ context.Context, method string, raw json.RawMessage, next func() (any, error)) (any, error) {
				if method == "direct.publish_batch" {
					var q request
					if err := json.Unmarshal(raw, &q); err != nil {
						return nil, err
					}
					if len(raw) > directPublishBatchBytes || len(q.Publications) > directPublishBatchObjects {
						return nil, errors.New("oversized publication page reached the wire")
					}
					pages = append(pages, len(q.Publications))
				}
				return next()
			})
			remote := publishCommitFile(t, client, "pages")
			body := publicationBatchBody(count * 512)
			begun, err := remote.call(t.Context(), "direct.begin", request{Size: int64(len(body))})
			if err != nil || begun.Direct == nil {
				t.Fatalf("begin: %v", err)
			}
			plan := *begun.Direct
			defer remote.abortDirect(plan.ID)
			spans := make([]chunk.Span, count)
			probes := make([]contentProbe, count)
			for i := range spans {
				spans[i] = chunk.Span{Start: i * 512, End: (i + 1) * 512}
				probes[i] = contentProbe{Hash: chunk.Hash(body[spans[i].Start:spans[i].End]), RawSize: 512}
			}
			refs, err := remote.uploadBatchLeaves(t.Context(), &plan, body, spans, probes, make([]directObject, count))
			if err != nil || len(refs) != count {
				t.Fatalf("leaf pages: count=%d refs=%d err=%v", count, len(refs), err)
			}
			if len(pages) != (count+63)/64 || pages[0] != min(count, 64) || (count == 65 && pages[1] != 1) || calls.count("direct.publish") != 0 || calls.count("direct.commit") != 0 {
				t.Fatalf("unexpected pages or mapping/scalar fallback: pages=%v", pages)
			}
			for i, ref := range refs {
				key, _ := chunk.Key(ref.Hash)
				reader, err := f.server.cfg.Store.Get(t.Context(), key)
				if err != nil {
					t.Fatal(err)
				}
				got, readErr := io.ReadAll(reader)
				closeErr := reader.Close()
				if readErr != nil || closeErr != nil || !bytes.Equal(got, body[spans[i].Start:spans[i].End]) {
					t.Fatalf("published leaf %d differs: read=%v close=%v", i, readErr, closeErr)
				}
			}
		})
	}
}

func TestDirectPublishBatchAppendSecondWindowRenewsAfterPUTs(t *testing.T) {
	leases := newTestWriterLeases()
	f := newPublishBatchFixture(t, func(cfg *ServerConfig) {
		cfg.Leases, cfg.PlanTTL = leases, 4*time.Second
	}, "raw")
	client, calls := newPublishCommitClient(t, f, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		result, err := next()
		if method == "volume" && err == nil {
			r := result.(reply)
			v := *r.Volume
			// This peer has plan renewal but no object-ticket renewal. Only
			// the new page's post-PUT renewal can cross the half-life here.
			v.WriterRenewObjects = false
			r.Volume = &v
			result = r
		}
		return result, err
	})
	transport := &publishCommitDelayedPUTReplies{base: client.http.Transport}
	client.http = &http.Client{Transport: transport}
	remote := publishCommitFile(t, client, "renew-second-window")
	body := publicationBatchBody(128 << 10)
	begin, err := remote.call(t.Context(), "direct.append", request{Size: int64(len(body))})
	if err != nil || begin.Direct == nil {
		t.Fatalf("append begin: %v", err)
	}
	plan := *begin.Direct
	defer remote.abortDirect(plan.ID)
	first, err := remote.uploadWindow(t.Context(), &plan, body[:64<<10], 0)
	if err != nil {
		t.Fatal(err)
	}
	old := plan
	window := plan
	window.Index, window.Ref, window.Leaves = 1, wireRef{}, nil
	after := window.RenewAfter.Add(20 * time.Millisecond)
	transport.after.Store(&after)
	second, err := remote.uploadWindow(t.Context(), &window, body[64<<10:], 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	if calls.count("direct.renew") != 1 || calls.count("direct.renew_object") != 0 || window.Index != 1 || window.Ref.ref() != (chunk.Ref{}) || window.LeaseEpoch <= old.LeaseEpoch || window.LeaseFence != old.LeaseFence || !window.Expires.After(old.Expires) {
		t.Fatalf("second-window renewal lost its exact lease/window: before=%+v after=%+v", old, window)
	}
	// This plain fixture intentionally has no strict external-admission
	// namespace. The separate three-voter admission regression performs the
	// final direct.commit; this test ends after the renewed publication window
	// so it cannot mistake an unsupported fixture for a renewal failure.
	if first.ref() == (chunk.Ref{}) || second.ref() == (chunk.Ref{}) {
		t.Fatal("renewal test did not return canonical window references")
	}
}

type publicationBatchHeldPUTReplies struct {
	base     http.RoundTripper
	accepted chan struct{}
	canceled chan struct{}
	release  chan struct{}
	joined   atomic.Int64
}

func (h *publicationBatchHeldPUTReplies) RoundTrip(r *http.Request) (*http.Response, error) {
	response, err := h.base.RoundTrip(r)
	if err != nil || r.Method != http.MethodPut {
		return response, err
	}
	defer h.joined.Add(1)
	h.accepted <- struct{}{}
	<-r.Context().Done()
	h.canceled <- struct{}{}
	<-h.release // Hold the real accepted PUT worker after cancellation.
	_ = response.Body.Close()
	return nil, r.Context().Err()
}

func TestDirectPublishBatchCanceledPUTsJoinBeforeReturn(t *testing.T) {
	f := newPublishBatchFixture(t, nil, "raw")
	client, calls := newPublishCommitClient(t, f, false, nil)
	transport := &publicationBatchHeldPUTReplies{base: client.http.Transport, accepted: make(chan struct{}, 3), canceled: make(chan struct{}, 3), release: make(chan struct{})}
	client.http = &http.Client{Transport: transport}
	remote := publishCommitFile(t, client, "cancel-joined-puts")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := remote.WriteAt(ctx, publicationBatchBody(64<<10), 0); done <- err }()
	for range 3 {
		select {
		case <-transport.accepted:
		case <-time.After(5 * time.Second):
			close(transport.release)
			t.Fatal("RF3 PUT was not durably accepted before cancellation")
		}
	}
	cancel()
	for range 3 {
		select {
		case <-transport.canceled:
		case <-time.After(5 * time.Second):
			close(transport.release)
			t.Fatal("PUT worker did not observe cancellation")
		}
	}
	select {
	case err := <-done:
		close(transport.release)
		t.Fatalf("write returned before its PUT workers joined: %v", err)
	default:
	}
	close(transport.release)
	select {
	case err := <-done:
		if err == nil || transport.joined.Load() != 3 {
			t.Fatalf("canceled PUTs not joined: err=%v joined=%d", err, transport.joined.Load())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("canceled write did not join PUT workers")
	}
	if calls.count("direct.publish_batch") != 0 || calls.count("direct.publish") != 0 || calls.count("direct.commit") != 0 {
		t.Fatal("canceled incomplete page was published or mapped")
	}
}

func TestDirectPublishBatchCloseJoinsCanceledPublication(t *testing.T) {
	entered, canceled := make(chan struct{}), make(chan struct{})
	f := newPublishBatchFixture(t, func(cfg *ServerConfig) {
		cfg.Store.SetBatchCommitter(func(ctx context.Context, _ func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) error {
			close(entered)
			<-ctx.Done()
			close(canceled)
			return ctx.Err()
		})
	}, "raw")
	remote := publishCommitFile(t, f.client, "close-publication")
	done := make(chan error, 1)
	go func() { _, err := remote.WriteAt(t.Context(), publicationBatchBody(64<<10), 0); done <- err }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("batch did not reach its owned committer")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := f.server.Close(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-canceled:
	default:
		t.Fatal("Server.Close returned before the batch callback joined")
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("closed publication was acknowledged")
		}
	case <-ctx.Done():
		t.Fatal("Server.Close left a live write owner")
	}
	f.server.mu.Lock()
	remaining := len(f.server.leases)
	f.server.mu.Unlock()
	if remaining != 0 {
		t.Fatal("Server.Close retained a canceled publication lease")
	}
}

func TestDirectPublishBatchQuiesceWaitsForPublication(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var store *clusterstore.Store
	f := newPublishBatchFixture(t, func(cfg *ServerConfig) {
		store = cfg.Store
		store.SetBatchCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) error {
			sequence, err := store.AppliedSequence(ctx)
			if err != nil {
				return err
			}
			payloads, err := prepare(ctx, sequence+1)
			if err != nil {
				return err
			}
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			for i, payload := range payloads {
				if err := store.Apply(ctx, sequence+1+uint64(i), payload.Payload); err != nil {
					return err
				}
			}
			return nil
		})
	}, "raw")
	remote := publishCommitFile(t, f.client, "quiesce-publication")
	body := publicationBatchBody(8 << 10)
	begin, err := remote.call(t.Context(), "direct.begin", request{Size: int64(len(body))})
	if err != nil || begin.Direct == nil {
		t.Fatalf("begin: %v", err)
	}
	plan := *begin.Direct
	defer remote.abortDirect(plan.ID)
	var items []directPublication
	for _, raw := range [][]byte{body[:4<<10], body[4<<10:]} {
		obj, receipts, err := remote.uploadLeaf(t.Context(), &plan, raw, chunk.Hash(raw), directObject{})
		if err != nil {
			t.Fatal(err)
		}
		items = append(items, directPublication{ObjectID: obj.ID, Receipts: receipts})
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	publication := make(chan error, 1)
	go func() {
		_, err := remote.call(ctx, "direct.publish_batch", request{Lease: plan.ID, Publications: items})
		publication <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	captured := make(chan struct{})
	quiesced := make(chan error, 1)
	go func() { quiesced <- f.server.Quiesce(ctx, func() error { close(captured); return nil }) }()
	select {
	case <-captured:
		close(release)
		t.Fatal("Quiesce captured while publication still owned the state/file gates")
	default:
	}
	close(release)
	if err := <-publication; err != nil {
		t.Fatal(err)
	}
	if err := <-quiesced; err != nil {
		t.Fatal(err)
	}
	select {
	case <-captured:
	default:
		t.Fatal("Quiesce did not capture after publication joined")
	}
	entry := publishCommitSnapshot(t, f, remote.Inode())
	if entry.Size != 0 || len(entry.Chunks) != 0 {
		t.Fatal("publication-only RPC implicitly committed the mapping")
	}
}
