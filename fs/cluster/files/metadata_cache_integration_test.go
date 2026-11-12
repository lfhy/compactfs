package files

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

type metadataCountingAccess struct {
	core.Access
	attrs, lookups, pages atomic.Int64
}

func (a *metadataCountingAccess) GetAttr(ctx context.Context, inode uint64) (meta.Entry, error) {
	a.attrs.Add(1)
	return a.Access.GetAttr(ctx, inode)
}
func (a *metadataCountingAccess) Lookup(ctx context.Context, parent uint64, name string) (meta.Entry, error) {
	a.lookups.Add(1)
	return a.Access.Lookup(ctx, parent, name)
}
func (a *metadataCountingAccess) ReadDirectory(ctx context.Context, parent uint64, cursor string, limit int) ([]meta.Entry, error) {
	a.pages.Add(1)
	return a.Access.ReadDirectory(ctx, parent, cursor, limit)
}

func enableFixtureMetadataChanges(t *testing.T, f *integrationFixture) *metadataCountingAccess {
	t.Helper()
	if _, err := f.storage.Namespace().EnableChangeJournal(32); err != nil {
		t.Fatal(err)
	}
	f.server.cfg.ReadMetadataChanges = func(ctx context.Context, after meta.ChangeCursor, limit int) (meta.ChangePage, error) {
		if err := ctx.Err(); err != nil {
			return meta.ChangePage{}, err
		}
		return f.storage.Namespace().ReadChanges(after, limit)
	}
	counts := &metadataCountingAccess{Access: f.storage}
	f.server.cfg.FileSystem = counts
	return counts
}
func dialFixtureMetadataCache(t *testing.T, f *integrationFixture, key string) *Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := Dial(ctx, ClientConfig{Server: f.http.URL, ClusterID: "integration", NodeID: "meta", AccessKeyID: key, SecretAccessKey: integrationSecret, MetadataCache: &MetadataCacheConfig{TTL: 10 * time.Second}})
	if err != nil {
		t.Fatal(err)
	}
	f.clients = append(f.clients, c)
	return c
}
func awaitMetadataCache(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if condition() {
			return
		}
		select {
		case <-deadline.C:
			t.Fatal("metadata cache condition timed out")
		case <-tick.C:
		}
	}
}
func cacheEpoch(c *Client) uint64 {
	c.metadataCache.mu.Lock()
	defer c.metadataCache.mu.Unlock()
	return c.metadataCache.epoch
}
func awaitJournalCaughtUp(t *testing.T, f *integrationFixture, c *Client) {
	t.Helper()
	// An empty cache deliberately invalidates on the next publication. Wait
	// until a read remains cached across a complete long-poll sample instead of
	// depending on scheduling between the publisher and subscription worker.
	head, err := f.storage.Namespace().ReadChanges(meta.ChangeCursor{}, 1)
	if err != nil {
		t.Fatal(err)
	}
	awaitMetadataCache(t, func() bool {
		c.metadataCache.mu.Lock()
		defer c.metadataCache.mu.Unlock()
		cursor := c.metadataCache.cursor
		return c.metadataCache.healthy && cursor.Incarnation == head.Head.Incarnation && cursor.Generation == head.Head.Generation && cursor.Sequence >= head.Head.Sequence
	})
}

func TestMetadataCacheDefaultStrictAndThreeQueryHits(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	counts := enableFixtureMetadataChanges(t, f)
	strict := f.dial("writer", nil)
	ctx := context.Background()
	entry, err := strict.Create(ctx, 1, "entry", meta.KindFile, 0600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	cached := dialFixtureMetadataCache(t, f, "reader")
	for i := 0; i < 4; i++ {
		if _, err := strict.GetAttr(ctx, entry.Inode); err != nil {
			t.Fatal(err)
		}
	}
	if counts.attrs.Load() != 4 {
		t.Fatalf("strict queries=%d", counts.attrs.Load())
	}
	for i := 0; i < 4; i++ {
		if _, err := cached.GetAttr(ctx, entry.Inode); err != nil {
			t.Fatal(err)
		}
		if _, err := cached.Lookup(ctx, 1, "entry"); err != nil {
			t.Fatal(err)
		}
		page, err := cached.ReadDirectory(ctx, 1, "", 64)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) != 1 || page[0].Name != "entry" {
			t.Fatalf("page=%+v", page)
		}
		page[0].Name = "caller mutation"
	}
	if counts.attrs.Load() != 5 || counts.lookups.Load() != 1 || counts.pages.Load() != 1 {
		t.Fatalf("cache RPCs attr=%d lookup=%d pages=%d", counts.attrs.Load(), counts.lookups.Load(), counts.pages.Load())
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := cached.GetAttr(cancelCtx, entry.Inode); !errors.Is(err, context.Canceled) {
		t.Fatalf("cached cancelled read=%v", err)
	}
	// A negative lookup must neither turn off the feed nor create a negative entry.
	if _, err := cached.Lookup(ctx, 1, "missing"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatal(err)
	}
	cached.metadataCache.mu.Lock()
	healthy := cached.metadataCache.healthy
	cached.metadataCache.mu.Unlock()
	if !healthy {
		t.Fatal("normal namespace miss disabled invalidation")
	}
}

func TestMetadataCacheOwnWritesAndRemoteAliasDirectoryChanges(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	enableFixtureMetadataChanges(t, f)
	cached := dialFixtureMetadataCache(t, f, "writer")
	peer := f.dial("writer", nil)
	ctx := context.Background()
	entry, err := cached.Create(ctx, 1, "one", meta.KindFile, 0600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = cached.GetAttr(ctx, entry.Inode); err != nil {
		t.Fatal(err)
	}
	mode := uint32(0640)
	if _, err = cached.SetAttr(ctx, entry.Inode, core.AttrUpdate{Mode: &mode}); err != nil {
		t.Fatal(err)
	}
	got, err := cached.GetAttr(ctx, entry.Inode)
	if err != nil || got.Mode != mode {
		t.Fatalf("own setattr stale: %+v %v", got, err)
	}
	if _, err = peer.Link(ctx, entry.Inode, 1, "alias"); err != nil {
		t.Fatal(err)
	}
	awaitJournalCaughtUp(t, f, cached)
	if _, err = cached.Lookup(ctx, 1, "alias"); err != nil {
		t.Fatal(err)
	}
	if _, err = cached.ReadDirectory(ctx, 1, "", 64); err != nil {
		t.Fatal(err)
	}
	mode = 0660
	if _, err = peer.SetAttr(ctx, entry.Inode, core.AttrUpdate{Mode: &mode}); err != nil {
		t.Fatal(err)
	}
	awaitJournalCaughtUp(t, f, cached)
	alias, err := cached.Lookup(ctx, 1, "alias")
	if err != nil || alias.Mode != mode || alias.Name != "alias" {
		t.Fatalf("alias stale=%+v %v", alias, err)
	}
	page, err := cached.ReadDirectory(ctx, 1, "", 64)
	if err != nil {
		t.Fatal(err)
	}
	for _, child := range page {
		if child.Mode != mode {
			t.Fatalf("directory child stale=%+v", child)
		}
	}
	if err = peer.RenameEntry(ctx, 1, "alias", 1, "renamed"); err != nil {
		t.Fatal(err)
	}
	awaitJournalCaughtUp(t, f, cached)
	if _, err = cached.Lookup(ctx, 1, "alias"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("old name=%v", err)
	}
	if _, err = cached.Lookup(ctx, 1, "renamed"); err != nil {
		t.Fatal(err)
	}
	// Legacy HTTP body commit is outside write.plan's control RPC. The outer
	// WriteAt guard must fence the entire transfer as well as direct commits.
	file, err := cached.OpenData(ctx, entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = cached.GetAttr(ctx, entry.Inode); err != nil {
		t.Fatal(err)
	}
	if _, err = file.WriteAt(ctx, []byte("written"), 0); err != nil {
		t.Fatal(err)
	}
	got, err = cached.GetAttr(ctx, entry.Inode)
	if err != nil || got.Size != 7 {
		t.Fatalf("own HTTP write stale=%+v %v", got, err)
	}
	if err = file.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestMetadataCacheGateEpochDisconnectAndClose(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	enableFixtureMetadataChanges(t, f)
	var denied atomic.Bool
	var term atomic.Uint64
	term.Store(1)
	f.server.cfg.Gate = func(context.Context) error {
		if denied.Load() {
			return syscall.EACCES
		}
		return nil
	}
	f.server.cfg.MetadataCacheEpoch = func() string {
		if term.Load() == 1 {
			return "term-1"
		}
		return "term-2"
	}
	cached := dialFixtureMetadataCache(t, f, "writer")
	ctx := context.Background()
	if _, err := cached.GetAttr(ctx, 1); err != nil {
		t.Fatal(err)
	}
	oldEpoch := cacheEpoch(cached)
	term.Store(2)
	awaitMetadataCache(t, func() bool {
		cached.metadataCache.mu.Lock()
		defer cached.metadataCache.mu.Unlock()
		return cached.metadataCache.authorityEpoch == "term-2" && cached.metadataCache.epoch > oldEpoch && len(cached.metadataCache.items) == 0
	})
	if _, err := cached.GetAttr(ctx, 1); err != nil {
		t.Fatal(err)
	}
	denied.Store(true)
	awaitMetadataCache(t, func() bool {
		cached.metadataCache.mu.Lock()
		defer cached.metadataCache.mu.Unlock()
		return !cached.metadataCache.healthy
	})
	if _, err := cached.GetAttr(ctx, 1); !errors.Is(err, syscall.EACCES) {
		t.Fatalf("Gate bypass=%v", err)
	}
	denied.Store(false)
	awaitMetadataCache(t, func() bool {
		cached.metadataCache.mu.Lock()
		defer cached.metadataCache.mu.Unlock()
		return cached.metadataCache.healthy
	})
	generation := cached.connectionGeneration()
	cached.connectionMu.RLock()
	oldRPC := cached.rpc
	cached.connectionMu.RUnlock()
	if err := oldRPC.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := cached.GetAttr(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if cached.connectionGeneration() <= generation {
		t.Fatal("cached read hid closed connection")
	}
	if err := cached.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := cached.GetAttr(ctx, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("read after close=%v", err)
	}
}

func TestMetadataCacheRequiresEnabledHealthyFeed(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	cfg := ClientConfig{Server: f.http.URL, ClusterID: "integration", NodeID: "meta", AccessKeyID: "reader", SecretAccessKey: integrationSecret, MetadataCache: &MetadataCacheConfig{TTL: time.Second}}
	if c, err := Dial(context.Background(), cfg); err == nil {
		_ = c.Close()
		t.Fatal("cache dial accepted unsupported feed")
	}
	// Explicit feature callback with disabled journal must fail, not silently
	// become a TTL-only cache with no live invalidation.
	f.server.cfg.ReadMetadataChanges = func(_ context.Context, a meta.ChangeCursor, n int) (meta.ChangePage, error) {
		return f.storage.Namespace().ReadChanges(a, n)
	}
	if c, err := Dial(context.Background(), cfg); err == nil {
		_ = c.Close()
		t.Fatal("cache dial accepted disabled journal")
	}
}

func TestMetadataLongPollReleasesPrincipalGuardWhileWaiting(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	enableFixtureMetadataChanges(t, f)
	client := f.dial("reader", nil)
	initial, err := client.call(context.Background(), "metadata.changes", request{})
	if err != nil {
		t.Fatal(err)
	}
	// Principal release after each sample must happen before the long poll
	// finishes. This is event ordering rather than a 250ms performance assertion.
	released := make(chan struct{})
	var once sync.Once
	f.server.cfg.BeginPrincipal = func(context.Context, cluster.Principal) (func(), error) {
		return func() { once.Do(func() { close(released) }) }, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := client.call(ctx, "metadata.changes", request{ChangesAfter: initial.Changes.Page.Next})
		result <- err
	}()
	select {
	case <-released:
	case <-time.After(2 * time.Second):
		t.Fatal("principal guard held while waiting")
	}
	select {
	case err := <-result:
		t.Fatalf("poll finished before waiting: %v", err)
	default:
	}
	cancel()
	select {
	case <-result:
	case <-time.After(2 * time.Second):
		t.Fatal("poll ignored cancellation")
	}
}

func TestMetadataLongPollChecksAuthorityOnlyAtReplyBoundaries(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	enableFixtureMetadataChanges(t, f)
	var gates, reads atomic.Int64
	read := f.server.cfg.ReadMetadataChanges
	f.server.cfg.Gate = func(context.Context) error { gates.Add(1); return nil }
	f.server.cfg.ReadMetadataChanges = func(ctx context.Context, a meta.ChangeCursor, n int) (meta.ChangePage, error) {
		reads.Add(1)
		return read(ctx, a, n)
	}
	client := f.dial("reader", nil)
	initial, err := client.call(context.Background(), "metadata.changes", request{})
	if err != nil {
		t.Fatal(err)
	}
	gates.Store(0)
	reads.Store(0)
	if _, err := client.call(context.Background(), "metadata.changes", request{ChangesAfter: initial.Changes.Page.Next}); err != nil {
		t.Fatal(err)
	}
	if gates.Load() != 2 || reads.Load() < 3 {
		t.Fatalf("expected two authority checks and RAM-only waiting: gates=%d reads=%d", gates.Load(), reads.Load())
	}
}

func TestMetadataCacheNamespaceFeedIsolation(t *testing.T) {
	f := newNamespaceFixture(t)
	servers := []*Server{f.root, f.root.namespace("scope-a"), f.root.namespace("scope-b")}
	for _, server := range servers {
		storage := server.cfg.FileSystem.(*core.FileSystem)
		if _, err := storage.Namespace().EnableChangeJournal(32); err != nil {
			t.Fatal(err)
		}
		server.cfg.ReadMetadataChanges = func(ctx context.Context, a meta.ChangeCursor, n int) (meta.ChangePage, error) {
			if err := ctx.Err(); err != nil {
				return meta.ChangePage{}, err
			}
			return storage.Namespace().ReadChanges(a, n)
		}
	}
	dial := func(key, namespace string) *Client {
		t.Helper()
		c, err := Dial(context.Background(), ClientConfig{Server: f.url, ClusterID: "namespaces", NodeID: "meta", AccessKeyID: key, SecretAccessKey: integrationSecret, NamespaceID: namespace, MetadataCache: &MetadataCacheConfig{TTL: 10 * time.Second}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := c.Close(); err != nil {
				t.Error(err)
			}
		})
		return c
	}
	a, b := dial("a1", "scope-a"), dial("b", "scope-b")
	ctx := context.Background()
	left, err := a.Create(ctx, 1, "shared-name", meta.KindFile, 0600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	right, err := b.Create(ctx, 1, "shared-name", meta.KindFile, 0640, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if left.Inode != right.Inode {
		t.Fatal("test requires same numeric inode in independent scopes")
	}
	// Wait for each creation's own journal event before checking unrelated epochs.
	awaitMetadataCache(t, func() bool {
		b.metadataCache.mu.Lock()
		defer b.metadataCache.mu.Unlock()
		page, err := servers[2].cfg.FileSystem.(*core.FileSystem).Namespace().ReadChanges(meta.ChangeCursor{}, 1)
		return err == nil && b.metadataCache.cursor == page.Head
	})
	if _, err = b.Lookup(ctx, 1, "shared-name"); err != nil {
		t.Fatal(err)
	}
	oldBEpoch := cacheEpoch(b)
	peer := f.dial(t, "a2", "scope-a")
	mode := uint32(0660)
	if _, err = peer.SetAttr(ctx, left.Inode, core.AttrUpdate{Mode: &mode}); err != nil {
		t.Fatal(err)
	}
	awaitMetadataCache(t, func() bool { got, err := a.Lookup(ctx, 1, "shared-name"); return err == nil && got.Mode == mode })
	got, err := b.Lookup(ctx, 1, "shared-name")
	if err != nil || got.Mode != 0640 || cacheEpoch(b) != oldBEpoch {
		t.Fatalf("scope-a event affected scope-b: entry=%+v epoch=%d/%d err=%v", got, cacheEpoch(b), oldBEpoch, err)
	}
	// A foreign journal cursor requests a reset of the authenticated namespace;
	// it cannot select or disclose another namespace's event stream.
	b.metadataCache.mu.Lock()
	foreign := b.metadataCache.cursor
	b.metadataCache.mu.Unlock()
	r, err := peer.call(ctx, "metadata.changes", request{ChangesAfter: foreign})
	if err != nil {
		t.Fatal(err)
	}
	if r.Changes == nil || r.Changes.NamespaceID != "scope-a" || !r.Changes.Page.Reset || r.Changes.Page.Head.Incarnation == foreign.Incarnation {
		t.Fatalf("foreign cursor crossed scope: %+v", r.Changes)
	}
}
