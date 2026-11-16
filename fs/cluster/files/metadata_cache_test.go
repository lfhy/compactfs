package files

import (
	"errors"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

var metadataUnitNow = time.Unix(1700000000, 123)

const metadataUnitGeneration = 7

func metadataUnitCursor(sequence uint64) meta.ChangeCursor {
	return meta.ChangeCursor{Incarnation: [16]byte{1}, Generation: 2, Sequence: sequence}
}

func metadataUnitChanges(sequence uint64, reset bool) metadataChangeReply {
	cursor := metadataUnitCursor(sequence)
	return metadataChangeReply{Instance: "server-instance", Epoch: "authority-1", Page: meta.ChangePage{Head: cursor, Next: cursor, Reset: reset}}
}

func metadataUnitCache(t *testing.T, cfg MetadataCacheConfig) *metadataCache {
	t.Helper()
	m, err := newMetadataCache(&cfg)
	if err != nil {
		t.Fatal(err)
	}
	m.applyChanges(metadataUnitGeneration, metadataUnitChanges(0, true), metadataUnitNow)
	return m
}

func metadataUnitPut(t *testing.T, m *metadataCache, key metadataKey, r reply) {
	t.Helper()
	_, token, _ := m.get(key, metadataUnitGeneration, metadataUnitNow)
	if !token.valid {
		t.Fatal("healthy cache did not issue a fetch token")
	}
	m.put(key, r, token, metadataUnitGeneration, metadataUnitNow)
}

func metadataUnitRequireHit(t *testing.T, m *metadataCache, key metadataKey, want bool) reply {
	t.Helper()
	r, _, hit := m.get(key, metadataUnitGeneration, metadataUnitNow)
	if hit != want {
		t.Fatalf("key %+v: hit=%t want=%t", key, hit, want)
	}
	return r
}

func metadataUnitCheckBounds(t *testing.T, m *metadataCache) {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.items) > m.cfg.MaxEntries || m.bytes > m.cfg.MaxBytes || m.bytes < 0 || len(m.items) != m.lru.Len() {
		t.Fatalf("cache bounds: items=%d lru=%d bytes=%d limits=%d/%d", len(m.items), m.lru.Len(), m.bytes, m.cfg.MaxEntries, m.cfg.MaxBytes)
	}
	var bytes int64
	for element := m.lru.Front(); element != nil; element = element.Next() {
		item := element.Value.(*metadataItem)
		if m.items[item.key] != element {
			t.Fatalf("LRU item missing from map: %+v", item.key)
		}
		bytes += item.bytes
		for _, inode := range item.dependencies {
			if _, exists := m.byInode[inode][item.key]; !exists {
				t.Fatalf("missing dependency: inode=%d key=%+v", inode, item.key)
			}
		}
	}
	if bytes != m.bytes {
		t.Fatalf("byte accounting: sum=%d reported=%d", bytes, m.bytes)
	}
	for inode, keys := range m.byInode {
		if len(keys) == 0 {
			t.Fatalf("empty reverse-index set for inode=%d", inode)
		}
		for key := range keys {
			if m.items[key] == nil {
				t.Fatalf("dangling reverse index: inode=%d key=%+v", inode, key)
			}
		}
	}
}

func TestMetadataCacheDisabledHasNoResources(t *testing.T) {
	m, err := newMetadataCache(nil)
	if err != nil || m != nil {
		t.Fatalf("nil option must retain strict path: cache=%v err=%v", m, err)
	}
	m.offline()
	m.controlError(errors.New("transport closed"))
	m.beginMutation()()
}

func TestClientMetadataCacheTTLOptionalCapability(t *testing.T) {
	var strict *Client
	if got := strict.MetadataCacheTTL(); got != 0 {
		t.Fatalf("nil client TTL = %s, want 0", got)
	}
	client := &Client{metadataCache: &metadataCache{cfg: MetadataCacheConfig{TTL: 750 * time.Millisecond}}}
	if got := client.MetadataCacheTTL(); got != 750*time.Millisecond {
		t.Fatalf("configured client TTL = %s, want 750ms", got)
	}
	client.metadataCache = nil
	if got := client.MetadataCacheTTL(); got != 0 {
		t.Fatalf("strict client TTL = %s, want 0", got)
	}
}

func TestMetadataCacheSharesLRUAcrossQueryKinds(t *testing.T) {
	m := metadataUnitCache(t, MetadataCacheConfig{TTL: time.Second, MaxEntries: 2, MaxBytes: 8192})
	attr := metadataKey{method: "getattr", inode: 10}
	lookup := metadataKey{method: "lookup", parent: 1, name: "alias"}
	page := metadataKey{method: "readdir", parent: 20, cursor: "a", limit: 8}
	metadataUnitPut(t, m, attr, reply{Entry: meta.Entry{Inode: 10}})
	metadataUnitPut(t, m, lookup, reply{Entry: meta.Entry{Inode: 11, Parent: 1, Name: "alias"}})
	metadataUnitRequireHit(t, m, attr, true) // Most recent across the shared LRU.
	metadataUnitPut(t, m, page, reply{Entries: []meta.Entry{{Inode: 21, Name: "child"}}})
	metadataUnitRequireHit(t, m, lookup, false)
	metadataUnitRequireHit(t, m, attr, true)
	metadataUnitRequireHit(t, m, page, true)
	metadataUnitCheckBounds(t, m)
}

func TestMetadataCacheByteLimitAndOversizedPage(t *testing.T) {
	m := metadataUnitCache(t, MetadataCacheConfig{TTL: time.Second, MaxEntries: 20, MaxBytes: 2400})
	keys := []metadataKey{{method: "getattr", inode: 10}, {method: "getattr", inode: 11}, {method: "getattr", inode: 12}}
	for _, key := range keys {
		metadataUnitPut(t, m, key, reply{Entry: meta.Entry{Inode: key.inode}})
		metadataUnitCheckBounds(t, m)
	}
	metadataUnitRequireHit(t, m, keys[0], false)
	metadataUnitRequireHit(t, m, keys[1], true)
	metadataUnitRequireHit(t, m, keys[2], true)
	oversized := metadataKey{method: "readdir", parent: 50, limit: 3}
	metadataUnitPut(t, m, oversized, reply{Entries: []meta.Entry{{Inode: 51}, {Inode: 52}, {Inode: 53}}})
	metadataUnitRequireHit(t, m, oversized, false)
	metadataUnitRequireHit(t, m, keys[1], true)
	metadataUnitRequireHit(t, m, keys[2], true)
	metadataUnitCheckBounds(t, m)
}

func TestMetadataCacheOwnsOnlyAttributeCopies(t *testing.T) {
	m := metadataUnitCache(t, MetadataCacheConfig{TTL: time.Second})
	key := metadataKey{method: "readdir", parent: 1, limit: 8}
	entries := []meta.Entry{{Inode: 2, Parent: 1, Name: "original", Mode: 0600,
		Chunks: []chunk.Ref{{Hash: "large-manifest"}}, Xattrs: map[string][]byte{"user.name": []byte("value")}, SymlinkTarget: "target"}}
	metadataUnitPut(t, m, key, reply{Entries: entries})
	entries[0].Name, entries[0].Mode = "mutated input", 0777
	got := metadataUnitRequireHit(t, m, key, true)
	if len(got.Entries) != 1 || got.Entries[0].Name != "original" || got.Entries[0].Mode != 0600 {
		t.Fatalf("input aliases cached page: %+v", got.Entries)
	}
	entry := got.Entries[0]
	if entry.Chunks != nil || entry.Xattrs != nil || entry.SymlinkTarget != "" {
		t.Fatalf("cache retained non-attribute data: %+v", entry)
	}
	got.Entries[0].Name, got.Entries[0].Mode = "mutated output", 0
	if again := metadataUnitRequireHit(t, m, key, true); again.Entries[0].Name != "original" || again.Entries[0].Mode != 0600 {
		t.Fatalf("returned page aliases cache: %+v", again.Entries)
	}
	attr := metadataKey{method: "getattr", inode: 2}
	metadataUnitPut(t, m, attr, reply{Entry: entries[0]})
	cached := metadataUnitRequireHit(t, m, attr, true).Entry
	if cached.Chunks != nil || cached.Xattrs != nil || cached.SymlinkTarget != "" {
		t.Fatalf("cached inode retained non-attribute data: %+v", cached)
	}
	metadataUnitCheckBounds(t, m)
}

func TestMetadataCacheInvalidatesAliasesAndContainingPages(t *testing.T) {
	m := metadataUnitCache(t, MetadataCacheConfig{TTL: time.Second})
	affected := []metadataKey{
		{method: "getattr", inode: 10},
		{method: "lookup", parent: 1, name: "first"},
		{method: "lookup", parent: 2, name: "second"},
		{method: "readdir", parent: 1, limit: 8},
	}
	for _, key := range affected {
		if key.method == "readdir" {
			metadataUnitPut(t, m, key, reply{Entries: []meta.Entry{{Inode: 10, Name: "first"}}})
		} else {
			metadataUnitPut(t, m, key, reply{Entry: meta.Entry{Inode: 10, Parent: key.parent, Name: key.name}})
		}
	}
	unrelated := metadataKey{method: "getattr", inode: 90}
	otherName := metadataKey{method: "lookup", parent: 99, name: "unrelated"}
	metadataUnitPut(t, m, unrelated, reply{Entry: meta.Entry{Inode: 90}})
	metadataUnitPut(t, m, otherName, reply{Entry: meta.Entry{Inode: 91, Parent: 99, Name: "unrelated"}})
	changes := metadataUnitChanges(1, false)
	changes.Page.Batches = []meta.ChangeBatch{{Cursor: metadataUnitCursor(1), Inodes: []meta.InodeChange{{Inode: 10}}}}
	m.applyChanges(metadataUnitGeneration, changes, metadataUnitNow)
	for _, key := range affected {
		metadataUnitRequireHit(t, m, key, false)
	}
	metadataUnitRequireHit(t, m, unrelated, true)
	metadataUnitRequireHit(t, m, otherName, true)
	changes = metadataUnitChanges(2, false)
	changes.Page.Batches = []meta.ChangeBatch{{Cursor: metadataUnitCursor(2), Dentries: []meta.DentryChange{{Parent: 99, Name: "new-name"}}}}
	m.applyChanges(metadataUnitGeneration, changes, metadataUnitNow)
	metadataUnitRequireHit(t, m, otherName, false)
	metadataUnitRequireHit(t, m, unrelated, true)
	metadataUnitCheckBounds(t, m)
}

func TestMetadataCacheFetchCannotRefillAfterInvalidation(t *testing.T) {
	for _, name := range []string{"change", "mutation", "authority", "instance", "reset", "generation", "offline", "ttl", "feed-lease"} {
		t.Run(name, func(t *testing.T) {
			m := metadataUnitCache(t, MetadataCacheConfig{TTL: 10 * time.Second})
			key := metadataKey{method: "getattr", inode: 10}
			_, token, hit := m.get(key, metadataUnitGeneration, metadataUnitNow)
			if hit || !token.valid {
				t.Fatal("expected a healthy cache miss with fetch token")
			}
			now, generation := metadataUnitNow, uint64(metadataUnitGeneration)
			changes := metadataUnitChanges(0, false)
			switch name {
			case "change":
				changes = metadataUnitChanges(1, false)
				changes.Page.Batches = []meta.ChangeBatch{{Cursor: metadataUnitCursor(1), Inodes: []meta.InodeChange{{Inode: 999}}}}
				m.applyChanges(generation, changes, now)
			case "mutation":
				done := m.beginMutation()
				if _, active, hit := m.get(key, generation, now); hit || active.valid {
					t.Fatal("active mutation allowed cache use/refill")
				}
				done()
			case "authority":
				changes.Epoch = "authority-2"
				m.applyChanges(generation, changes, now)
			case "instance":
				changes.Instance = "replacement-server"
				m.applyChanges(generation, changes, now)
			case "reset":
				changes.Page.Reset = true
				m.applyChanges(generation, changes, now)
			case "generation":
				generation++
				m.applyChanges(generation, changes, now)
			case "offline":
				m.offline()
			case "ttl":
				now = token.expires
				// A healthy subscription cannot extend the original fetch TTL.
				m.applyChanges(generation, changes, now)
			case "feed-lease":
				now = now.Add(metadataFeedLease)
			}
			m.put(key, reply{Entry: meta.Entry{Inode: 10}}, token, generation, now)
			if _, _, hit := m.get(key, generation, now); hit {
				t.Fatal("old fetch repopulated cache after invalidation")
			}
			metadataUnitCheckBounds(t, m)
		})
	}
}

func TestMetadataCacheTTLAndFeedCatchup(t *testing.T) {
	m := metadataUnitCache(t, MetadataCacheConfig{TTL: 100 * time.Millisecond})
	key := metadataKey{method: "getattr", inode: 10}
	metadataUnitPut(t, m, key, reply{Entry: meta.Entry{Inode: 10}})
	if _, _, hit := m.get(key, metadataUnitGeneration, metadataUnitNow.Add(100*time.Millisecond)); hit {
		t.Fatal("entry remained usable at TTL deadline")
	}
	changes := metadataUnitChanges(3, false)
	changes.Page.Next = metadataUnitCursor(2)
	m.applyChanges(metadataUnitGeneration, changes, metadataUnitNow)
	if _, token, hit := m.get(key, metadataUnitGeneration, metadataUnitNow); hit || token.valid {
		t.Fatal("subscription behind head allowed cache use/refill")
	}
	m.applyChanges(metadataUnitGeneration, metadataUnitChanges(3, false), metadataUnitNow)
	metadataUnitPut(t, m, key, reply{Entry: meta.Entry{Inode: 10}})
	metadataUnitRequireHit(t, m, key, true)
	if _, token, hit := m.get(key, metadataUnitGeneration, metadataUnitNow.Add(metadataFeedLease)); hit || token.valid {
		t.Fatal("stalled subscription allowed cache use/refill")
	}
	metadataUnitCheckBounds(t, m)
}

func TestMetadataCacheControlFailureDisablesHits(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
		want bool
	}{
		{"namespace-miss", syscall.ENOENT, true},
		{"invalid-operation", syscall.EINVAL, true},
		{"permission", syscall.EACCES, false},
		{"gate", syscall.EIO, false},
		{"transport", errors.New("connection lost"), false},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := metadataUnitCache(t, MetadataCacheConfig{TTL: time.Second})
			key := metadataKey{method: "getattr", inode: 10}
			metadataUnitPut(t, m, key, reply{Entry: meta.Entry{Inode: 10}})
			m.controlError(test.err)
			metadataUnitRequireHit(t, m, key, test.want)
			metadataUnitCheckBounds(t, m)
		})
	}
}

func TestValidateMetadataChangePage(t *testing.T) {
	after := metadataUnitCursor(1)
	valid := func() meta.ChangePage {
		return meta.ChangePage{Head: metadataUnitCursor(3), Next: metadataUnitCursor(3), Batches: []meta.ChangeBatch{
			{Cursor: metadataUnitCursor(2), Inodes: []meta.InodeChange{{Inode: 10}}},
			{Cursor: metadataUnitCursor(3), Dentries: []meta.DentryChange{{Parent: 1, Name: "name"}}},
		}}
	}
	if err := validateChangePage(after, valid()); err != nil {
		t.Fatal(err)
	}
	reset := meta.ChangePage{Head: metadataUnitCursor(8), Next: metadataUnitCursor(8), Reset: true}
	if err := validateChangePage(meta.ChangeCursor{}, reset); err != nil {
		t.Fatalf("valid foreign cursor reset: %v", err)
	}
	partial := valid()
	partial.Next = partial.Batches[0].Cursor
	partial.Batches = partial.Batches[:1]
	if err := validateChangePage(after, partial); err != nil {
		t.Fatalf("valid bounded partial page: %v", err)
	}
	for _, test := range []struct {
		name string
		edit func(*meta.ChangePage)
	}{
		{"zero-incarnation", func(p *meta.ChangePage) { p.Head.Incarnation = [16]byte{} }},
		{"wrong-next-generation", func(p *meta.ChangePage) { p.Next.Generation++ }},
		{"next-past-head", func(p *meta.ChangePage) { p.Next.Sequence++ }},
		{"foreign-incarnation", func(p *meta.ChangePage) { p.Head.Incarnation[1] = 8; p.Next.Incarnation = p.Head.Incarnation }},
		{"foreign-generation", func(p *meta.ChangePage) { p.Head.Generation++; p.Next.Generation++ }},
		{"reordered", func(p *meta.ChangePage) { p.Batches[0], p.Batches[1] = p.Batches[1], p.Batches[0] }},
		{"gap", func(p *meta.ChangePage) { p.Batches = p.Batches[1:] }},
		{"duplicate", func(p *meta.ChangePage) { p.Batches[1] = p.Batches[0] }},
		{"next-not-returned", func(p *meta.ChangePage) { p.Batches = p.Batches[:1] }},
		{"too-many-inodes", func(p *meta.ChangePage) { p.Batches[0].Inodes = make([]meta.InodeChange, 5) }},
		{"too-many-dentries", func(p *meta.ChangePage) { p.Batches[0].Dentries = make([]meta.DentryChange, 3) }},
		{"oversized-name", func(p *meta.ChangePage) {
			p.Batches[0].Dentries = []meta.DentryChange{{Name: strings.Repeat("x", meta.MaxChangeNameBytes+1)}}
		}},
		{"oversized-page", func(p *meta.ChangePage) { p.Batches = make([]meta.ChangeBatch, metadataChangeLimit+1) }},
		{"reset-with-batches", func(p *meta.ChangePage) { p.Reset = true }},
		{"reset-next-not-head", func(p *meta.ChangePage) { p.Reset = true; p.Batches = nil; p.Next = after }},
	} {
		t.Run(test.name, func(t *testing.T) {
			page := valid()
			test.edit(&page)
			if err := validateChangePage(after, page); err == nil {
				t.Fatal("invalid change page was accepted")
			}
		})
	}
}
