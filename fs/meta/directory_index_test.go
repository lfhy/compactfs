package meta

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
)

func checkDirectoryTree(node *directoryNode, names map[string]uint64) (int, error) {
	if node == nil {
		return 0, nil
	}
	left, err := checkDirectoryTree(node.left, names)
	if err != nil {
		return 0, err
	}
	if node.left != nil && node.left.name >= node.name || node.right != nil && node.right.name <= node.name {
		return 0, fmt.Errorf("unordered directory node %q", node.name)
	}
	if _, exists := names[node.name]; exists {
		return 0, fmt.Errorf("duplicate directory node %q", node.name)
	}
	names[node.name] = node.inode
	right, err := checkDirectoryTree(node.right, names)
	if err != nil {
		return 0, err
	}
	height := 1 + max(left, right)
	if left-right > 1 || right-left > 1 || int(node.height) != height {
		return 0, fmt.Errorf("unbalanced directory node %q: left=%d right=%d height=%d want=%d", node.name, left, right, node.height, height)
	}
	return height, nil
}

func TestDirectoryIndexRandomizedOrderingAndBalance(t *testing.T) {
	rng := rand.New(rand.NewSource(5701))
	want := make(map[string]uint64)
	wantKinds := make(map[string]Kind)
	var root *directoryNode
	for step := 0; step < 10000; step++ {
		name := fmt.Sprintf("entry-%04d", rng.Intn(1500))
		if rng.Intn(3) == 0 {
			root = directoryDelete(root, name)
			delete(want, name)
			delete(wantKinds, name)
		} else {
			inode := uint64(step + 1)
			kind := Kind(1 + step%7)
			root = directoryInsert(root, name, inode, kind)
			want[name] = inode
			wantKinds[name] = kind
		}
		if step%31 != 0 {
			continue
		}
		got := make(map[string]uint64)
		if _, err := checkDirectoryTree(root, got); err != nil {
			t.Fatal(step, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatal("directory tree lost or retained names", step)
		}
		var names []string
		for name := range want {
			names = append(names, name)
		}
		sort.Strings(names)
		var ordered []string
		directoryAfter(root, "", func(name string, _ uint64, kind Kind) bool {
			if kind != wantKinds[name] {
				t.Fatal("directory type disagrees with inserted inode", name, kind, wantKinds[name])
			}
			ordered = append(ordered, name)
			return true
		})
		if !reflect.DeepEqual(ordered, names) {
			t.Fatal("directory traversal differs from sorted names", step)
		}
		cursor := fmt.Sprintf("entry-%04d!", rng.Intn(1500))
		start := sort.SearchStrings(names, cursor)
		end := min(start+17, len(names))
		var page []string
		directoryAfter(root, cursor, func(name string, inode uint64, kind Kind) bool {
			if want[name] != inode {
				t.Fatal("wrong directory inode", name, inode)
			}
			if kind != wantKinds[name] {
				t.Fatal("wrong directory type", name, kind, wantKinds[name])
			}
			page = append(page, name)
			return len(page) < 17
		})
		if !reflect.DeepEqual(page, append([]string(nil), names[start:end]...)) {
			t.Fatalf("exclusive seek after %q: got=%q want=%q", cursor, page, names[start:end])
		}
	}
	for name := range want {
		root = directoryDelete(root, name)
	}
	if root != nil {
		t.Fatal("empty directory retained its tree")
	}
}

// Used by the existing gated topology tests too: pages must stay at the full
// old publication while commit/admission is paused, without touching storage.
func directoryPagesMatchSnapshot(ns *Namespace, snapshot Snapshot) error {
	for parent, directory := range snapshot.Entries {
		if directory.Kind != KindDirectory {
			continue
		}
		var want, got []Entry
		for _, dentry := range snapshotDentries(snapshot) {
			if dentry.Parent == parent {
				entry := snapshot.Entries[dentry.Inode]
				entry.Parent, entry.Name = parent, dentry.Name
				entry.Chunks, entry.Xattrs = nil, nil
				want = append(want, entry)
			}
		}
		sort.Slice(want, func(i, j int) bool { return want[i].Name < want[j].Name })
		for cursor := ""; ; {
			page, err := ns.ReadDirPage(context.Background(), parent, cursor, 2)
			if err != nil {
				return fmt.Errorf("directory %d: %w", parent, err)
			}
			names, err := ns.ReadDirNames(context.Background(), parent, cursor, 2)
			if err != nil || len(names) != len(page) {
				return fmt.Errorf("directory %d compact/full page length mismatch: %v", parent, err)
			}
			for i, entry := range page {
				if names[i] != (DirectoryItem{Inode: entry.Inode, Name: entry.Name, Kind: entry.Kind}) {
					return fmt.Errorf("directory %d compact/full page item mismatch", parent)
				}
			}
			if len(page) == 0 {
				break
			}
			if len(got)+len(page) > len(want) || page[0].Name <= cursor {
				return fmt.Errorf("unbounded or nonadvancing directory %d page", parent)
			}
			got = append(got, page...)
			cursor = page[len(page)-1].Name
		}
		if !reflect.DeepEqual(got, want) {
			return fmt.Errorf("directory %d page differs from complete RAM publication: got=%+v want=%+v", parent, got, want)
		}
	}
	return nil
}

func assertDirectoryIndex(t *testing.T, ns *Namespace) {
	t.Helper()
	if err := directoryPagesMatchSnapshot(ns, ns.Snapshot()); err != nil {
		t.Fatal(err)
	}
	ns.mu.RLock()
	defer ns.mu.RUnlock()
	for parent, root := range ns.directoryIndex {
		got := make(map[string]uint64)
		if root == nil {
			t.Fatal("empty directory retained index root", parent)
		}
		if _, err := checkDirectoryTree(root, got); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, ns.children[parent]) {
			t.Fatalf("directory %d ordered/point indexes disagree", parent)
		}
	}
	for parent, names := range ns.children {
		if len(names) != 0 && ns.directoryIndex[parent] == nil {
			t.Fatal("nonempty directory missing ordered index", parent)
		}
	}
}

type directoryStorageForbidden struct{ Engine }

func (directoryStorageForbidden) View(context.Context, func(ReadTx) error) error {
	return errors.New("directory RAM page called Engine.View")
}

func (directoryStorageForbidden) Barrier(context.Context) error {
	return errors.New("directory RAM page called Engine.Barrier")
}

type directoryLoadCanceled struct {
	Engine
	cancel context.CancelFunc
}

func (e directoryLoadCanceled) View(ctx context.Context, fn func(ReadTx) error) error {
	err := e.Engine.View(ctx, fn)
	e.cancel()
	return err
}

func TestDirectoryRAMPageRawCursorsAndLatestAttributes(t *testing.T) {
	ctx := context.Background()
	engine := directoryEngine(t, EngineNative)
	ns, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	var file Entry
	for _, name := range []string{"z", ".!", ".a", "a", "aa", "中文", "\x80", "\xff"} {
		file = createHardlinkEntry(t, ns, 1, name, KindFile)
		names = append(names, name)
	}
	if _, err := ns.Link(ctx, file.Inode, 1, "alias"); err != nil {
		t.Fatal(err)
	}
	names = append(names, "alias")
	sort.Strings(names)
	mode := uint32(0o600)
	if _, err := ns.UpdateAttributes(ctx, file.Inode, AttributeUpdate{Mode: &mode}); err != nil {
		t.Fatal(err)
	}
	// Virtual large attributes test the bounded RAM read shape; no data is read
	// or written. Neither payload may be cloned or escape through a page.
	ns.mu.Lock()
	entry := ns.snapshot.Entries[file.Inode]
	entry.Chunks = make([]chunk.Ref, 65536)
	entry.Xattrs = map[string][]byte{"user.large": make([]byte, 65536)}
	ns.snapshot.Entries[file.Inode] = entry
	ns.mu.Unlock()
	ns.store.Engine = directoryStorageForbidden{Engine: engine}
	for _, cursor := range append([]string{"", "\x00", ".", ".!a", "a!", "never-existed", "\xff\xff"}, names...) {
		page, err := ns.ReadDirPage(ctx, 1, cursor, 3)
		if err != nil {
			t.Fatal(err)
		}
		compact, err := ns.ReadDirNames(ctx, 1, cursor, 3)
		if err != nil || len(compact) != len(page) {
			t.Fatal("compact raw-byte cursor disagrees", compact, page, err)
		}
		start := sort.Search(len(names), func(i int) bool { return names[i] > cursor })
		want := names[start:min(start+3, len(names))]
		if len(page) != len(want) {
			t.Fatal("wrong exclusive page length", cursor, page, want)
		}
		for i, attr := range page {
			if compact[i] != (DirectoryItem{Inode: attr.Inode, Name: attr.Name, Kind: attr.Kind}) {
				t.Fatal("compact raw-byte page differs", compact[i], attr)
			}
			if attr.Name != want[i] || attr.Parent != 1 || attr.Chunks != nil || attr.Xattrs != nil {
				t.Fatalf("wrong bounded dentry view: %+v", attr)
			}
			if attr.Inode == file.Inode && (attr.Mode != mode || attr.Nlink != 2) {
				t.Fatal("page returned stale inode attributes", attr)
			}
		}
	}
	allocs := testing.AllocsPerRun(100, func() {
		page, err := ns.ReadDirPage(ctx, 1, "", MaxDirectoryPageSize)
		if err != nil || len(page) != len(names) {
			t.Fatal(page, err)
		}
	})
	if allocs > 1 {
		t.Fatalf("RAM page allocated beyond its bounded Entry slice: %v", allocs)
	}
	if err := directoryPagesMatchSnapshot(ns, ns.Snapshot()); err != nil {
		t.Fatal(err)
	}
	if _, err := ns.ReadDirPage(ctx, 999999, "", 1); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
}

func TestDirectoryRAMPageIntoReusesBufferAcrossCursors(t *testing.T) {
	ctx := context.Background()
	ns, err := OpenNamespace(ctx, directoryEngine(t, EngineNative))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a", "b", "c"} {
		createHardlinkEntry(t, ns, 1, name, KindFile)
	}
	page, err := ns.ReadDirPageInto(ctx, 1, "", 2, make([]Entry, 0, 1))
	if err != nil || len(page) != 2 || page[0].Name != "a" || page[1].Name != "b" {
		t.Fatal("first reusable page", page, err)
	}
	base := &page[0]
	page, err = ns.ReadDirPageInto(ctx, 1, page[len(page)-1].Name, 2, page[:0])
	if err != nil || len(page) != 1 || page[0].Name != "c" {
		t.Fatal("second reusable page", page, err)
	}
	if &page[0] != base {
		t.Fatal("page did not reuse its caller-owned backing array")
	}
	page, err = ns.ReadDirPageInto(ctx, 1, page[len(page)-1].Name, 2, page[:0])
	if err != nil || len(page) != 0 {
		t.Fatal("reusable EOF page", page, err)
	}
}

func TestDirectoryRAMIndexLoadAndFailedLoad(t *testing.T) {
	for _, kind := range []string{EngineBolt, EnginePebble, EngineNative} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			engine := directoryEngine(t, kind)
			ns, err := OpenNamespace(ctx, engine)
			if err != nil {
				t.Fatal(err)
			}
			file := createHardlinkEntry(t, ns, 1, "before", KindFile)
			start := enableChanges(t, ns, 8)
			image := ns.Snapshot()
			file.Name = "after"
			image.Entries[file.Inode] = file
			image.Dentries = []Dentry{{Parent: 1, Name: "after", Inode: file.Inode}}
			// Save/Load models an offline restore/replica replacement: stale RAM
			// names are replaced atomically, never merged into the new image.
			if err := ns.store.Save(ctx, image); err != nil {
				t.Fatal(err)
			}
			if err := ns.Load(ctx); err != nil {
				t.Fatal(err)
			}
			page, cursor, err := ns.ReadDirPageSnapshot(ctx, 1, "", 2)
			if err != nil || len(page) != 1 || page[0].Name != "after" || cursor.Generation == start.Generation {
				t.Fatal("load did not replace page/index/cursor", page, cursor, err)
			}
			assertDirectoryIndex(t, ns)
			ns.store.Engine = directoryStorageForbidden{Engine: engine}
			if err := ns.Load(ctx); err == nil {
				t.Fatal("failing load succeeded")
			}
			page, after, err := ns.ReadDirPageSnapshot(ctx, 1, "", 2)
			if err != nil || len(page) != 1 || page[0].Name != "after" || after != cursor {
				t.Fatal("failed load changed RAM page/index/cursor", page, after, err)
			}
			ns.store.Engine = engine
			file.Name = "canceled-load"
			image.Entries[file.Inode] = file
			image.Dentries[0].Name = file.Name
			if err := ns.store.Save(ctx, image); err != nil {
				t.Fatal(err)
			}
			canceled, cancel := context.WithCancel(ctx)
			defer cancel()
			ns.store.Engine = directoryLoadCanceled{Engine: engine, cancel: cancel}
			if err := ns.Load(canceled); !errors.Is(err, context.Canceled) {
				t.Fatal("canceled load published a new index", err)
			}
			page, after, err = ns.ReadDirPageSnapshot(ctx, 1, "", 2)
			if err != nil || len(page) != 1 || page[0].Name != "after" || after != cursor {
				t.Fatal("canceled load changed RAM page/index/cursor", page, after, err)
			}
		})
	}
}

func TestDirectoryCreatePublishesIndexOnlyAfterAcceptance(t *testing.T) {
	for _, outcome := range []string{"commit", "rollback", "cancel"} {
		t.Run(outcome, func(t *testing.T) {
			engine := directoryEngine(t, "memory")
			ns, err := OpenNamespace(context.Background(), engine)
			if err != nil {
				t.Fatal(err)
			}
			start := enableChanges(t, ns, 8)
			gate := newMetadataCommitGate(t)
			defer gate.unblock()
			injected := errors.New("reject unaccepted create")
			if outcome == "rollback" {
				gate.fail = injected
			}
			ns.store.Engine = &pausedMetadataEngine{Engine: engine, gate: gate}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() { _, err := ns.Create(ctx, 1, "new", KindFile, 0o644, 0, 0); done <- err }()
			<-gate.entered
			read := make(chan error, 1)
			go func() {
				page, cursor, err := ns.ReadDirPageSnapshot(context.Background(), 1, "", 1)
				if err == nil && (len(page) != 0 || cursor != start) {
					err = errors.New("unaccepted create changed directory page or cursor")
				}
				read <- err
			}()
			select {
			case err := <-read:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("RAM directory blocked on create acceptance")
			}
			if outcome == "cancel" {
				cancel()
				injected = context.Canceled
			} else {
				gate.unblock()
			}
			err = <-done
			if outcome == "commit" {
				if err != nil {
					t.Fatal(err)
				}
			} else if !errors.Is(err, injected) {
				t.Fatal("unexpected create rejection", err)
			}
			page, cursor, err := ns.ReadDirPageSnapshot(context.Background(), 1, "", 1)
			if err != nil {
				t.Fatal(err)
			}
			if outcome == "commit" {
				if len(page) != 1 || page[0].Name != "new" || cursor.Sequence != start.Sequence+1 {
					t.Fatal("accepted create missing page/index/cursor", page, cursor)
				}
			} else if len(page) != 0 || cursor != start {
				t.Fatal("rejected create retained page/index/cursor", page, cursor)
			}
			assertDirectoryIndex(t, ns)
		})
	}
}

func TestDirectoryRAMCursorChangesRequireRewind(t *testing.T) {
	ctx := context.Background()
	ns, err := OpenNamespace(ctx, directoryEngine(t, "memory"))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a", "c", "e"} {
		createHardlinkEntry(t, ns, 1, name, KindFile)
	}
	page, err := ns.ReadDirPage(ctx, 1, "", 2)
	if err != nil || len(page) != 2 || page[1].Name != "c" {
		t.Fatal(page, err)
	}
	cursor := page[1].Name
	if _, err := ns.Unlink(ctx, 1, cursor, UnlinkAny); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"b", "d"} {
		createHardlinkEntry(t, ns, 1, name, KindFile)
	}
	page, err = ns.ReadDirPage(ctx, 1, cursor, 3)
	if err != nil || len(page) != 2 || page[0].Name != "d" || page[1].Name != "e" {
		t.Fatal("deleted cursor must still seek past its name", page, err)
	}
	page, err = ns.ReadDirPage(ctx, 1, "", 8)
	if err != nil || len(page) != 4 || page[0].Name != "a" || page[1].Name != "b" || page[2].Name != "d" || page[3].Name != "e" {
		t.Fatal("rewind did not expose insertion behind cursor", page, err)
	}
	assertDirectoryIndex(t, ns)
}
