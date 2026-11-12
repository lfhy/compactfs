package meta

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func createTypedUnlinkEntry(t *testing.T, ns *Namespace, name string, kind Kind) Entry {
	t.Helper()
	ctx := context.Background()
	var entry Entry
	var err error
	switch kind {
	case KindSymlink:
		entry, err = ns.Symlink(ctx, 1, name, "missing-target", 12, 34)
	case KindCharDevice, KindBlockDevice:
		entry, err = ns.CreateDevice(ctx, 1, name, kind, 0o600, 12, 34, 0x103)
	default:
		entry, err = ns.Create(ctx, 1, name, kind, 0o750, 12, 34)
	}
	if err != nil {
		t.Fatal(err)
	}
	return entry
}

func TestTypedUnlinkRejectsWrongKindWithoutPublication(t *testing.T) {
	ctx := context.Background()
	for _, engineKind := range []string{EngineBolt, EnginePebble, EngineNative} {
		t.Run(engineKind, func(t *testing.T) {
			options := hardlinkMetadataOptions(t, engineKind)
			engine, ns := openHardlinkMetadata(t, options)
			for _, retain := range []bool{false, true} {
				for _, targetKind := range []Kind{KindDirectory, KindFile, KindSocket, KindFIFO, KindSymlink, KindCharDevice, KindBlockDevice} {
					t.Run(fmt.Sprintf("kind=%d/retain=%t", targetKind, retain), func(t *testing.T) {
						entry := createTypedUnlinkEntry(t, ns, fmt.Sprintf("target-%d-%t", targetKind, retain), targetKind)
						wrong, want := UnlinkDirectory, ErrNotDirectory
						if targetKind == KindDirectory {
							wrong, want = UnlinkNonDirectory, ErrIsDirectory
							// A nonempty directory still fails unlink with EISDIR,
							// before the independent rmdir emptiness check.
							createHardlinkEntry(t, ns, entry.Inode, "child", KindFile)
						}
						before := ns.Snapshot()
						orders := make(map[uint64]inodeTimeOrder, len(ns.timeOrders))
						for inode, order := range ns.timeOrders {
							orders[inode] = order
						}
						sequence := ns.writeSequence.Load()
						cursor := enableChanges(t, ns, 8)
						for _, request := range []struct {
							kind UnlinkKind
							want error
						}{{wrong, want}, {UnlinkKind(3), ErrInvalidEntry}, {UnlinkKind(255), ErrInvalidEntry}} {
							var removed Entry
							var err error
							if retain {
								removed, err = ns.UnlinkRetained(ctx, 1, entry.Name, request.kind)
							} else {
								removed, err = ns.Unlink(ctx, 1, entry.Name, request.kind)
							}
							if !errors.Is(err, request.want) || removed.Inode != 0 {
								t.Fatalf("request %d: removed=%+v err=%v, want %v", request.kind, removed, err, request.want)
							}
							assertHardlinkSnapshot(t, ns.Snapshot(), before)
							assertNoChanges(t, ns, cursor)
							if ns.writeSequence.Load() != sequence || !reflect.DeepEqual(ns.timeOrders, orders) {
								t.Fatal("rejected unlink allocated a timestamp or changed ordering")
							}
							if err := engine.(Syncer).Sync(ctx); err != nil {
								t.Fatal(err)
							}
							persisted, err := ns.Store().Load(ctx)
							if err != nil {
								t.Fatal(err)
							}
							assertHardlinkSnapshot(t, persisted, before)
						}
					})
				}
			}
			want := ns.Snapshot()
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}
			_, reopened := openHardlinkMetadata(t, options)
			assertHardlinkSnapshot(t, reopened.Snapshot(), want)
		})
	}
}

func TestTypedUnlinkValidKindsAliasesAndRetainedPersistence(t *testing.T) {
	ctx := context.Background()
	for _, engineKind := range []string{EngineBolt, EnginePebble, EngineNative} {
		t.Run(engineKind, func(t *testing.T) {
			options := hardlinkMetadataOptions(t, engineKind)
			engine, ns := openHardlinkMetadata(t, options)
			for _, retain := range []bool{false, true} {
				for _, targetKind := range []Kind{KindDirectory, KindFile, KindSocket, KindFIFO, KindSymlink, KindCharDevice, KindBlockDevice} {
					for _, generic := range []bool{false, true} {
						name := fmt.Sprintf("entry-%d-%t-%t", targetKind, retain, generic)
						entry := createTypedUnlinkEntry(t, ns, name, targetKind)
						request := UnlinkNonDirectory
						if targetKind == KindDirectory {
							request = UnlinkDirectory
						} else {
							if _, err := ns.Link(ctx, entry.Inode, 1, name+"-alias"); err != nil {
								t.Fatal(err)
							}
							// Removing one alias never creates an orphan or retires
							// an inode which still has another name.
							removed, err := ns.UnlinkRetained(ctx, 1, name+"-alias", request)
							if err != nil || removed.Inode != 0 || ns.IsOrphan(entry.Inode) {
								t.Fatalf("alias: %+v %v", removed, err)
							}
							assertHardlinkNlink(t, ns, entry.Inode, 1)
						}
						if generic {
							request = UnlinkAny
						}
						var removed Entry
						var err error
						if retain {
							removed, err = ns.UnlinkRetained(ctx, 1, name, request)
						} else {
							removed, err = ns.Unlink(ctx, 1, name, request)
						}
						if err != nil || removed.Inode != entry.Inode || removed.Nlink != 0 {
							t.Fatalf("kind=%d retain=%t request=%d: %+v %v", targetKind, retain, request, removed, err)
						}
						assertHardlinkNameMissing(t, ns, 1, name)
						if ns.IsOrphan(entry.Inode) != retain {
							t.Fatal("last-link retention differs from request")
						}
						got, err := ns.Get(entry.Inode)
						if retain && (err != nil || got.Nlink != 0 || got.Kind != targetKind) {
							t.Fatal(got, err)
						}
						if !retain && !errors.Is(err, ErrNotFound) {
							t.Fatalf("unretained inode survived: %+v %v", got, err)
						}
					}
				}
			}
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			want := ns.Snapshot()
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}
			_, reopened := openHardlinkMetadata(t, options)
			assertHardlinkSnapshot(t, reopened.Snapshot(), want)
			for inode := range want.Orphans {
				if removed, err := reopened.ReapOrphan(ctx, inode); err != nil || removed.Inode != inode {
					t.Fatal(removed, err)
				}
			}
		})
	}
}

func TestTypedUnlinkRechecksNameAfterWaitingForMutation(t *testing.T) {
	ctx := context.Background()
	for _, engineKind := range []string{EngineBolt, EnginePebble, EngineNative} {
		for _, retain := range []bool{false, true} {
			for _, request := range []UnlinkKind{UnlinkNonDirectory, UnlinkDirectory} {
				t.Run(fmt.Sprintf("%s/retain=%t/request=%d", engineKind, retain, request), func(t *testing.T) {
					ctx, cancel := context.WithCancel(ctx)
					// This fixture owns cleanup: an unjoined operation must retain
					// its engine and files, rather than racing t.TempDir cleanup.
					root, err := os.MkdirTemp("", "compactfs-typed-unlink-")
					if err != nil {
						cancel()
						t.Fatal(err)
					}
					engine, err := Open(Options{Path: filepath.Join(root, "metadata"), Engine: engineKind, CacheBytes: 8 << 20, SyncPolicy: SyncAlways})
					if err != nil {
						cancel()
						_ = os.RemoveAll(root)
						t.Fatal(err)
					}
					var ns *Namespace
					var done chan error
					held, joined := false, false
					t.Cleanup(func() {
						if held {
							ns.mutationMu.Unlock()
							held = false
						}
						cancel()
						if done != nil && !joined {
							select {
							case <-done:
								joined = true
							case <-time.After(3 * time.Second):
								t.Errorf("typed unlink did not join; engine and files retained at %s", root)
								return
							}
						}
						closed := make(chan error, 1)
						go func() { closed <- engine.Close() }()
						select {
						case err := <-closed:
							if err != nil {
								t.Errorf("engine close failed; files retained at %s: %v", root, err)
								return
							}
						case <-time.After(3 * time.Second):
							t.Errorf("engine close did not join; files retained at %s", root)
							return
						}
						if err := os.RemoveAll(root); err != nil {
							t.Error(err)
						}
					})
					ns, err = OpenNamespace(ctx, engine)
					if err != nil {
						t.Fatal(err)
					}
					original, replacement := KindFile, KindDirectory
					want := ErrIsDirectory
					if request == UnlinkDirectory {
						original, replacement = replacement, original
						want = ErrNotDirectory
					}
					createTypedUnlinkEntry(t, ns, "target", original)
					createTypedUnlinkEntry(t, ns, "replacement", replacement)
					previous, err := ns.LookupAttr(1, "target")
					if err != nil || request.Check(previous.Kind) != nil {
						t.Fatal(previous, err)
					}
					// Queue deletion behind a real atomic exchange transaction.
					// The old preflight cannot authorize deleting the new type.
					ns.mutationMu.Lock()
					held = true
					started := make(chan struct{})
					done = make(chan error, 1)
					go func() {
						close(started)
						var err error
						if retain {
							_, err = ns.UnlinkRetained(ctx, 1, "target", request)
						} else {
							_, err = ns.Unlink(ctx, 1, "target", request)
						}
						done <- err
					}()
					select {
					case <-started:
					case <-time.After(3 * time.Second):
						t.Fatal("typed unlink did not start")
					}
					ns.mu.Lock()
					err = ns.exchangeLocked(ctx, 1, "target", 1, "replacement")
					ns.mu.Unlock()
					if err != nil {
						t.Fatal(err)
					}
					before := ns.Snapshot()
					cursor := enableChanges(t, ns, 8)
					ns.mutationMu.Unlock()
					held = false
					select {
					case err := <-done:
						joined = true
						if !errors.Is(err, want) {
							t.Fatalf("stale type preflight authorized deletion: %v", err)
						}
					case <-time.After(3 * time.Second):
						t.Fatal("typed unlink did not finish")
					}
					assertHardlinkSnapshot(t, ns.Snapshot(), before)
					assertNoChanges(t, ns, cursor)
					if err := engine.(Syncer).Sync(ctx); err != nil {
						t.Fatal(err)
					}
					persisted, err := ns.Store().Load(ctx)
					if err != nil {
						t.Fatal(err)
					}
					assertHardlinkSnapshot(t, persisted, before)
				})
			}
		}
	}
}
