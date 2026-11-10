package backup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
)

func protectionSource(f *backupFixture, id string) Source {
	return SourceFunc(func(ctx context.Context, dir string) (Checkpoint, error) {
		c, err := f.source.Capture(ctx, dir)
		c.Header.ProtectionID = id
		return c, err
	})
}

func TestBackupHooksPublishPruneAndFinish(t *testing.T) {
	f := newBackupFixture(t)
	ctx := context.Background()
	var events []string
	f.store.Retention = 1
	f.store.Hooks = &Hooks{
		BeforePublish: func(ctx context.Context, info Info) error {
			if _, err := f.archives.Stat(ctx, info.Key); !errors.Is(err, backend.ErrNotFound) {
				t.Fatalf("manifest visible before durable binding: %v", err)
			}
			for _, image := range info.Manifest.Images {
				if _, err := f.archives.Stat(ctx, image.Key); err != nil {
					t.Fatal(err)
				}
			}
			events = append(events, "bind:"+info.Manifest.Header.ProtectionID)
			return nil
		},
		AfterPrune: func(ctx context.Context, info Info) error {
			for _, key := range append([]string{info.Key}, imageKeys(info.Manifest.Images)...) {
				if _, err := f.archives.Stat(ctx, key); !errors.Is(err, backend.ErrNotFound) {
					t.Fatalf("release before delete %s: %v", key, err)
				}
			}
			events = append(events, "release:"+info.Manifest.Header.ProtectionID)
			return nil
		},
		Finish: func(ctx context.Context, id string, published bool) error {
			if ctx.Err() != nil || !published {
				t.Fatalf("finish %s published=%v ctx=%v", id, published, ctx.Err())
			}
			events = append(events, "finish:"+id)
			return nil
		},
	}
	for _, id := range []string{"first", "second"} {
		if _, err := f.store.Create(ctx, protectionSource(f, id)); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := strings.Join(events, ","), "bind:first,finish:first,bind:second,release:first,finish:second"; got != want {
		t.Fatalf("events %s want %s", got, want)
	}
}
func imageKeys(images []Image) []string {
	var keys []string
	for _, i := range images {
		keys = append(keys, i.Key)
	}
	return keys
}

type hookFailureBackend struct {
	backend.Backend
	failManifest, commitManifest, failImages, falseDelete, failImageDelete bool
}

func (b hookFailureBackend) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	manifest := strings.HasPrefix(path.Base(key), "manifest-")
	if manifest && b.failManifest {
		if b.commitManifest {
			if err := b.Backend.Put(ctx, key, r, size); err != nil {
				return err
			}
		}
		return errors.New("unknown publication result")
	}
	if !manifest && b.failImages {
		return errors.New("image upload failure")
	}
	return b.Backend.Put(ctx, key, r, size)
}
func (b hookFailureBackend) Delete(ctx context.Context, key string) error {
	if b.falseDelete {
		return nil
	}
	if b.failImageDelete && !strings.HasPrefix(path.Base(key), "manifest-") {
		return errors.New("image deletion failure")
	}
	return b.Backend.Delete(ctx, key)
}

func TestBackupHooksUnknownUploadAndPruneFailures(t *testing.T) {
	for _, mode := range []string{"image", "before-publish", "manifest", "manifest-committed", "false-delete", "image-delete"} {
		t.Run(mode, func(t *testing.T) {
			f := newBackupFixture(t)
			ctx := context.Background()
			f.store.Retention = 1
			var finishID string
			var finishedPublished bool
			bound, released := 0, 0
			f.store.Hooks = &Hooks{BeforePublish: func(context.Context, Info) error {
				bound++
				if mode == "before-publish" {
					return errors.New("durable binding failed")
				}
				return nil
			}, AfterPrune: func(context.Context, Info) error { released++; return nil }, Finish: func(_ context.Context, id string, p bool) error { finishID, finishedPublished = id, p; return nil }}
			if mode == "false-delete" || mode == "image-delete" {
				if _, err := f.store.Create(ctx, protectionSource(f, "old")); err != nil {
					t.Fatal(err)
				}
			}
			wrapped := hookFailureBackend{Backend: f.archives, failImages: mode == "image", failManifest: strings.HasPrefix(mode, "manifest"), commitManifest: mode == "manifest-committed", falseDelete: mode == "false-delete", failImageDelete: mode == "image-delete"}
			f.store.Backend = wrapped
			if _, err := f.store.Create(ctx, protectionSource(f, "current")); err == nil {
				t.Fatal("injected failure was ignored")
			}
			if finishID != "current" || finishedPublished != (mode == "false-delete" || mode == "image-delete") {
				t.Fatalf("finish %s/%v", finishID, finishedPublished)
			}
			if released != 0 {
				t.Fatal("prune released roots after incomplete deletion")
			}
			if mode == "image" && bound != 0 {
				t.Fatal("bound manifest before complete images")
			}
			found, err := (Store{Backend: f.archives}).List(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "manifest-committed" && len(found) != 1 {
				t.Fatal("unknown completed upload not visible")
			}
		})
	}
}

func TestBackupFinishCaptureFailureAndNamespaceSelection(t *testing.T) {
	f := newBackupFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	sentinel := errors.New("capture failed")
	cleanupError := errors.New("finish failed")
	called := 0
	f.store.Hooks = &Hooks{Finish: func(ctx context.Context, id string, published bool) error {
		called++
		if ctx.Err() != nil || id != "known-pin" || published {
			t.Fatalf("cleanup lost capture identity or live context: %s/%v/%v", id, published, ctx.Err())
		}
		return cleanupError
	}}
	source := SourceFunc(func(context.Context, string) (Checkpoint, error) {
		cancel()
		return Checkpoint{Header: Header{ProtectionID: "known-pin"}}, sentinel
	})
	_, err := f.store.Create(ctx, source)
	if !errors.Is(err, sentinel) || !errors.Is(err, cleanupError) || called != 1 {
		t.Fatalf("capture cleanup err=%v calls=%d", err, called)
	}
	// Selection must retain a known protection ID even if the selected catalog
	// name is absent after an otherwise valid full capture.
	selected := NamespaceSource(protectionSource(f, "known-pin"), "missing")
	if _, err := f.store.Create(context.Background(), selected); err == nil || called != 2 {
		t.Fatalf("namespace selection cleanup: err=%v calls=%d", err, called)
	}
}

func rewriteManifest(t *testing.T, f *backupFixture, info Info, objects []ObjectRoot) Info {
	t.Helper()
	info.Manifest.Objects = objects
	data, err := json.Marshal(info.Manifest)
	if err != nil {
		t.Fatal(err)
	}
	info.XXH3 = chunk.Hash(data)
	info.Key = path.Join(path.Dir(info.Key), "manifest-"+info.XXH3+".json")
	if err = f.archives.Put(context.Background(), info.Key, bytes.NewReader(data), int64(len(data))); err != nil {
		t.Fatal(err)
	}
	return info
}

func TestBackupReferencedRootsAndLegacySupersetRestore(t *testing.T) {
	f := newBackupFixture(t)
	ctx := context.Background()
	orphan := []byte("uploaded immutable orphan with no namespace reference")
	key, _ := chunk.Key(chunk.Hash(orphan))
	if err := f.index[0].Put(ctx, key, bytes.NewReader(orphan), int64(len(orphan))); err != nil {
		t.Fatal(err)
	}
	var extra ObjectRoot
	if err := f.index[0].WalkRecords(ctx, func(k string, r clusterstore.Record) error {
		if k == key {
			extra = ObjectRoot{Key: k, Record: r}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	info, err := f.store.Create(ctx, f.source)
	if err != nil {
		t.Fatal(err)
	}
	if extra.Key == "" {
		t.Fatal("orphan placement absent")
	}
	for _, r := range info.Manifest.Objects {
		if r.Key == key {
			t.Fatal("backup roots pinned an unreferenced placement")
		}
	}
	selected, err := f.store.CreateNamespace(ctx, f.source, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, root := range selected.Manifest.Objects {
		if root.Key == key {
			t.Fatal("single namespace backup pinned an orphan")
		}
	}
	legacySelected := rewriteManifest(t, f, selected, append(append([]ObjectRoot{}, selected.Manifest.Objects...), extra))
	current, err := f.source.Capture(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	selectedOptions := NamespaceRestoreOptions{Current: current, Authority: restoreOptions(f).Authority, VerifyObject: f.verify}
	if _, err = f.store.RestoreNamespace(ctx, legacySelected.Key, filepath.Join(f.root, "legacy-selected"), selectedOptions); err != nil {
		t.Fatalf("legacy namespace superset rejected: %v", err)
	}
	legacy := rewriteManifest(t, f, info, append(append([]ObjectRoot{}, info.Manifest.Objects...), extra))
	if _, err = f.store.Restore(ctx, legacy.Key, filepath.Join(f.root, "legacy-restored"), restoreOptions(f)); err != nil {
		t.Fatalf("valid legacy superset rejected: %v", err)
	}
	forged := extra
	forged.Record.Replicas = append([]clusterstore.Replica(nil), extra.Record.Replicas...)
	forged.Record.Replicas[0].NodeID = "forged"
	bad := rewriteManifest(t, f, info, append(append([]ObjectRoot{}, info.Manifest.Objects...), forged))
	if _, err = f.store.Restore(ctx, bad.Key, filepath.Join(f.root, "forged"), restoreOptions(f)); err == nil {
		t.Fatal("forged legacy extra root accepted")
	}
	missing := rewriteManifest(t, f, info, nil)
	if _, err = f.store.Restore(ctx, missing.Key, filepath.Join(f.root, "missing"), restoreOptions(f)); err == nil {
		t.Fatal("manifest omitted a required namespace reference")
	}
	// Removing an unreferenced Data entity is safe for new backups, while old
	// manifests which explicitly depended on it must still fail object checks.
	report := collectFixtureOrphan(t, f, info.Manifest.Objects)
	if report.Deleted != 3 || report.RemovedPlacements != 1 {
		t.Fatalf("signed GC did not collect exactly the orphan: %+v", report)
	}
	for _, objects := range f.objects {
		if _, err := objects.Stat(ctx, clusterdata.ObjectKey(extra.Record.Descriptor)); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("orphan survived GC: %v", err)
		}
	}

	if _, err = f.store.Restore(ctx, legacy.Key, filepath.Join(f.root, "legacy-lost-object"), restoreOptions(f)); err == nil {
		t.Fatal("legacy extra object bypassed full verification")
	}

	if _, err = f.store.RestoreNamespace(ctx, legacySelected.Key, filepath.Join(f.root, "selected-lost-extra"), selectedOptions); err == nil {
		t.Fatal("legacy selected extra bypassed verification")
	}
	if _, err = f.store.RestoreNamespace(ctx, selected.Key, filepath.Join(f.root, "selected-orphan-collected"), selectedOptions); err != nil {
		t.Fatalf("namespace backup depended on collected orphan: %v", err)
	}
	restored, err := f.store.Restore(ctx, info.Key, filepath.Join(f.root, "orphan-collected"), restoreOptions(f))
	if err != nil {
		t.Fatalf("new backup depended on collected orphan: %v", err)
	}
	if restored.Header.Sequence <= info.Manifest.Header.Sequence || restored.Header.DomainApplied["placement"] != restored.Header.Sequence || restored.Header.HeadHash == info.Manifest.Header.HeadHash {
		t.Fatalf("restore did not append pruning suffix: %+v", restored)
	}
	replayAndRewriteRestored(t, f, restored, filepath.Join(f.root, "orphan-collected"), key, orphan)

}
