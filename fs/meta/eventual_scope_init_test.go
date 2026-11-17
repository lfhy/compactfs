package meta

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
)

func TestEventualInitializationRejectsInitializedCatalogScope(t *testing.T) {
	for _, kind := range []string{EngineNative, EngineBolt} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "metadata")
			base := openMutationReplicaInitEngine(t, kind, path)
			wanted := map[string]string{"": "", "team-a": "a", "team-ab": "ab"}
			if err := EnsureNamespaces(ctx, base, wanted); err != nil {
				t.Fatal(err)
			}
			scoped, err := Scope(base, "ab")
			if err != nil {
				t.Fatal(err)
			}
			namespace, err := OpenNamespace(ctx, scoped)
			if err != nil {
				t.Fatal(err)
			}
			entry, err := namespace.Create(ctx, 1, "existing", KindFile, 0o640, 123, 456)
			if err != nil {
				t.Fatal(err)
			}
			if err := namespace.SetXattr(ctx, entry.Inode, "user.preserved", []byte{0xff, 0, 1}, 0); err != nil {
				t.Fatal(err)
			}
			if err := base.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			before, err := (&EngineStore{Engine: scoped}).Load(ctx)
			if err != nil {
				t.Fatal(err)
			}
			volumeID := namespace.VolumeID()
			config := HomeConfig{Domain: "namespace", HomeIncarnation: "home", HomeEpoch: "epoch"}
			for _, phase := range []string{"original", "reopened"} {
				if phase == "reopened" {
					if err := base.Close(); err != nil {
						t.Fatal(err)
					}
					base = openMutationReplicaInitEngine(t, kind, path)
				}
				home, err := NewHomeWriter(ctx, base, config)
				if home != nil {
					_ = home.Close()
				}
				if !errors.Is(err, ErrMutationSnapshot) {
					t.Fatalf("%s Home accepted existing named Namespace: %v", phase, err)
				}
				if err := InitMutationReplica(ctx, base, config); !errors.Is(err, ErrMutationSnapshot) {
					t.Fatalf("%s replica accepted existing named Namespace: %v", phase, err)
				}
				assertEventualCatalogBaseline(t, base, wanted, "ab", before, volumeID)
				if err := base.View(ctx, func(tx ReadTx) error {
					for _, bucket := range []string{homeSequenceBucket, mutationReplicaBucket} {
						if _, err := tx.Get([]byte(bucket), []byte(config.Domain)); !errors.Is(err, ErrNotFound) {
							t.Fatalf("%s rejected initialization wrote %q marker: %v", phase, bucket, err)
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestEventualEmptyCatalogScopesCaptureLaterInitialization(t *testing.T) {
	for _, kind := range []string{EngineNative, EngineBolt} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			root := t.TempDir()
			sourcePath, targetPath := filepath.Join(root, "source"), filepath.Join(root, "target")
			source := openMutationReplicaInitEngine(t, kind, sourcePath)
			target := openMutationReplicaInitEngine(t, kind, targetPath)
			wanted := map[string]string{"": "", "team-a": "a", "team-ab": "ab"}
			if err := EnsureNamespaces(ctx, source, wanted); err != nil {
				t.Fatal(err)
			}
			// An empty target catalog is permitted too. Its display names are
			// replaced by the authoritative catalog carried in the Home stream.
			if err := EnsureNamespaces(ctx, target, map[string]string{"placeholder": "a"}); err != nil {
				t.Fatal(err)
			}
			config := HomeConfig{Domain: "namespace", HomeIncarnation: "home", HomeEpoch: "epoch"}
			home, err := NewHomeWriter(ctx, source, config)
			if err != nil {
				t.Fatalf("Home rejected catalog with no initialized Namespace: %v", err)
			}
			t.Cleanup(func() { _ = home.Close() })
			if err := InitMutationReplica(ctx, target, config); err != nil {
				t.Fatalf("replica rejected catalog with no initialized Namespace: %v", err)
			}
			writer := &eventualScopeHomeEngine{Engine: source, home: home}
			if err := EnsureNamespaces(ctx, writer, wanted); err != nil {
				t.Fatal(err)
			}
			scoped, err := Scope(writer, "ab")
			if err != nil {
				t.Fatal(err)
			}
			namespace, err := OpenNamespace(ctx, scoped)
			if err != nil {
				t.Fatal(err)
			}
			entry, err := namespace.Create(ctx, 1, "created-through-home", KindFile, 0o600, 17, 23)
			if err != nil {
				t.Fatal(err)
			}
			if err := namespace.SetXattr(ctx, entry.Inode, "user.created", []byte("through-home"), 0); err != nil {
				t.Fatal(err)
			}
			before, err := (&EngineStore{Engine: scoped}).Load(ctx)
			if err != nil {
				t.Fatal(err)
			}
			volumeID := namespace.VolumeID()
			outbox, err := NewOutbox(source, config.Domain)
			if err != nil {
				t.Fatal(err)
			}
			events, err := outbox.Read(ctx, 0, MaxMutationEventReadLimit)
			if err != nil || len(events) == 0 {
				t.Fatalf("later namespace initialization was not captured: events=%d err=%v", len(events), err)
			}
			for _, event := range events {
				if err := ApplyMutationEvent(ctx, target, event); err != nil {
					t.Fatalf("apply captured event %d: %v", event.Sequence, err)
				}
			}
			assertEventualCatalogBaseline(t, target, wanted, "ab", before, volumeID)
			if err := home.Close(); err != nil {
				t.Fatal(err)
			}
			if err := source.Close(); err != nil {
				t.Fatal(err)
			}
			source = openMutationReplicaInitEngine(t, kind, sourcePath)
			recoveredHome, err := NewHomeWriter(ctx, source, config)
			if err != nil {
				t.Fatalf("existing Home rejected its initialized named scope: %v", err)
			}
			t.Cleanup(func() { _ = recoveredHome.Close() })
			last := events[len(events)-1].Sequence
			if recoveredHome.Sequence() != last {
				t.Fatalf("Home recovered sequence %d, want %d", recoveredHome.Sequence(), last)
			}
			if err := target.Close(); err != nil {
				t.Fatal(err)
			}
			target = openMutationReplicaInitEngine(t, kind, targetPath)
			if err := InitMutationReplica(ctx, target, config); err != nil {
				t.Fatalf("existing replica rejected its initialized named scope: %v", err)
			}
			assertMutationReplicaInitPosition(t, target, config, last)
			assertEventualCatalogBaseline(t, target, wanted, "ab", before, volumeID)
		})
	}
}

func assertEventualCatalogBaseline(t *testing.T, base Engine, names map[string]string, id string, want Snapshot, volumeID string) {
	t.Helper()
	ctx := context.Background()
	gotNames, err := ReadNamespaces(ctx, base)
	if err != nil || !reflect.DeepEqual(gotNames, names) {
		t.Fatalf("namespace catalog changed: got=%v want=%v err=%v", gotNames, names, err)
	}
	if err := base.View(ctx, func(tx ReadTx) error {
		if _, err := tx.Get([]byte(stateBucket), []byte(stateVersion)); !errors.Is(err, ErrNotFound) {
			t.Fatalf("default Namespace must remain uninitialized: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	scoped, err := Scope(base, id)
	if err != nil {
		t.Fatal(err)
	}
	got, err := (&EngineStore{Engine: scoped}).Load(ctx)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("named Namespace changed: got=%+v want=%+v err=%v", got, want, err)
	}
	namespace, err := OpenNamespace(ctx, scoped)
	if err != nil || namespace.VolumeID() != volumeID {
		t.Fatalf("named Namespace volume changed: got=%v want=%q err=%v", namespace, volumeID, err)
	}
}

type eventualScopeHomeEngine struct {
	Engine
	home *HomeWriter
}

func (e *eventualScopeHomeEngine) Update(ctx context.Context, fn func(Tx) error) error {
	_, err := e.home.Mutate(ctx, fn)
	return err
}
