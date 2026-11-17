package meta

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
)

func TestMutationReplicaInitialPinSurvivesReopen(t *testing.T) {
	for _, kind := range []string{EngineNative, EngineBolt} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "metadata")
			engine := openMutationReplicaInitEngine(t, kind, path)
			config := HomeConfig{Domain: "namespace", HomeIncarnation: "home-a", HomeEpoch: "epoch-a"}
			if err := engine.Update(ctx, func(tx Tx) error {
				return tx.Put([]byte("replica-init-test"), []byte("untouched"), []byte("original"))
			}); err != nil {
				t.Fatal(err)
			}
			if err := InitMutationReplica(ctx, engine, config); err != nil {
				t.Fatal(err)
			}
			assertMutationReplicaInitPosition(t, engine, config, 0)
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}
			engine = openMutationReplicaInitEngine(t, kind, path)
			assertMutationReplicaInitPosition(t, engine, config, 0)
			if err := InitMutationReplica(ctx, engine, config); err != nil {
				t.Fatalf("exact Home pin could not reopen: %v", err)
			}
			payload, err := PrepareReplication(ctx, engine, func(tx Tx) error {
				return tx.Put([]byte("replica-init-test"), []byte("untouched"), []byte("foreign"))
			})
			if err != nil {
				t.Fatal(err)
			}
			for _, foreign := range []HomeConfig{
				{Domain: config.Domain, HomeIncarnation: "home-b", HomeEpoch: config.HomeEpoch},
				{Domain: config.Domain, HomeIncarnation: config.HomeIncarnation, HomeEpoch: "epoch-b"},
			} {
				if err := InitMutationReplica(ctx, engine, foreign); !errors.Is(err, ErrHomeEpoch) {
					t.Fatalf("sequence-zero pin accepted foreign initialization %+v: %v", foreign, err)
				}
				event, err := NewHomeMutationEvent(foreign.Domain, foreign.HomeIncarnation, foreign.HomeEpoch, 1, payload)
				if err != nil {
					t.Fatal(err)
				}
				if err := ApplyMutationEvent(ctx, engine, event); !errors.Is(err, ErrHomeEpoch) {
					t.Fatalf("sequence-zero pin accepted foreign first event %+v: %v", foreign, err)
				}
			}
			assertMutationReplicaInitPosition(t, engine, config, 0)
			if err := engine.View(ctx, func(tx ReadTx) error {
				value, err := tx.Get([]byte("replica-init-test"), []byte("untouched"))
				if err != nil || string(value) != "original" {
					t.Fatalf("Home pin changed unrelated state: %q, %v", value, err)
				}
				_, err = tx.Get([]byte(stateBucket), []byte(stateVersion))
				if !errors.Is(err, ErrNotFound) {
					t.Fatalf("initialization created namespace state: %v", err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestMutationReplicaInitRejectsExistingNamespaceWithoutChangingIt(t *testing.T) {
	checkMutationInitRejectsExistingNamespace(t, InitMutationReplica)
}

func TestHomeWriterRejectsUntrackedNamespace(t *testing.T) {
	checkMutationInitRejectsExistingNamespace(t, func(ctx context.Context, engine Engine, config HomeConfig) error {
		home, err := NewHomeWriter(ctx, engine, config)
		if home != nil {
			_ = home.Close()
		}
		return err
	})
}

func checkMutationInitRejectsExistingNamespace(t *testing.T, initialize func(context.Context, Engine, HomeConfig) error) {
	t.Helper()
	for _, kind := range []string{EngineNative, EngineBolt} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "metadata")
			engine := openMutationReplicaInitEngine(t, kind, path)
			namespace, err := OpenNamespace(ctx, engine)
			if err != nil {
				t.Fatal(err)
			}
			entry, err := namespace.Create(ctx, 1, "existing", KindFile, 0o640, 123, 456)
			if err != nil {
				t.Fatal(err)
			}
			if err := namespace.SetXattr(ctx, entry.Inode, "user.preserved", []byte("value"), 0); err != nil {
				t.Fatal(err)
			}
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			before, err := (&EngineStore{Engine: engine}).Load(ctx)
			if err != nil {
				t.Fatal(err)
			}
			volumeID := namespace.VolumeID()
			config := HomeConfig{Domain: "namespace", HomeIncarnation: "home-a", HomeEpoch: "epoch-a"}
			if err := initialize(ctx, engine, config); !errors.Is(err, ErrMutationSnapshot) {
				t.Fatalf("initialized over unrelated namespace: %v", err)
			}
			position, err := ReadMutationPosition(ctx, engine, config.Domain)
			if err != nil || position != (MutationPosition{}) {
				t.Fatalf("rejected initialization published a Home pin: %+v, %v", position, err)
			}
			after, err := (&EngineStore{Engine: engine}).Load(ctx)
			if err != nil || !reflect.DeepEqual(after, before) {
				t.Fatalf("rejected initialization changed namespace: before=%+v after=%+v err=%v", before, after, err)
			}
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}
			engine = openMutationReplicaInitEngine(t, kind, path)
			reopened, err := OpenNamespace(ctx, engine)
			if err != nil {
				t.Fatal(err)
			}
			if reopened.VolumeID() != volumeID {
				t.Fatalf("rejected initialization changed volume ID: got %q, want %q", reopened.VolumeID(), volumeID)
			}
			after, err = (&EngineStore{Engine: engine}).Load(ctx)
			if err != nil || !reflect.DeepEqual(after, before) {
				t.Fatalf("reopened namespace changed after rejected initialization: before=%+v after=%+v err=%v", before, after, err)
			}
			if err := initialize(ctx, engine, config); !errors.Is(err, ErrMutationSnapshot) {
				t.Fatalf("reopened unrelated namespace accepted initialization: %v", err)
			}
		})
	}
}

func TestMutationReplicaInitRetriesFailedSyncBeforeSuccess(t *testing.T) {
	for _, kind := range []string{EngineNative, EngineBolt} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "metadata")
			base := openMutationReplicaInitEngine(t, kind, path)
			syncFailure := errors.New("test replica pin Sync failure")
			engine := &mutationReplicaInitSyncEngine{Engine: base, failure: syncFailure}
			config := HomeConfig{Domain: "namespace", HomeIncarnation: "home-a", HomeEpoch: "epoch-a"}
			for attempt := 1; attempt <= 2; attempt++ {
				if err := InitMutationReplica(ctx, engine, config); !errors.Is(err, syncFailure) {
					t.Fatalf("initialization attempt %d advertised success before durable Sync: %v", attempt, err)
				}
				// ReadMutationPosition reports native visibility, not durability.
				// Seeing the pin must not let a retry bypass the failed barrier.
				assertMutationReplicaInitPosition(t, engine, config, 0)
			}
			if engine.syncCalls != 2 {
				t.Fatalf("initialization retries made %d Sync calls, want 2", engine.syncCalls)
			}
			foreign := config
			foreign.HomeEpoch = "foreign-epoch"
			if err := InitMutationReplica(ctx, engine, foreign); !errors.Is(err, ErrHomeEpoch) {
				t.Fatalf("failed durability barrier allowed Home replacement: %v", err)
			}
			engine.failure = nil
			if err := InitMutationReplica(ctx, engine, config); err != nil {
				t.Fatalf("initialization could not recover its durability barrier: %v", err)
			}
			if engine.syncCalls != 3 {
				t.Fatalf("recovered initialization made %d Sync calls, want 3", engine.syncCalls)
			}
			if err := base.Close(); err != nil {
				t.Fatal(err)
			}
			reopened := openMutationReplicaInitEngine(t, kind, path)
			assertMutationReplicaInitPosition(t, reopened, config, 0)
			if err := InitMutationReplica(ctx, reopened, config); err != nil {
				t.Fatalf("durable pin could not reopen: %v", err)
			}
		})
	}
}

func openMutationReplicaInitEngine(t *testing.T, kind, path string) Engine {
	t.Helper()
	engine, err := Open(Options{Path: path, Engine: kind, SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	return engine
}

func assertMutationReplicaInitPosition(t *testing.T, engine Engine, config HomeConfig, sequence uint64) {
	t.Helper()
	want := MutationPosition{HomeIncarnation: config.HomeIncarnation, HomeEpoch: config.HomeEpoch, Sequence: sequence}
	got, err := ReadMutationPosition(context.Background(), engine, config.Domain)
	if err != nil || got != want {
		t.Fatalf("replica Home position = %+v, %v; want %+v", got, err, want)
	}
}

type mutationReplicaInitSyncEngine struct {
	Engine
	failure   error
	syncCalls int
}

func (e *mutationReplicaInitSyncEngine) Sync(ctx context.Context) error {
	e.syncCalls++
	if e.failure != nil {
		return e.failure
	}
	return e.Engine.(Syncer).Sync(ctx)
}
