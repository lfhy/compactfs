//go:build linux

package replica

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"

	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils"
)

type replicaStoreFixture struct {
	home      *HomeEngine
	namespace *meta.Namespace
	config    meta.HomeConfig
	wire      []byte
	info      meta.MutationSnapshotInfo
}

func newReplicaStoreFixture(t *testing.T) replicaStoreFixture {
	t.Helper()
	ctx := context.Background()
	config := meta.HomeConfig{Domain: "namespace", HomeIncarnation: "store-home", HomeEpoch: "store-epoch"}
	base, err := meta.Open(meta.Options{Path: filepath.Join(t.TempDir(), "home"), Engine: meta.EngineNative})
	if err != nil {
		t.Fatal(err)
	}
	home, err := NewHomeEngine(ctx, base, config)
	if err != nil {
		_ = base.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := home.Close(); err != nil {
			t.Errorf("close source: %v", err)
		}
	})
	if err := meta.EnsureNamespaces(ctx, home, map[string]string{"": ""}); err != nil {
		t.Fatal(err)
	}
	namespace, err := meta.OpenNamespace(ctx, home)
	if err != nil {
		t.Fatal(err)
	}
	format, err := fsformat.New(64 << 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := meta.EnsureFormat(ctx, home, format); err != nil {
		t.Fatal(err)
	}
	entry, err := namespace.Create(ctx, 1, "seed", meta.KindFile, 0o640, 17, 23)
	if err != nil {
		t.Fatal(err)
	}
	if err := namespace.SetXattr(ctx, entry.Inode, "user.binary/\xff", bytes.Repeat([]byte{0, 0xff, 3, 9}, 512), 0); err != nil {
		t.Fatal(err)
	}
	var wire bytes.Buffer
	info, err := home.CaptureMutationSnapshot(ctx, &wire, meta.MutationSnapshotLimits{})
	if err != nil {
		t.Fatal(err)
	}
	return replicaStoreFixture{home: home, namespace: namespace, config: config, wire: wire.Bytes(), info: info}
}

func replicaStoreOptions(t *testing.T, kind string, fixture replicaStoreFixture) ReplicaStoreConfig {
	t.Helper()
	path := filepath.Join(t.TempDir(), "replica")
	unlock, err := utils.LockState(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(unlock)
	return ReplicaStoreConfig{Options: meta.Options{Path: path, Engine: kind, SyncPolicy: meta.SyncNever}, Home: fixture.config}
}

func openReplicaStoreTest(t *testing.T, config ReplicaStoreConfig) *ReplicaStore {
	t.Helper()
	store, err := OpenReplicaStore(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func assertReplicaStorePosition(t *testing.T, store meta.Engine, config meta.HomeConfig, sequence uint64) {
	t.Helper()
	position, err := meta.ReadMutationPosition(context.Background(), store, config.Domain)
	if err != nil || position.Sequence != sequence || position.HomeIncarnation != config.HomeIncarnation || position.HomeEpoch != config.HomeEpoch {
		t.Fatalf("position = %+v, %v; want %d", position, err, sequence)
	}
}

func assertReplicaStoreSnapshot(t *testing.T, store meta.Engine, fixture replicaStoreFixture) {
	t.Helper()
	namespace, err := meta.OpenNamespace(context.Background(), store)
	if err != nil {
		t.Fatal(err)
	}
	if namespace.VolumeID() != fixture.namespace.VolumeID() || !reflect.DeepEqual(namespace.Snapshot(), fixture.namespace.Snapshot()) {
		t.Fatal("installed namespace differs from source")
	}
}

type replicaStoreUnreadable struct{}

func (replicaStoreUnreadable) Read([]byte) (int, error) { panic("idempotent retry read stream") }

func TestReplicaStoreInstallLostReplyAndTailReopen(t *testing.T) {
	for _, kind := range []string{meta.EngineNative, meta.EngineBolt} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			fixture := newReplicaStoreFixture(t)
			config := replicaStoreOptions(t, kind, fixture)
			store := openReplicaStoreTest(t, config)
			if _, ok := any(store).(meta.AsyncUpdater); ok {
				t.Fatal("replaceable store exposed asynchronous admission")
			}
			assertReplicaStorePosition(t, store, fixture.config, 0)
			// A valid stream whose declared digest differs must not replace the
			// old database, even though its own footer verifies correctly.
			wrong := fixture.info
			wrong.XXH3 = "00000000000000000000000000000000"
			result, err := store.Install(ctx, bytes.NewReader(fixture.wire), wrong)
			if !errors.Is(err, meta.ErrMutationSnapshot) || result.Published || result.Durable || !result.Ready {
				t.Fatalf("mismatched declaration = %+v, %v", result, err)
			}
			assertReplicaStorePosition(t, store, fixture.config, 0)
			result, err = store.Install(ctx, bytes.NewReader(fixture.wire), fixture.info)
			if err != nil || !result.Published || !result.Durable || !result.Ready || result.Info != fixture.info || result.PreviousPath == "" {
				t.Fatalf("install = %+v, %v", result, err)
			}
			previous, err := os.Lstat(result.PreviousPath)
			if err != nil {
				t.Fatal(err)
			}
			old, err := meta.Open(meta.Options{Path: result.PreviousPath, Engine: kind})
			if err != nil {
				t.Fatal(err)
			}
			assertReplicaStorePosition(t, old, fixture.config, 0)
			if err := old.Close(); err != nil {
				t.Fatal(err)
			}
			assertReplicaStoreSnapshot(t, store, fixture)
			if _, err := fixture.namespace.Create(ctx, 1, "tail-one", meta.KindFile, 0o600, 1, 2); err != nil {
				t.Fatal(err)
			}
			if _, err := fixture.namespace.Create(ctx, 1, "tail-two", meta.KindFile, 0o604, 3, 4); err != nil {
				t.Fatal(err)
			}
			outbox, err := meta.NewOutbox(fixture.home.Base(), fixture.config.Domain)
			if err != nil {
				t.Fatal(err)
			}
			events, err := outbox.Read(ctx, fixture.info.Sequence, 10)
			if err != nil || len(events) != 2 {
				t.Fatalf("tail = %d events, %v", len(events), err)
			}
			for _, event := range events {
				if err := meta.ApplyMutationEvent(ctx, store, event); err != nil {
					t.Fatal(err)
				}
			}
			// Losing an installation reply must never cause the original image
			// to overwrite these ordinary S+1/S+2 mutations.
			result, err = store.Install(ctx, replicaStoreUnreadable{}, fixture.info)
			if err != nil || !result.Published || !result.Durable || !result.Ready || result.Position.Sequence != events[1].Sequence {
				t.Fatalf("lost reply retry = %+v, %v", result, err)
			}
			assertReplicaStoreSnapshot(t, store, fixture)
			if result, err := store.Install(ctx, replicaStoreUnreadable{}, wrong); !errors.Is(err, ErrReplicaSnapshotStale) || result.Published || !result.Ready {
				t.Fatalf("stale different snapshot = %+v, %v", result, err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			store = openReplicaStoreTest(t, config)
			receipt, found, err := meta.ReadMutationSnapshotReceipt(ctx, store, fixture.config.Domain)
			if err != nil || !found || receipt != fixture.info {
				t.Fatalf("reopened receipt = %+v, %v, %v", receipt, found, err)
			}
			result, err = store.Install(ctx, replicaStoreUnreadable{}, fixture.info)
			if err != nil || result.Position.Sequence != events[1].Sequence {
				t.Fatalf("reopened retry = %+v, %v", result, err)
			}
			assertReplicaStoreSnapshot(t, store, fixture)
			matches, err := filepath.Glob(filepath.Join(filepath.Dir(config.Options.Path), store.jobPrefix()+"*", "database"))
			if err != nil || len(matches) != 1 {
				t.Fatalf("retained old databases = %v, %v", matches, err)
			}
			retained, err := os.Lstat(matches[0])
			if err != nil || !os.SameFile(previous, retained) {
				t.Fatalf("old database was not preserved: %v", err)
			}
		})
	}
}

type replicaStoreFaultEngine struct {
	meta.Engine
	failSync  atomic.Bool
	failClose atomic.Bool
	closes    atomic.Int32
	fault     error
}

func (e *replicaStoreFaultEngine) Sync(ctx context.Context) error {
	if e.failSync.Load() {
		return e.fault
	}
	return e.Engine.(meta.Syncer).Sync(ctx)
}
func (e *replicaStoreFaultEngine) Close() error {
	e.closes.Add(1)
	err := e.Engine.Close()
	if e.failClose.Load() {
		err = errors.Join(err, e.fault)
	}
	return err
}

func TestReplicaStoreFailurePublicationAndStartupRecovery(t *testing.T) {
	for _, kind := range []string{meta.EngineNative, meta.EngineBolt} {
		for _, failure := range []string{"old-sync", "old-close", "before-exchange", "directory-sync", "new-open", "new-sync"} {
			t.Run(kind+"/"+failure, func(t *testing.T) {
				ctx := context.Background()
				fixture := newReplicaStoreFixture(t)
				config := replicaStoreOptions(t, kind, fixture)
				fault := errors.New("injected " + failure)
				var old *replicaStoreFaultEngine
				var opens int
				var exchanged bool
				ops := replicaStoreOperations{exchange: exchangeReplicaStore, syncDir: utils.SyncDir}
				ops.open = func(options meta.Options) (meta.Engine, error) {
					opens++
					if opens == 2 && failure == "new-open" {
						return nil, fault
					}
					base, err := meta.Open(options)
					if err != nil {
						return nil, err
					}
					engine := &replicaStoreFaultEngine{Engine: base, fault: fault}
					if opens == 1 {
						old = engine
					} else if failure == "new-sync" {
						engine.failSync.Store(true)
					}
					return engine, nil
				}
				ops.exchange = func(candidate, active string) error {
					if failure == "before-exchange" {
						return fault
					}
					err := exchangeReplicaStore(candidate, active)
					exchanged = err == nil
					return err
				}
				ops.syncDir = func(path string) error {
					if exchanged && failure == "directory-sync" {
						return fault
					}
					return utils.SyncDir(path)
				}
				store, err := openReplicaStore(ctx, config, ops)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = store.Close() })
				old.failSync.Store(failure == "old-sync")
				old.failClose.Store(failure == "old-close")
				result, err := store.Install(ctx, bytes.NewReader(fixture.wire), fixture.info)
				wantPublished := failure == "directory-sync" || failure == "new-open" || failure == "new-sync"
				wantDurable := failure == "new-open" || failure == "new-sync"
				if !errors.Is(err, fault) || result.Published != wantPublished || result.Durable != wantDurable || result.Ready {
					t.Fatalf("failure result = %+v, %v", result, err)
				}
				if err := store.View(ctx, func(meta.ReadTx) error { t.Error("failed store admitted a view"); return nil }); !errors.Is(err, ErrReplicaStoreUnavailable) {
					t.Fatalf("failed store remained available: %v", err)
				}
				if err := store.Close(); err != nil {
					t.Fatal(err)
				}
				if old.closes.Load() != 1 {
					t.Fatalf("old engine closed %d times", old.closes.Load())
				}
				store = openReplicaStoreTest(t, config)
				wantSequence := uint64(0)
				if wantPublished {
					wantSequence = fixture.info.Sequence
					if _, err := os.Lstat(result.PreviousPath); err != nil {
						t.Fatalf("recovery lost old database: %v", err)
					}
					assertReplicaStoreSnapshot(t, store, fixture)
				}
				assertReplicaStorePosition(t, store, fixture.config, wantSequence)
				if _, err := os.Lstat(store.intentPath()); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("recovery left intent: %v", err)
				}
				result, err = store.Install(ctx, bytes.NewReader(fixture.wire), fixture.info)
				if err != nil || !result.Published || !result.Durable || !result.Ready {
					t.Fatalf("retry after recovery = %+v, %v", result, err)
				}
			})
		}
	}
}

func TestReplicaStoreRecoveryNeverCreatesMissingOrPartialPaths(t *testing.T) {
	for _, kind := range []string{meta.EngineNative, meta.EngineBolt} {
		for _, state := range []string{"absent-candidate", "partial-candidate", "absent-active"} {
			t.Run(kind+"/"+state, func(t *testing.T) {
				fixture := newReplicaStoreFixture(t)
				config := replicaStoreOptions(t, kind, fixture)
				store := openReplicaStoreTest(t, config)
				job, err := os.MkdirTemp(filepath.Dir(config.Options.Path), store.jobPrefix())
				if err != nil {
					t.Fatal(err)
				}
				before, err := meta.ReadMutationPosition(context.Background(), store, fixture.config.Domain)
				if err != nil {
					t.Fatal(err)
				}
				intent := replicaInstallIntent{Version: 1, Home: eventualHome(fixture.config), Kind: kind, Info: fixture.info, Job: filepath.Base(job), Before: before}
				if err := store.writeIntent(intent); err != nil {
					t.Fatal(err)
				}
				if state == "partial-candidate" {
					candidate := filepath.Join(job, "database")
					if kind == meta.EngineNative {
						err = os.Mkdir(candidate, 0o700)
					} else {
						err = os.WriteFile(candidate, nil, 0o600)
					}
					if err != nil {
						t.Fatal(err)
					}
				}
				if err := store.Close(); err != nil {
					t.Fatal(err)
				}
				if state == "absent-active" {
					if err := os.Rename(config.Options.Path, config.Options.Path+".displaced"); err != nil {
						t.Fatal(err)
					}
				}
				ops := replicaStoreOperations{exchange: exchangeReplicaStore, syncDir: utils.SyncDir, open: func(options meta.Options) (meta.Engine, error) {
					if options.Path != config.Options.Path {
						t.Fatalf("recovery attempted to open candidate: %q", options.Path)
					}
					return meta.Open(options)
				}}
				reopened, err := openReplicaStore(context.Background(), config, ops)
				if state == "absent-active" {
					if reopened != nil || !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("missing active was recreated: %v, %v", reopened, err)
					}
					for _, path := range []string{job, store.intentPath(), config.Options.Path + ".displaced"} {
						if _, err := os.Lstat(path); err != nil {
							t.Fatalf("failed recovery removed evidence %q: %v", path, err)
						}
					}
					if _, err := os.Lstat(config.Options.Path); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("missing active path now exists: %v", err)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = reopened.Close() })
				assertReplicaStorePosition(t, reopened, fixture.config, 0)
				if _, err := os.Lstat(job); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("pre-exchange recovery did not abort owned job: %v", err)
				}
			})
		}
	}
}

type replicaStoreCancelReader struct {
	ctx     context.Context
	entered chan struct{}
}

func (r replicaStoreCancelReader) Read([]byte) (int, error) {
	close(r.entered)
	<-r.ctx.Done()
	return 0, r.ctx.Err()
}

func TestReplicaStoreCancellationAndCloseJoin(t *testing.T) {
	for _, kind := range []string{meta.EngineNative, meta.EngineBolt} {
		t.Run(kind, func(t *testing.T) {
			fixture := newReplicaStoreFixture(t)
			config := replicaStoreOptions(t, kind, fixture)
			store := openReplicaStoreTest(t, config)
			ctx, cancel := context.WithCancel(context.Background())
			entered := make(chan struct{})
			type outcome struct {
				result ReplicaInstallResult
				err    error
			}
			done := make(chan outcome, 1)
			go func() {
				result, err := store.Install(ctx, replicaStoreCancelReader{ctx: ctx, entered: entered}, fixture.info)
				done <- outcome{result, err}
			}()
			<-entered
			cancel()
			canceled := <-done
			if !errors.Is(canceled.err, context.Canceled) || canceled.result.Published || !canceled.result.Ready {
				t.Fatalf("canceled install = %+v, %v", canceled.result, canceled.err)
			}
			assertReplicaStorePosition(t, store, fixture.config, 0)
			viewEntered, release := make(chan struct{}), make(chan struct{})
			viewDone := make(chan error, 1)
			go func() {
				viewDone <- store.View(context.Background(), func(meta.ReadTx) error {
					close(viewEntered)
					<-release
					return nil
				})
			}()
			<-viewEntered
			closed := make(chan error, 1)
			go func() { closed <- store.Close() }()
			<-store.life.Done()
			select {
			case err := <-closed:
				t.Fatalf("Close returned while View held base: %v", err)
			default:
			}
			close(release)
			if err := <-viewDone; err != nil {
				t.Fatal(err)
			}
			if err := <-closed; err != nil {
				t.Fatal(err)
			}
			if err := store.Update(context.Background(), func(meta.Tx) error { t.Error("closed callback executed"); return nil }); !errors.Is(err, ErrReplicaStoreUnavailable) {
				t.Fatalf("closed Update = %v", err)
			}
			if _, err := store.Install(context.Background(), nil, fixture.info); !errors.Is(err, ErrReplicaStoreUnavailable) {
				t.Fatalf("closed Install = %v", err)
			}
			store = openReplicaStoreTest(t, config)
			assertReplicaStorePosition(t, store, fixture.config, 0)
		})
	}
}

func TestReplicaStoreCloseFailureReleasesBaseAndKeepsOuterLock(t *testing.T) {
	for _, kind := range []string{meta.EngineNative, meta.EngineBolt} {
		t.Run(kind, func(t *testing.T) {
			fixture := newReplicaStoreFixture(t)
			config := replicaStoreOptions(t, kind, fixture)
			fault := errors.New("injected final Close failure")
			var engine *replicaStoreFaultEngine
			ops := replicaStoreOperations{exchange: exchangeReplicaStore, syncDir: utils.SyncDir, open: func(options meta.Options) (meta.Engine, error) {
				base, err := meta.Open(options)
				if err != nil {
					return nil, err
				}
				engine = &replicaStoreFaultEngine{Engine: base, fault: fault}
				return engine, nil
			}}
			store, err := openReplicaStore(context.Background(), config, ops)
			if err != nil {
				t.Fatal(err)
			}
			engine.failClose.Store(true)
			for range 2 {
				if err := store.Close(); !errors.Is(err, fault) {
					t.Fatalf("Close error = %v", err)
				}
			}
			if engine.closes.Load() != 1 {
				t.Fatalf("base closed %d times", engine.closes.Load())
			}
			if unlock, err := utils.LockState(config.Options.Path); err == nil {
				unlock()
				t.Fatal("store released its caller's outer path lock")
			}
			reopened := openReplicaStoreTest(t, config)
			assertReplicaStorePosition(t, reopened, fixture.config, 0)
		})
	}
}

func TestReplicaStoreRejectsDifferentHomeAndAlreadyCanceledInstall(t *testing.T) {
	for _, kind := range []string{meta.EngineNative, meta.EngineBolt} {
		t.Run(kind, func(t *testing.T) {
			fixture := newReplicaStoreFixture(t)
			config := replicaStoreOptions(t, kind, fixture)
			store := openReplicaStoreTest(t, config)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			result, err := store.Install(ctx, replicaStoreUnreadable{}, fixture.info)
			if !errors.Is(err, context.Canceled) || result.Published || !result.Ready {
				t.Fatalf("already canceled install = %+v, %v", result, err)
			}
			foreign := fixture.info
			foreign.HomeIncarnation += "-other"
			if _, err := store.Install(context.Background(), replicaStoreUnreadable{}, foreign); !errors.Is(err, meta.ErrHomeEpoch) {
				t.Fatalf("foreign Home accepted: %v", err)
			}
			assertReplicaStorePosition(t, store, fixture.config, 0)
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			changed := config
			changed.Home.HomeEpoch += "-other"
			if reopened, err := OpenReplicaStore(context.Background(), changed); reopened != nil || !errors.Is(err, meta.ErrHomeEpoch) {
				if reopened != nil {
					_ = reopened.Close()
				}
				t.Fatalf("Open changed Home generation: %v", err)
			}
			store = openReplicaStoreTest(t, config)
			assertReplicaStorePosition(t, store, fixture.config, 0)
		})
	}
}
