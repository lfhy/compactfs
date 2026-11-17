package meta

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestMutationSnapshotOfferReopenAndIdempotentAck(t *testing.T) {
	for _, kind := range []string{EngineNative, EngineBolt} {
		for _, sequence := range []int{0, 3} {
			t.Run(fmt.Sprintf("%s/S=%d", kind, sequence), func(t *testing.T) {
				f := newMutationSnapshotAckFixture(t, kind, sequence)
				ctx := context.Background()
				if err := f.outbox.AckSnapshot(ctx, "peer", f.info); !errors.Is(err, ErrMutationEventConflict) {
					t.Fatalf("unissued ACK accepted: %v", err)
				}
				if err := f.outbox.IssueSnapshot(ctx, "peer", f.info); err != nil {
					t.Fatal(err)
				}
				assertMutationSnapshotPending(t, f.outbox, "peer", f.info, true)
				if cursor, err := f.outbox.AckCursor(ctx, "peer"); err != nil || cursor != 0 {
					t.Fatalf("issuance advanced ACK: %d %v", cursor, err)
				}
				if err := f.home.Close(); err != nil {
					t.Fatal(err)
				}
				if err := f.base.Close(); err != nil {
					t.Fatal(err)
				}
				base := openMutationReplicaInitEngine(t, kind, f.path)
				outbox, err := NewOutbox(base, f.config.Domain)
				if err != nil {
					t.Fatal(err)
				}
				assertMutationSnapshotPending(t, outbox, "peer", f.info, true)
				if err := outbox.AckSnapshot(ctx, "peer", f.info); err != nil {
					t.Fatal(err)
				}
				assertMutationSnapshotPending(t, outbox, "peer", MutationSnapshotInfo{}, false)
				if err := outbox.AckSnapshot(ctx, "peer", f.info); err != nil {
					t.Fatalf("lost reply retry failed: %v", err)
				}
				if cursor, err := outbox.AckCursor(ctx, "peer"); err != nil || cursor != f.info.Sequence {
					t.Fatalf("ACK=%d want=%d err=%v", cursor, f.info.Sequence, err)
				}
				if err := outbox.IssueSnapshot(ctx, "peer", f.info); err != nil {
					t.Fatalf("same-S disk loss could not reissue: %v", err)
				}
				assertMutationSnapshotPending(t, outbox, "peer", f.info, true)
				if err := outbox.AckSnapshot(ctx, "peer", f.info); err != nil {
					t.Fatal(err)
				}
				// A confirmed receipt remains retryable after normal event delivery
				// has advanced and its original snapshot event has been pruned.
				home, err := NewHomeWriter(ctx, base, f.config)
				if err != nil {
					t.Fatal(err)
				}
				defer home.Close()
				commit, err := home.Mutate(ctx, func(tx Tx) error { return tx.Put([]byte("snapshot-ack-business"), []byte("key"), []byte("S+1")) })
				if err != nil {
					t.Fatal(err)
				}
				if err := outbox.Ack(ctx, "peer", commit.Event.Sequence, commit.Event.Hash); err != nil {
					t.Fatal(err)
				}
				if _, err := outbox.Prune(ctx, commit.Event.Sequence, []string{"peer"}, 4096); err != nil {
					t.Fatal(err)
				}
				if err := outbox.AckSnapshot(ctx, "peer", f.info); err != nil {
					t.Fatalf("confirmed retry after later ACK/prune: %v", err)
				}
				if cursor, err := outbox.AckCursor(ctx, "peer"); err != nil || cursor != commit.Event.Sequence {
					t.Fatalf("receipt retry regressed ACK=%d err=%v", cursor, err)
				}
				if err := outbox.IssueSnapshot(ctx, "peer", f.info); !errors.Is(err, ErrMutationEventOrder) {
					t.Fatalf("stale reissue accepted: %v", err)
				}
				if err := base.Close(); err != nil {
					t.Fatal(err)
				}
				base = openMutationReplicaInitEngine(t, kind, f.path)
				outbox, err = NewOutbox(base, f.config.Domain)
				if err != nil {
					t.Fatal(err)
				}
				if err := outbox.AckSnapshot(ctx, "peer", f.info); err != nil {
					t.Fatalf("confirmed receipt not persisted: %v", err)
				}
			})
		}
	}
}

func TestMutationSnapshotOfferRejectsChangedIdentityAndInfo(t *testing.T) {
	for _, field := range []string{"version", "domain", "incarnation", "epoch", "sequence", "digest", "bytes", "records"} {
		t.Run(field, func(t *testing.T) {
			f := newMutationSnapshotAckFixture(t, EngineNative, 3)
			ctx := context.Background()
			if err := f.outbox.IssueSnapshot(ctx, "peer", f.info); err != nil {
				t.Fatal(err)
			}
			bad := f.info
			switch field {
			case "version":
				bad.Version++
			case "domain":
				bad.Domain = strings.Repeat("x", len(bad.Domain))
			case "incarnation":
				bad.HomeIncarnation = strings.Repeat("x", len(bad.HomeIncarnation))
			case "epoch":
				bad.HomeEpoch = strings.Repeat("x", len(bad.HomeEpoch))
			case "sequence":
				bad.Sequence++
			case "digest":
				if bad.XXH3[0] == '0' {
					bad.XXH3 = "1" + bad.XXH3[1:]
				} else {
					bad.XXH3 = "0" + bad.XXH3[1:]
				}
			case "bytes":
				bad.Bytes++
			case "records":
				bad.Records++
			}
			if err := f.outbox.AckSnapshot(ctx, "peer", bad); err == nil {
				t.Fatalf("changed %s ACK accepted", field)
			}
			if err := f.outbox.IssueSnapshot(ctx, "peer", bad); err == nil {
				t.Fatalf("changed %s issue accepted", field)
			}
			assertMutationSnapshotPending(t, f.outbox, "peer", f.info, true)
			if cursor, _ := f.outbox.AckCursor(ctx, "peer"); cursor != 0 {
				t.Fatalf("bad receipt changed ACK=%d", cursor)
			}
			if err := f.outbox.AckSnapshot(ctx, "other-peer", f.info); !errors.Is(err, ErrMutationEventConflict) {
				t.Fatalf("unissued peer accepted: %v", err)
			}
		})
	}
	for _, foreign := range []string{"incarnation", "epoch", "missing"} {
		t.Run("source-"+foreign, func(t *testing.T) {
			f := newMutationSnapshotAckFixture(t, EngineNative, 2)
			ctx := context.Background()
			if err := f.outbox.IssueSnapshot(ctx, "peer", f.info); err != nil {
				t.Fatal(err)
			}
			if err := f.base.Update(ctx, func(tx Tx) error {
				if foreign == "missing" {
					return tx.Delete([]byte(homeSequenceBucket), []byte(f.config.Domain))
				}
				marker, _, err := readHomePosition(tx, f.config.Domain)
				if err != nil {
					return err
				}
				if foreign == "incarnation" {
					marker.HomeIncarnation = "other"
				} else {
					marker.HomeEpoch = "other"
				}
				data, err := json.Marshal(marker)
				if err != nil {
					return err
				}
				return tx.Put([]byte(homeSequenceBucket), []byte(f.config.Domain), data)
			}); err != nil {
				t.Fatal(err)
			}
			if err := f.outbox.AckSnapshot(ctx, "peer", f.info); !errors.Is(err, ErrHomeEpoch) {
				t.Fatalf("foreign source accepted ACK: %v", err)
			}
			if err := f.outbox.IssueSnapshot(ctx, "peer", f.info); !errors.Is(err, ErrHomeEpoch) {
				t.Fatalf("foreign source issued snapshot: %v", err)
			}
			if got, found, err := f.outbox.PendingSnapshot(ctx, "peer"); !errors.Is(err, ErrHomeEpoch) || found || got != (MutationSnapshotInfo{}) {
				t.Fatalf("foreign pending %+v %t %v", got, found, err)
			}
		})
	}
}

func TestMutationSnapshotOfferRejectsStalePendingAfterEventAck(t *testing.T) {
	for _, kind := range []string{EngineNative, EngineBolt} {
		t.Run(kind, func(t *testing.T) {
			f := newMutationSnapshotAckFixture(t, kind, 2)
			ctx := context.Background()
			if err := f.outbox.IssueSnapshot(ctx, "peer", f.info); err != nil {
				t.Fatal(err)
			}
			commit, err := f.home.Mutate(ctx, func(tx Tx) error { return tx.Put([]byte("snapshot-ack-business"), []byte("key"), []byte("newer")) })
			if err != nil {
				t.Fatal(err)
			}
			if err := f.outbox.Ack(ctx, "peer", commit.Event.Sequence, commit.Event.Hash); err != nil {
				t.Fatal(err)
			}
			if err := f.outbox.AckSnapshot(ctx, "peer", f.info); !errors.Is(err, ErrMutationEventOrder) {
				t.Fatalf("stale pending ACK accepted: %v", err)
			}
			var stream bytes.Buffer
			newInfo, err := CaptureMutationSnapshot(ctx, f.base, f.config, &stream, MutationSnapshotLimits{})
			if err != nil {
				t.Fatal(err)
			}
			if err := f.outbox.IssueSnapshot(ctx, "peer", newInfo); err != nil {
				t.Fatal(err)
			}
			if err := f.outbox.AckSnapshot(ctx, "peer", f.info); !errors.Is(err, ErrMutationEventConflict) {
				t.Fatalf("superseded receipt accepted: %v", err)
			}
			if err := f.outbox.AckSnapshot(ctx, "peer", newInfo); err != nil {
				t.Fatal(err)
			}
			if cursor, _ := f.outbox.AckCursor(ctx, "peer"); cursor != newInfo.Sequence {
				t.Fatalf("new ACK=%d", cursor)
			}
		})
	}
}

func TestMutationSnapshotOfferSyncFailureAndRetry(t *testing.T) {
	for _, kind := range []string{EngineNative, EngineBolt} {
		t.Run(kind, func(t *testing.T) {
			f := newMutationSnapshotAckFixture(t, kind, 2)
			ctx := context.Background()
			engine := &mutationSnapshotAckEngine{Engine: f.base}
			outbox, err := NewOutbox(engine, f.config.Domain)
			if err != nil {
				t.Fatal(err)
			}
			failure := errors.New("injected Sync failure")
			engine.setFailure(failure)
			for range 2 {
				if err := outbox.IssueSnapshot(ctx, "peer", f.info); !errors.Is(err, failure) {
					t.Fatalf("failed issuance advertised success: %v", err)
				}
				if got, pending, err := outbox.PendingSnapshot(ctx, "peer"); !errors.Is(err, failure) || pending || got != (MutationSnapshotInfo{}) {
					t.Fatalf("uncertain offer advertised %+v %t %v", got, pending, err)
				}
			}
			engine.setFailure(nil)
			assertMutationSnapshotPending(t, outbox, "peer", f.info, true)
			engine.setFailure(failure)
			for range 2 {
				if err := outbox.AckSnapshot(ctx, "peer", f.info); !errors.Is(err, failure) {
					t.Fatalf("failed ACK advertised success: %v", err)
				}
			}
			if engine.calls() != 7 {
				t.Fatalf("all retries must Sync: got %d want 7", engine.calls())
			}
			engine.setFailure(nil)
			if err := outbox.AckSnapshot(ctx, "peer", f.info); err != nil {
				t.Fatal(err)
			}
			if err := f.home.Close(); err != nil {
				t.Fatal(err)
			}
			if err := f.base.Close(); err != nil {
				t.Fatal(err)
			}
			base := openMutationReplicaInitEngine(t, kind, f.path)
			outbox, err = NewOutbox(base, f.config.Domain)
			if err != nil {
				t.Fatal(err)
			}
			if err := outbox.AckSnapshot(ctx, "peer", f.info); err != nil {
				t.Fatal(err)
			}
			assertMutationSnapshotPending(t, outbox, "peer", MutationSnapshotInfo{}, false)
		})
	}
}

func TestMutationSnapshotOfferAckAtomicRollback(t *testing.T) {
	f := newMutationSnapshotAckFixture(t, EngineNative, 2)
	ctx := context.Background()
	engine := &mutationSnapshotAckEngine{Engine: f.base}
	outbox, err := NewOutbox(engine, f.config.Domain)
	if err != nil {
		t.Fatal(err)
	}
	if err := outbox.IssueSnapshot(ctx, "peer", f.info); err != nil {
		t.Fatal(err)
	}
	failure := errors.New("reject whole transaction")
	engine.updateFailure = failure
	if err := outbox.AckSnapshot(ctx, "peer", f.info); !errors.Is(err, failure) {
		t.Fatalf("rollback error lost: %v", err)
	}
	if cursor, _ := outbox.AckCursor(ctx, "peer"); cursor != 0 {
		t.Fatalf("failed transaction advanced ACK=%d", cursor)
	}
	assertMutationSnapshotPending(t, outbox, "peer", f.info, true)
	engine.updateFailure = nil
	if err := outbox.AckSnapshot(ctx, "peer", f.info); err != nil {
		t.Fatal(err)
	}
}

func TestMutationSnapshotPendingCoversOfferCommittedDuringRead(t *testing.T) {
	f := newMutationSnapshotAckFixture(t, EngineNative, 2)
	ctx := context.Background()
	failure := errors.New("new offer has not passed Sync")
	engine := &mutationSnapshotAckReadEngine{mutationSnapshotAckEngine: &mutationSnapshotAckEngine{Engine: f.base}}
	outbox, err := NewOutbox(engine, f.config.Domain)
	if err != nil {
		t.Fatal(err)
	}
	// Deterministically commit an offer immediately before Pending's View.
	// A Sync performed before this hook would not cover the sampled RAM offer.
	engine.beforeView = func() error {
		engine.setFailure(failure)
		if err := outbox.IssueSnapshot(ctx, "peer", f.info); !errors.Is(err, failure) {
			return fmt.Errorf("injected Issue returned %v", err)
		}
		return nil
	}
	if got, found, err := outbox.PendingSnapshot(ctx, "peer"); !errors.Is(err, failure) || found || got != (MutationSnapshotInfo{}) {
		t.Fatalf("uncertain concurrent offer advertised: %+v %t %v", got, found, err)
	}
	engine.setFailure(nil)
	assertMutationSnapshotPending(t, outbox, "peer", f.info, true)
}

func TestMutationSnapshotOfferRejectsTrimmedSuffix(t *testing.T) {
	f := newMutationSnapshotAckFixture(t, EngineNative, 2)
	ctx := context.Background()
	if err := f.outbox.IssueSnapshot(ctx, "peer", f.info); err != nil {
		t.Fatal(err)
	}
	commit, err := f.home.Mutate(ctx, func(tx Tx) error { return tx.Put([]byte("snapshot-ack-business"), []byte("key"), []byte("newer")) })
	if err != nil {
		t.Fatal(err)
	}
	if err := f.outbox.Ack(ctx, "other-peer", commit.Event.Sequence, commit.Event.Hash); err != nil {
		t.Fatal(err)
	}
	// Simulate an explicit configuration that removed peer before pruning.
	if _, err := f.outbox.Prune(ctx, commit.Event.Sequence, []string{"other-peer"}, 4096); err != nil {
		t.Fatal(err)
	}
	if err := f.outbox.IssueSnapshot(ctx, "peer", f.info); !errors.Is(err, ErrMutationEventOrder) {
		t.Fatalf("issued snapshot without its suffix: %v", err)
	}
	if err := f.outbox.AckSnapshot(ctx, "peer", f.info); !errors.Is(err, ErrMutationEventOrder) {
		t.Fatalf("accepted pending snapshot without its suffix: %v", err)
	}
	if err := f.outbox.AckSnapshot(ctx, "other-peer", f.info); !errors.Is(err, ErrMutationEventConflict) {
		t.Fatalf("cursor>=S authorized an unissued receipt: %v", err)
	}
}

func TestMutationSnapshotOfferConcurrentDuplicateAck(t *testing.T) {
	for _, kind := range []string{EngineNative, EngineBolt} {
		t.Run(kind, func(t *testing.T) {
			f := newMutationSnapshotAckFixture(t, kind, 3)
			ctx := context.Background()
			if err := f.outbox.IssueSnapshot(ctx, "peer", f.info); err != nil {
				t.Fatal(err)
			}
			errors := make(chan error, 16)
			var wg sync.WaitGroup
			for range cap(errors) {
				wg.Add(1)
				go func() { defer wg.Done(); errors <- f.outbox.AckSnapshot(ctx, "peer", f.info) }()
			}
			wg.Wait()
			close(errors)
			for err := range errors {
				if err != nil {
					t.Fatal(err)
				}
			}
			assertMutationSnapshotPending(t, f.outbox, "peer", MutationSnapshotInfo{}, false)
			if cursor, _ := f.outbox.AckCursor(ctx, "peer"); cursor != f.info.Sequence {
				t.Fatalf("concurrent ACK=%d", cursor)
			}
		})
	}
}

func TestMutationSnapshotOfferExcludedFromReplicaImage(t *testing.T) {
	f := newMutationSnapshotAckFixture(t, EngineNative, 2)
	ctx := context.Background()
	if err := f.outbox.IssueSnapshot(ctx, "peer", f.info); err != nil {
		t.Fatal(err)
	}
	var stream bytes.Buffer
	info, err := CaptureMutationSnapshot(ctx, f.base, f.config, &stream, MutationSnapshotLimits{})
	if err != nil || info != f.info {
		t.Fatalf("offer changed canonical image: %+v %v", info, err)
	}
	options := Options{Path: filepath.Join(t.TempDir(), "replica"), Engine: EngineNative}
	if _, err := InstallMutationSnapshot(ctx, &stream, f.config, options, MutationSnapshotLimits{}); err != nil {
		t.Fatal(err)
	}
	base, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	if err := base.View(ctx, func(tx ReadTx) error {
		return tx.ForEach([]byte(mutationSnapshotOfferBucket), nil, func([]byte, []byte) error { return errors.New("source offer copied to replica") })
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.home.Mutate(ctx, func(tx Tx) error {
		return tx.Put([]byte(mutationSnapshotOfferBucket), []byte("key"), []byte("untrusted"))
	}); err == nil {
		t.Fatal("mutation changed offer control bucket")
	}
}

type mutationSnapshotAckFixture struct {
	base   Engine
	home   *HomeWriter
	config HomeConfig
	outbox *Outbox
	info   MutationSnapshotInfo
	path   string
}

func newMutationSnapshotAckFixture(t *testing.T, kind string, sequence int) mutationSnapshotAckFixture {
	t.Helper()
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "metadata")
	base := openMutationReplicaInitEngine(t, kind, path)
	config := HomeConfig{Domain: "namespace", HomeIncarnation: "home", HomeEpoch: "epoch"}
	home, err := NewHomeWriter(ctx, base, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = home.Close() })
	for i := range sequence {
		if _, err := home.Mutate(ctx, func(tx Tx) error {
			return tx.Put([]byte("snapshot-ack-business"), []byte("key"), []byte(fmt.Sprint(i)))
		}); err != nil {
			t.Fatal(err)
		}
	}
	var stream bytes.Buffer
	info, err := CaptureMutationSnapshot(ctx, base, config, &stream, MutationSnapshotLimits{})
	if err != nil {
		t.Fatal(err)
	}
	outbox, err := NewOutbox(base, config.Domain)
	if err != nil {
		t.Fatal(err)
	}
	return mutationSnapshotAckFixture{base: base, home: home, config: config, outbox: outbox, info: info, path: path}
}
func assertMutationSnapshotPending(t *testing.T, outbox *Outbox, peer string, want MutationSnapshotInfo, pending bool) {
	t.Helper()
	got, found, err := outbox.PendingSnapshot(context.Background(), peer)
	if err != nil || found != pending || got != want {
		t.Fatalf("PendingSnapshot=%+v %t %v, want %+v %t", got, found, err, want, pending)
	}
}

type mutationSnapshotAckEngine struct {
	Engine
	mu            sync.Mutex
	failure       error
	syncCalls     int
	updateFailure error
}

type mutationSnapshotAckReadEngine struct {
	*mutationSnapshotAckEngine
	once       sync.Once
	beforeView func() error
	viewErr    error
}

func (e *mutationSnapshotAckReadEngine) View(ctx context.Context, fn func(ReadTx) error) error {
	e.once.Do(func() { e.viewErr = e.beforeView() })
	if e.viewErr != nil {
		return e.viewErr
	}
	return e.Engine.View(ctx, fn)
}

func (e *mutationSnapshotAckEngine) Sync(ctx context.Context) error {
	e.mu.Lock()
	e.syncCalls++
	err := e.failure
	e.mu.Unlock()
	if err != nil {
		return err
	}
	return e.Engine.(Syncer).Sync(ctx)
}
func (e *mutationSnapshotAckEngine) setFailure(err error) {
	e.mu.Lock()
	e.failure = err
	e.mu.Unlock()
}
func (e *mutationSnapshotAckEngine) calls() int { e.mu.Lock(); defer e.mu.Unlock(); return e.syncCalls }
func (e *mutationSnapshotAckEngine) Update(ctx context.Context, fn func(Tx) error) error {
	return e.Engine.Update(ctx, func(tx Tx) error {
		if err := fn(tx); err != nil {
			return err
		}
		return e.updateFailure
	})
}
