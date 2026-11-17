package meta

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"
)

func TestHomeWriterPersistsUnusedIdentityAcrossNativeReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "metadata")
	config := HomeConfig{Domain: "namespace", HomeIncarnation: "home-a", HomeEpoch: "epoch-a"}
	open := func() Engine {
		t.Helper()
		engine, err := Open(Options{Path: path, Engine: EngineNative, SyncPolicy: SyncNever})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = engine.Close() })
		return engine
	}
	engine := open()
	home, err := NewHomeWriter(ctx, engine, config)
	if err != nil {
		t.Fatal(err)
	}
	if got := home.Sequence(); got != 0 {
		t.Fatalf("unused Home sequence = %d, want 0", got)
	}
	if err := home.Close(); err != nil {
		t.Fatal(err)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}
	engine = open()
	for _, foreign := range []HomeConfig{
		{Domain: config.Domain, HomeIncarnation: "home-b", HomeEpoch: config.HomeEpoch},
		{Domain: config.Domain, HomeIncarnation: config.HomeIncarnation, HomeEpoch: "epoch-b"},
	} {
		unexpected, err := NewHomeWriter(ctx, engine, foreign)
		if unexpected != nil {
			_ = unexpected.Close()
		}
		if !errors.Is(err, ErrHomeEpoch) {
			t.Fatalf("unused Home accepted foreign identity %+v: %v", foreign, err)
		}
	}
	recovered, err := NewHomeWriter(ctx, engine, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = recovered.Close() })
	if got := recovered.Sequence(); got != 0 {
		t.Fatalf("recovered unused Home sequence = %d, want 0", got)
	}
	outbox, err := NewOutbox(engine, config.Domain)
	if err != nil {
		t.Fatal(err)
	}
	if events, err := outbox.Read(ctx, 0, 10); err != nil || len(events) != 0 {
		t.Fatalf("initializing Home created mutation events: %+v, %v", events, err)
	}
}

func TestHomeWriterOwnershipSurvivesRepeatedScopeWrappers(t *testing.T) {
	for _, namespaceID := range []string{"", "a"} {
		t.Run("scope="+namespaceID, func(t *testing.T) {
			ctx := context.Background()
			base := newEventualEdgeEngine(t)
			first, err := Scope(base, namespaceID)
			if err != nil {
				t.Fatal(err)
			}
			second, err := Scope(base, namespaceID)
			if err != nil {
				t.Fatal(err)
			}
			if namespaceID == "" {
				first = base
			}
			config := HomeConfig{Domain: "namespace", HomeIncarnation: "home", HomeEpoch: "epoch"}
			home, err := NewHomeWriter(ctx, first, config)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = home.Close() })
			duplicate, err := NewHomeWriter(ctx, second, config)
			if duplicate != nil {
				_ = duplicate.Close()
			}
			if !errors.Is(err, ErrHomeOwner) {
				t.Fatalf("second wrapper bypassed Home ownership: %v", err)
			}
			independent, err := Scope(base, "ab")
			if err != nil {
				t.Fatal(err)
			}
			other, err := NewHomeWriter(ctx, independent, config)
			if err != nil {
				t.Fatalf("different scope could not own its Home: %v", err)
			}
			t.Cleanup(func() { _ = other.Close() })
			for _, owner := range []*HomeWriter{home, other} {
				commit, err := owner.Mutate(ctx, func(tx Tx) error {
					return tx.Put([]byte("entries"), []byte("inode"), []byte("value"))
				})
				if err != nil || commit.Event.Sequence != 1 {
					t.Fatalf("independent Home commit = %+v, %v", commit, err)
				}
			}
		})
	}
}

func TestHomeWriterRejectsChangedPositionBeforeCallback(t *testing.T) {
	for _, change := range []string{"sequence", "epoch", "incarnation", "missing"} {
		t.Run(change, func(t *testing.T) {
			ctx := context.Background()
			engine := newEventualEdgeEngine(t)
			config := HomeConfig{Domain: "namespace", HomeIncarnation: "home", HomeEpoch: "epoch"}
			home, err := NewHomeWriter(ctx, engine, config)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = home.Close() })
			position := homeSequence{Version: MutationEventVersion, HomeIncarnation: config.HomeIncarnation, HomeEpoch: config.HomeEpoch}
			wantErr := ErrHomeEpoch
			switch change {
			case "sequence":
				position.Sequence = 1
				wantErr = ErrHomeOwner
			case "epoch":
				position.HomeEpoch = "foreign-epoch"
			case "incarnation":
				position.HomeIncarnation = "foreign-home"
			}
			encoded, err := json.Marshal(position)
			if err != nil {
				t.Fatal(err)
			}
			if err := engine.MemoryEngine.Update(ctx, func(tx Tx) error {
				if change == "missing" {
					return tx.Delete([]byte(homeSequenceBucket), []byte(config.Domain))
				}
				return tx.Put([]byte(homeSequenceBucket), []byte(config.Domain), encoded)
			}); err != nil {
				t.Fatal(err)
			}
			called := false
			commit, err := home.Mutate(ctx, func(tx Tx) error {
				called = true
				return tx.Put([]byte("entries"), []byte("inode"), []byte("bad"))
			})
			if !errors.Is(err, wantErr) || called || commit.LocalApplied || commit.Event.Sequence != 0 {
				t.Fatalf("changed position ran mutation: called=%v commit=%+v err=%v", called, commit, err)
			}
			if got := home.Sequence(); got != 0 {
				t.Fatalf("rejected Home sequence = %d, want 0", got)
			}
			eventualEdgeAssertValue(t, engine, "inode", "", ErrNotFound)
			outbox, err := NewOutbox(engine, config.Domain)
			if err != nil {
				t.Fatal(err)
			}
			if events, err := outbox.Read(ctx, 0, 10); err != nil || len(events) != 0 {
				t.Fatalf("rejected Home published an event: %+v, %v", events, err)
			}
		})
	}
}

func TestHomeWriterSyncFailurePreservesCommitAndStopsMutations(t *testing.T) {
	ctx := context.Background()
	engine := newEventualEdgeEngine(t)
	config := HomeConfig{Domain: "namespace", HomeIncarnation: "home", HomeEpoch: "epoch"}
	home, err := NewHomeWriter(ctx, engine, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = home.Close() })
	syncFailure := errors.New("test Home durability failure")
	engine.setSyncError(syncFailure)
	commit, err := home.Mutate(ctx, func(tx Tx) error {
		return tx.Put([]byte("entries"), []byte("inode"), []byte("first"))
	})
	if !errors.Is(err, syncFailure) || !errors.Is(err, ErrHomeUnavailable) || !commit.LocalApplied || commit.LocalDurable || commit.Event.Sequence != 1 {
		t.Fatalf("uncertain Home commit = %+v, %v", commit, err)
	}
	if err := commit.Event.Validate(); err != nil {
		t.Fatalf("uncertain commit lost its replay identity: %v", err)
	}
	engine.setSyncError(nil)
	called := false
	rejected, err := home.Mutate(ctx, func(tx Tx) error {
		called = true
		return tx.Put([]byte("entries"), []byte("inode"), []byte("second"))
	})
	if !errors.Is(err, ErrHomeUnavailable) || !errors.Is(err, syncFailure) || called || rejected.LocalApplied {
		t.Fatalf("failed Home admitted another mutation: called=%v commit=%+v err=%v", called, rejected, err)
	}
	eventualEdgeAssertValue(t, engine, "inode", "first", nil)
	outbox, err := NewOutbox(engine, config.Domain)
	if err != nil {
		t.Fatal(err)
	}
	if events, err := outbox.Read(ctx, 0, 10); err != nil || !reflect.DeepEqual(events, []MutationEvent{commit.Event}) {
		t.Fatalf("uncertain commit's outbox = %+v, %v", events, err)
	}
	if got := home.Sequence(); got != 1 {
		t.Fatalf("uncertain Home sequence = %d, want 1", got)
	}
	if syncs, writes := engine.counts(); syncs != 2 || writes != 1 {
		t.Fatalf("stopped Home performed extra work: Sync=%d metadata writes=%d", syncs, writes)
	}
	if err := home.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := NewHomeWriter(ctx, engine, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = recovered.Close() })
	if got := recovered.Sequence(); got != 1 {
		t.Fatalf("recovered Home lost uncertain commit: sequence=%d", got)
	}
	next, err := recovered.Mutate(ctx, func(tx Tx) error {
		return tx.Put([]byte("entries"), []byte("inode"), []byte("after-recovery"))
	})
	if err != nil || !next.LocalDurable || next.Event.Sequence != 2 {
		t.Fatalf("recovered Home commit = %+v, %v", next, err)
	}
}

func TestMutationEventConcurrentDuplicateApply(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	engine := newEventualEdgeEngine(t)
	event := eventualEdgeEvent(t, "namespace", "epoch", 1, "first")
	arrivals := make(chan struct{}, 2)
	release := make(chan struct{})
	engine.updateArrivals, engine.updateRelease = arrivals, release
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() { results <- ApplyMutationEvent(ctx, engine, event) }()
	}
	for i := 0; i < 2; i++ {
		select {
		case <-arrivals:
		case <-ctx.Done():
			t.Fatal("duplicate Apply calls did not both reach transaction admission")
		}
	}
	releaseOnce.Do(func() { close(release) })
	for i := 0; i < 2; i++ {
		select {
		case err := <-results:
			if err != nil {
				t.Fatalf("concurrent duplicate Apply: %v", err)
			}
		case <-ctx.Done():
			t.Fatal("duplicate Apply did not complete")
		}
	}
	engine.updateArrivals, engine.updateRelease = nil, nil
	next := eventualEdgeEvent(t, "namespace", "epoch", 2, "second")
	if err := ApplyMutationEvent(ctx, engine, next); err != nil {
		t.Fatal(err)
	}
	if err := ApplyMutationEvent(ctx, engine, event); err != nil {
		t.Fatalf("older identical event retry: %v", err)
	}
	eventualEdgeAssertValue(t, engine, "inode", "second", nil)
	if sequence, err := ReadMutationSequence(ctx, engine, event.Domain); err != nil || sequence != 2 {
		t.Fatalf("replica sequence = %d, %v", sequence, err)
	}
	if syncs, writes := engine.counts(); syncs != 4 || writes != 2 {
		t.Fatalf("duplicate Apply work: Sync=%d metadata writes=%d", syncs, writes)
	}
}

func TestMutationEventRetryRepeatsFailedDurabilityBarrier(t *testing.T) {
	ctx := context.Background()
	engine := newEventualEdgeEngine(t)
	event := eventualEdgeEvent(t, "namespace", "epoch", 1, "value")
	syncFailure := errors.New("test replica durability failure")
	engine.setSyncError(syncFailure)
	if err := ApplyMutationEvent(ctx, engine, event); !errors.Is(err, syncFailure) {
		t.Fatalf("first Apply did not report failed Sync: %v", err)
	}
	if err := ApplyMutationEvent(ctx, engine, event); !errors.Is(err, syncFailure) {
		t.Fatalf("duplicate Apply acknowledged failed Sync: %v", err)
	}
	engine.setSyncError(nil)
	if err := ApplyMutationEvent(ctx, engine, event); err != nil {
		t.Fatalf("Apply retry after barrier recovery: %v", err)
	}
	if syncs, writes := engine.counts(); syncs != 3 || writes != 1 {
		t.Fatalf("Apply retry must repeat Sync without replaying edits: Sync=%d metadata writes=%d", syncs, writes)
	}
	eventualEdgeAssertValue(t, engine, "inode", "value", nil)
}

func TestMutationEventOutboxAndAckIsolateDomains(t *testing.T) {
	ctx := context.Background()
	engine := NewMemoryEngine()
	t.Cleanup(func() { _ = engine.Close() })
	domains := []string{"team", "team-one"}
	boxes := make([]*Outbox, len(domains))
	events := make([][]MutationEvent, len(domains))
	for i, domain := range domains {
		var err error
		boxes[i], err = NewOutbox(engine, domain)
		if err != nil {
			t.Fatal(err)
		}
		for sequence := uint64(1); sequence <= 2; sequence++ {
			event := eventualEdgeEvent(t, domain, "epoch", sequence, domain)
			if err := boxes[i].Enqueue(ctx, event); err != nil {
				t.Fatalf("enqueue %s/%d: %v", domain, sequence, err)
			}
			events[i] = append(events[i], event)
		}
	}
	for i, box := range boxes {
		if got, err := box.Read(ctx, 0, 10); err != nil || !reflect.DeepEqual(got, events[i]) {
			t.Fatalf("domain %q outbox = %+v, %v", domains[i], got, err)
		}
		if got, err := box.Read(ctx, 1, 10); err != nil || !reflect.DeepEqual(got, events[i][1:]) {
			t.Fatalf("domain %q next page = %+v, %v", domains[i], got, err)
		}
	}
	if err := boxes[0].Ack(ctx, "replica", 2, events[0][1].Hash); err != nil {
		t.Fatal(err)
	}
	if cursor, err := boxes[1].AckCursor(ctx, "replica"); err != nil || cursor != 0 {
		t.Fatalf("first domain advanced second domain's ACK: %d, %v", cursor, err)
	}
	if err := boxes[1].Ack(ctx, "replica", 1, events[1][0].Hash); err != nil {
		t.Fatal(err)
	}
	for i, want := range []uint64{2, 1} {
		if cursor, err := boxes[i].AckCursor(ctx, "replica"); err != nil || cursor != want {
			t.Fatalf("domain %q ACK = %d, want %d: %v", domains[i], cursor, want, err)
		}
		if cursor, err := boxes[i].AckCursor(ctx, "another-replica"); err != nil || cursor != 0 {
			t.Fatalf("domain %q changed another replica's ACK: %d, %v", domains[i], cursor, err)
		}
		if got, err := boxes[i].Read(ctx, 0, 10); err != nil || !reflect.DeepEqual(got, events[i]) {
			t.Fatalf("domain %q lost events after ACK: %+v, %v", domains[i], got, err)
		}
	}
}

func TestMutationEventRejectsForeignHomeWithIdenticalPayload(t *testing.T) {
	ctx := context.Background()
	engine := newEventualEdgeEngine(t)
	event := eventualEdgeEvent(t, "namespace", "epoch-a", 1, "value")
	if err := ApplyMutationEvent(ctx, engine, event); err != nil {
		t.Fatal(err)
	}
	for _, identity := range [][2]string{{"home", "epoch-b"}, {"foreign-home", "epoch-a"}} {
		for _, sequence := range []uint64{1, 2} {
			foreign, err := NewHomeMutationEvent(event.Domain, identity[0], identity[1], sequence, event.Payload)
			if err != nil {
				t.Fatal(err)
			}
			if foreign.Hash != event.Hash {
				t.Fatal("foreign event must retain the exact payload digest")
			}
			if err := ApplyMutationEvent(ctx, engine, foreign); !errors.Is(err, ErrHomeEpoch) {
				t.Fatalf("foreign Home identity %v sequence %d accepted: %v", identity, sequence, err)
			}
		}
	}
	if sequence, err := ReadMutationSequence(ctx, engine, event.Domain); err != nil || sequence != 1 {
		t.Fatalf("foreign Home advanced replica: sequence=%d, %v", sequence, err)
	}
	if syncs, writes := engine.counts(); syncs != 1 || writes != 1 {
		t.Fatalf("foreign Home performed work: Sync=%d metadata writes=%d", syncs, writes)
	}
	eventualEdgeAssertValue(t, engine, "inode", "value", nil)
}

func eventualEdgeEvent(t *testing.T, domain, epoch string, sequence uint64, value string) MutationEvent {
	t.Helper()
	base := NewMemoryEngine()
	defer base.Close()
	payload, err := PrepareReplication(context.Background(), base, func(tx Tx) error {
		return tx.Put([]byte("entries"), []byte("inode"), []byte(value))
	})
	if err != nil {
		t.Fatal(err)
	}
	event, err := NewHomeMutationEvent(domain, "home", epoch, sequence, payload)
	if err != nil {
		t.Fatal(err)
	}
	return event
}

func eventualEdgeAssertValue(t *testing.T, engine Engine, key, want string, wantErr error) {
	t.Helper()
	if err := engine.View(context.Background(), func(tx ReadTx) error {
		value, err := tx.Get([]byte("entries"), []byte(key))
		if !errors.Is(err, wantErr) || string(value) != want {
			t.Fatalf("metadata %q = %q, %v; want %q, %v", key, value, err, want, wantErr)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// The test engine exposes an injectable durability barrier and transaction
// admission gate. Metadata remains in memory so failures can be inspected
// without manufacturing an actual device error.
type eventualEdgeEngine struct {
	*MemoryEngine
	mu             sync.Mutex
	syncError      error
	syncCalls      int
	metadataWrites int
	updateArrivals chan<- struct{}
	updateRelease  <-chan struct{}
}

func newEventualEdgeEngine(t *testing.T) *eventualEdgeEngine {
	t.Helper()
	engine := &eventualEdgeEngine{MemoryEngine: NewMemoryEngine()}
	t.Cleanup(func() { _ = engine.Close() })
	return engine
}

func (e *eventualEdgeEngine) Update(ctx context.Context, fn func(Tx) error) error {
	if e.updateArrivals != nil {
		select {
		case e.updateArrivals <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-e.updateRelease:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return e.MemoryEngine.Update(ctx, func(tx Tx) error { return fn(eventualEdgeTx{Tx: tx, engine: e}) })
}

func (e *eventualEdgeEngine) Sync(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.syncCalls++
	return e.syncError
}

func (e *eventualEdgeEngine) setSyncError(err error) {
	e.mu.Lock()
	e.syncError = err
	e.mu.Unlock()
}

func (e *eventualEdgeEngine) counts() (int, int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.syncCalls, e.metadataWrites
}

type eventualEdgeTx struct {
	Tx
	engine *eventualEdgeEngine
}

func (tx eventualEdgeTx) Put(bucket, key, value []byte) error {
	if string(bucket) == "entries" {
		tx.engine.mu.Lock()
		tx.engine.metadataWrites++
		tx.engine.mu.Unlock()
	}
	return tx.Tx.Put(bucket, key, value)
}
