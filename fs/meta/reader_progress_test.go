package meta

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
)

type metadataCommitGate struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	fail    error
}

func newMetadataCommitGate(t *testing.T) *metadataCommitGate {
	t.Helper()
	g := &metadataCommitGate{entered: make(chan struct{}), release: make(chan struct{})}
	t.Cleanup(g.unblock)
	return g
}

func (g *metadataCommitGate) unblock() { g.once.Do(func() { close(g.release) }) }

// Hiding AsyncUpdater exercises a native transaction that has performed its
// edits, but has not accepted/committed them yet. Failure must roll back both
// the native database and the authoritative Namespace image.
type pausedMetadataEngine struct {
	Engine
	gate        *metadataCommitGate
	otherUpdate chan struct{}
	first       sync.Once
}

func (e *pausedMetadataEngine) Update(ctx context.Context, mutate func(Tx) error) error {
	first := false
	e.first.Do(func() { first = true })
	if !first {
		select {
		case e.otherUpdate <- struct{}{}:
		default:
		}
	}
	return e.Engine.Update(ctx, func(tx Tx) error {
		if err := mutate(tx); err != nil {
			return err
		}
		if first {
			close(e.gate.entered)
			select {
			case <-e.gate.release:
				return e.gate.fail
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
}

// Only namespace calls use this wrapper. Tests fill the real engine queue
// directly so entered signals the hot operation reaching queue admission.
type observedMetadataQueue struct {
	*BoltEngine
	entered chan struct{}
}

func (e *observedMetadataQueue) UpdateAsync(ctx context.Context, mutate func(Tx) error) error {
	close(e.entered)
	return e.BoltEngine.UpdateAsync(ctx, mutate)
}

type readerProgressFixture struct {
	ns        *Namespace
	file      Entry
	unrelated Entry
	ref       chunk.Ref
	want      Entry
	change    func(context.Context) error
}

func readerProgressState(t *testing.T, engine Engine, operation string) readerProgressFixture {
	t.Helper()
	ctx := context.Background()
	ns, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	file := createHardlinkEntry(t, ns, 1, "file", KindFile)
	other := createHardlinkEntry(t, ns, 1, "unrelated", KindFile)
	a := chunk.Ref{Hash: chunk.Hash([]byte("old-first")), RawSize: 4096, StoredSize: 4096, Codec: "raw"}
	b := chunk.Ref{Hash: chunk.Hash([]byte("old-last")), RawSize: 4096, StoredSize: 4096, Codec: "raw"}
	c := chunk.Ref{Hash: chunk.Hash([]byte("new")), RawSize: 4096, StoredSize: 4096, Codec: "raw"}
	file.Size, file.ModTime, file.Chunks = 8192, time.Unix(1700000000, 0).UTC(), []chunk.Ref{a, b}
	if err := ns.Update(ctx, file); err != nil {
		t.Fatal(err)
	}
	if syncer, ok := engine.(Syncer); ok {
		if err := syncer.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	file, err = ns.Get(file.Inode)
	if err != nil {
		t.Fatal(err)
	}
	want := cloneEntry(file)
	f := readerProgressFixture{ns: ns, file: file, unrelated: other, ref: c}
	switch operation {
	case "attributes":
		mode, uid, stamp := uint32(0o640), uint32(123), file.ModTime.Add(time.Second)
		want.Mode, want.UID, want.ModTime = mode, uid, stamp
		f.change = func(ctx context.Context) error {
			_, err := ns.UpdateAttributes(ctx, file.Inode, AttributeUpdate{Mode: &mode, UID: &uid, ModTime: &stamp})
			return err
		}
	case "file-chunk":
		want.Size, want.ModTime = 12288, file.ModTime.Add(time.Second)
		want.Chunks = append(want.Chunks, c)
		f.change = func(ctx context.Context) error {
			_, err := ns.UpdateFileChunk(ctx, file.Inode, FileChunkUpdate{Size: want.Size, ModTime: want.ModTime, Count: 3, Index: 2, Ref: c})
			return err
		}
	case "modify":
		want.Mode, want.UID = 0o640, 123
		want.Size, want.ModTime = 12288, file.ModTime.Add(time.Second)
		want.Chunks[0] = c
		want.Chunks = append(want.Chunks, c)
		f.change = func(ctx context.Context) error {
			_, err := ns.Modify(ctx, file.Inode, func(e *Entry) error {
				e.Mode, e.UID, e.Size, e.ModTime = want.Mode, want.UID, want.Size, want.ModTime
				e.Parent, e.Name, e.Nlink = other.Inode, "stale-name", 99
				e.Chunks[0] = c
				e.Chunks = append(e.Chunks, c)
				return nil
			})
			return err
		}
	case "replace-chunk":
		want.Chunks[0] = c
		f.change = func(ctx context.Context) error {
			replaced, err := ns.ReplaceChunk(ctx, file.Inode, 0, a, c)
			if err == nil && !replaced {
				return errors.New("current reference was not replaced")
			}
			return err
		}
	default:
		t.Fatal("unknown operation", operation)
	}
	f.want = want
	return f
}

// These readers must finish while the persistence gate stays closed. Comparing
// both the changed inode and an unrelated inode also checks atomic visibility.
func assertMetadataReadersProgress(t *testing.T, f readerProgressFixture) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		for _, want := range []Entry{f.file, f.unrelated} {
			got, err := f.ns.Get(want.Inode)
			if err != nil || !reflect.DeepEqual(got, want) {
				done <- fmt.Errorf("Get during unaccepted update: got=%+v want=%+v err=%v", got, want, err)
				return
			}
			attr, err := f.ns.LookupAttr(want.Parent, want.Name)
			wantAttr := want
			wantAttr.Chunks = nil
			if err != nil || !reflect.DeepEqual(attr, wantAttr) {
				done <- fmt.Errorf("LookupAttr during unaccepted update: got=%+v want=%+v err=%v", attr, wantAttr, err)
				return
			}
			attr, ref, err := f.ns.GetChunk(want.Inode, 0)
			var wantRef chunk.Ref
			if len(want.Chunks) != 0 {
				wantRef = want.Chunks[0]
			}
			if err != nil || !reflect.DeepEqual(attr, wantAttr) || ref != wantRef {
				done <- fmt.Errorf("GetChunk during unaccepted update: attr=%+v ref=%+v err=%v", attr, ref, err)
				return
			}
		}
		done <- nil
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RAM readers blocked behind metadata persistence")
	}
}

func assertMetadataEntry(t *testing.T, ns *Namespace, want Entry) {
	t.Helper()
	got, err := ns.Get(want.Inode)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("inode state: got=%+v want=%+v err=%v", got, want, err)
	}
}

func TestMetadataReadersProgressDuringNativeCommit(t *testing.T) {
	for _, kind := range []string{EngineBolt, EnginePebble} {
		for _, operation := range []string{"attributes", "file-chunk", "replace-chunk", "modify"} {
			for _, outcome := range []string{"commit", "rollback", "cancel"} {
				t.Run(kind+"/"+operation+"/"+outcome, func(t *testing.T) {
					options := hardlinkMetadataOptions(t, kind)
					options.SyncPolicy = SyncNever
					engine, err := Open(options)
					if err != nil {
						t.Fatal(err)
					}
					defer func() {
						if engine != nil {
							_ = engine.Close()
						}
					}()
					f := readerProgressState(t, engine, operation)
					gate := newMetadataCommitGate(t)
					defer gate.unblock() // Release before deferred database close on failure.
					injected := errors.New("native commit rejected")
					if outcome == "rollback" {
						gate.fail = injected
					}
					f.ns.store.Engine = &pausedMetadataEngine{Engine: engine, gate: gate}
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					finished := make(chan error, 1)
					go func() { finished <- f.change(ctx) }()
					<-gate.entered
					assertMetadataReadersProgress(t, f)
					if outcome == "cancel" {
						cancel()
					} else {
						gate.unblock()
					}
					err = <-finished
					gate.unblock()
					want := f.want
					if outcome != "commit" {
						want = f.file
						if outcome == "cancel" {
							injected = context.Canceled
						}
						if !errors.Is(err, injected) {
							t.Fatalf("rejected update: %v", err)
						}
					} else if err != nil {
						t.Fatal(err)
					}
					if outcome == "commit" && (operation == "attributes" || operation == "file-chunk") {
						want = committedMetadataCTime(t, f.ns, want)
					}
					assertMetadataEntry(t, f.ns, want)
					if err := engine.(Syncer).Sync(context.Background()); err != nil {
						t.Fatal(err)
					}
					if err := engine.Close(); err != nil {
						t.Fatal(err)
					}
					engine, err = Open(options)
					if err != nil {
						t.Fatal(err)
					}
					reopened, err := OpenNamespace(context.Background(), engine)
					if err != nil {
						t.Fatal(err)
					}
					assertMetadataEntry(t, reopened, want)
				})
			}
		}
	}
}

func TestMetadataReadersProgressWithFullBoltQueue(t *testing.T) {
	for _, operation := range []string{"attributes", "file-chunk", "replace-chunk", "modify"} {
		for _, outcome := range []string{"commit", "cancel"} {
			t.Run(operation+"/"+outcome, func(t *testing.T) {
				engine := directoryEngine(t, "bolt").(*BoltEngine)
				f := readerProgressState(t, engine, operation)
				gate := newMetadataCommitGate(t)
				if err := engine.UpdateAsync(context.Background(), func(Tx) error {
					close(gate.entered)
					<-gate.release
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				<-gate.entered
				for range cap(engine.updates) {
					if err := engine.UpdateAsync(context.Background(), func(Tx) error { return nil }); err != nil {
						t.Fatal(err)
					}
				}
				observed := &observedMetadataQueue{BoltEngine: engine, entered: make(chan struct{})}
				f.ns.store.Engine = observed
				finished := make(chan error, 1)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				go func() { finished <- f.change(ctx) }()
				<-observed.entered
				assertMetadataReadersProgress(t, f)
				want := f.want
				if outcome == "cancel" {
					cancel()
					if err := <-finished; !errors.Is(err, context.Canceled) {
						t.Fatalf("queue admission cancellation: %v", err)
					}
					want = f.file
					gate.unblock()
				} else {
					gate.unblock()
					if err := <-finished; err != nil {
						t.Fatal(err)
					}
				}
				if outcome == "commit" && (operation == "attributes" || operation == "file-chunk") {
					want = committedMetadataCTime(t, f.ns, want)
				}
				assertMetadataEntry(t, f.ns, want)
				if err := engine.Barrier(context.Background()); err != nil {
					t.Fatal(err)
				}
				reloaded, err := OpenNamespace(context.Background(), engine)
				if err != nil {
					t.Fatal(err)
				}
				assertMetadataEntry(t, reloaded, want)
			})
		}
	}
}

func TestClearChunksWaitsForPreparedMetadataMutation(t *testing.T) {
	for _, kind := range []string{EngineBolt, EnginePebble} {
		for _, operation := range []string{"attributes", "file-chunk", "replace-chunk", "modify"} {
			t.Run(kind+"/"+operation, func(t *testing.T) {
				engine, _ := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
				f := readerProgressState(t, engine, operation)
				gate := newMetadataCommitGate(t)
				guard := &pausedMetadataEngine{Engine: engine, gate: gate, otherUpdate: make(chan struct{}, 1)}
				f.ns.store.Engine = guard
				finished := make(chan error, 1)
				go func() { finished <- f.change(context.Background()) }()
				<-gate.entered
				punched := make(chan error, 1)
				go func() {
					_, err := f.ns.ClearChunks(context.Background(), f.file.Inode, 0, 3)
					punched <- err
				}()
				select {
				case <-guard.otherUpdate:
					t.Fatal("ClearChunks bypassed the prepared mutation gate")
				case <-time.After(20 * time.Millisecond):
				}
				assertMetadataReadersProgress(t, f)
				gate.unblock()
				if err := <-finished; err != nil {
					t.Fatal(err)
				}
				if err := <-punched; err != nil {
					t.Fatal(err)
				}
				got, err := f.ns.Get(f.file.Inode)
				if err != nil || len(got.Chunks) != 0 || got.Size != f.want.Size || got.Mode != f.want.Mode || got.UID != f.want.UID {
					t.Fatalf("punch lost the preceding mutation or retained references: %+v %v", got, err)
				}
				if replaced, err := f.ns.ReplaceChunk(context.Background(), f.file.Inode, 0, f.file.Chunks[0], f.ref); err != nil || replaced {
					t.Fatalf("stale CAS resurrected a punched reference: %v %v", replaced, err)
				}
				if err := engine.(Syncer).Sync(context.Background()); err != nil {
					t.Fatal(err)
				}
				reloaded, err := OpenNamespace(context.Background(), engine)
				if err != nil {
					t.Fatal(err)
				}
				assertMetadataEntry(t, reloaded, got)
			})
		}
	}
}

func TestConcurrentChunkReplacementHasOneWinner(t *testing.T) {
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			engine, _ := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
			f := readerProgressState(t, engine, "replace-chunk")
			other := f.ref
			other.Hash = chunk.Hash([]byte("competing replacement"))
			for range 16 {
				if _, err := f.ns.UpdateFileChunk(context.Background(), f.file.Inode, FileChunkUpdate{
					Size: f.file.Size, ModTime: f.file.ModTime, Count: 2, Index: 0, Ref: f.file.Chunks[0],
				}); err != nil {
					t.Fatal(err)
				}
				type result struct {
					won bool
					ref chunk.Ref
					err error
				}
				results := make(chan result, 2)
				start := make(chan struct{})
				for _, ref := range []chunk.Ref{f.ref, other} {
					go func() {
						<-start
						won, err := f.ns.ReplaceChunk(context.Background(), f.file.Inode, 0, f.file.Chunks[0], ref)
						results <- result{won: won, ref: ref, err: err}
					}()
				}
				close(start)
				var winner chunk.Ref
				wins := 0
				for range 2 {
					outcome := <-results
					if outcome.err != nil {
						t.Fatal(outcome.err)
					}
					if outcome.won {
						wins++
						winner = outcome.ref
					}
				}
				_, actual, err := f.ns.GetChunk(f.file.Inode, 0)
				if err != nil || wins != 1 || actual != winner {
					t.Fatalf("CAS wins=%d ref=%+v winner=%+v err=%v", wins, actual, winner, err)
				}
			}
		})
	}
}

func TestModifyCallbackCannotExposePartialOrRejectedEntry(t *testing.T) {
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			engine, _ := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
			f := readerProgressState(t, engine, "modify")
			gate := newMetadataCommitGate(t)
			injected := errors.New("callback rejected")
			finished := make(chan error, 1)
			go func() {
				_, err := f.ns.Modify(context.Background(), f.file.Inode, func(e *Entry) error {
					e.Mode, e.Size = f.want.Mode, f.want.Size
					e.Chunks[0] = f.ref
					close(gate.entered)
					<-gate.release
					return injected
				})
				finished <- err
			}()
			<-gate.entered
			assertMetadataReadersProgress(t, f)
			gate.unblock()
			if err := <-finished; !errors.Is(err, injected) {
				t.Fatalf("callback failure: %v", err)
			}
			assertMetadataEntry(t, f.ns, f.file)
			if err := engine.(Syncer).Sync(context.Background()); err != nil {
				t.Fatal(err)
			}
			reloaded, err := OpenNamespace(context.Background(), engine)
			if err != nil {
				t.Fatal(err)
			}
			assertMetadataEntry(t, reloaded, f.file)
		})
	}
}

func TestPreparedModifySerializesFollowingWriters(t *testing.T) {
	for _, kind := range []string{EngineBolt, EnginePebble} {
		for _, next := range []string{"attributes", "file-chunk", "replace-chunk"} {
			t.Run(kind+"/"+next, func(t *testing.T) {
				engine, _ := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
				f := readerProgressState(t, engine, "modify")
				gate := newMetadataCommitGate(t)
				guard := &pausedMetadataEngine{Engine: engine, gate: gate, otherUpdate: make(chan struct{}, 1)}
				f.ns.store.Engine = guard
				finished := make(chan error, 1)
				go func() { finished <- f.change(context.Background()) }()
				<-gate.entered
				second := make(chan error, 1)
				want := cloneEntry(f.want)
				switch next {
				case "attributes":
					gid := uint32(456)
					want.GID = gid
					go func() {
						_, err := f.ns.UpdateAttributes(context.Background(), f.file.Inode, AttributeUpdate{GID: &gid})
						second <- err
					}()
				case "file-chunk":
					ref := chunk.Ref{Hash: chunk.Hash([]byte("following write")), RawSize: 4096, StoredSize: 4096, Codec: "raw"}
					want.Chunks[1] = ref
					go func() {
						_, err := f.ns.UpdateFileChunk(context.Background(), f.file.Inode, FileChunkUpdate{Size: want.Size, ModTime: want.ModTime, Count: 3, Index: 1, Ref: ref})
						second <- err
					}()
				case "replace-chunk":
					go func() {
						won, err := f.ns.ReplaceChunk(context.Background(), f.file.Inode, 0, f.file.Chunks[0], f.file.Chunks[1])
						if err == nil && won {
							err = errors.New("stale CAS overwrote the preceding Modify")
						}
						second <- err
					}()
				}
				select {
				case <-guard.otherUpdate:
					t.Fatal("following writer bypassed the prepared Modify gate")
				case err := <-second:
					t.Fatalf("following writer finished before Modify: %v", err)
				case <-time.After(20 * time.Millisecond):
				}
				assertMetadataReadersProgress(t, f)
				gate.unblock()
				if err := <-finished; err != nil {
					t.Fatal(err)
				}
				if err := <-second; err != nil {
					t.Fatal(err)
				}
				if next == "attributes" || next == "file-chunk" {
					want = committedMetadataCTime(t, f.ns, want)
				}
				assertMetadataEntry(t, f.ns, want)
				if err := engine.(Syncer).Sync(context.Background()); err != nil {
					t.Fatal(err)
				}
				reloaded, err := OpenNamespace(context.Background(), engine)
				if err != nil {
					t.Fatal(err)
				}
				assertMetadataEntry(t, reloaded, want)
			})
		}
	}
}

// Data writes and nonempty attribute requests now set ctime at admission.
// Capture that exact accepted value for the subsequent native reopen check;
// pre-admission and rollback comparisons above still compare every timestamp.
func committedMetadataCTime(t *testing.T, ns *Namespace, want Entry) Entry {
	t.Helper()
	got, err := ns.Get(want.Inode)
	if err != nil || !got.ChangeTime.After(want.ChangeTime) || got.ChangeTime.After(time.Now()) {
		t.Fatalf("accepted mutation did not advance ctime: old=%s got=%s err=%v", want.ChangeTime, got.ChangeTime, err)
	}
	want.ChangeTime = got.ChangeTime
	return want
}
