package files

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/meta"
)

// The cleanup worker retains the exact prepared token and its permit until
// this wrapper has finished the original durable manager's ReleaseBatch.
type createPanicCleanupLeases struct {
	*writerlease.Manager
	mu      sync.Mutex
	planned writerlease.Record
	calls   chan []writerlease.Record
	resume  chan struct{}
}

func (l *createPanicCleanupLeases) PrepareAcquire(ctx context.Context, req writerlease.Request) (*writerlease.PreparedAcquire, error) {
	p, err := l.Manager.PrepareAcquire(ctx, req)
	if p != nil {
		l.mu.Lock()
		l.planned = p.Record()
		l.mu.Unlock()
	}
	return p, err
}

func (l *createPanicCleanupLeases) ReleaseBatch(ctx context.Context, records []writerlease.Record) error {
	l.calls <- append([]writerlease.Record(nil), records...)
	select {
	case <-l.resume:
	case <-ctx.Done():
		return ctx.Err()
	}
	return l.Manager.ReleaseBatch(ctx, records)
}

// Embedding only WriterLeases intentionally hides the manager's batch cleanup
// capability, retaining the preexisting asynchronous scalar Release path.
type createPanicUnbatchedLeases struct {
	WriterLeases
	tracked *createPanicCleanupLeases
}

func (l *createPanicUnbatchedLeases) PrepareAcquire(ctx context.Context, req writerlease.Request) (*writerlease.PreparedAcquire, error) {
	return l.tracked.PrepareAcquire(ctx, req)
}

func (l *createPanicUnbatchedLeases) Release(ctx context.Context, id string, epoch uint64) error {
	l.tracked.mu.Lock()
	planned := l.tracked.planned
	l.tracked.mu.Unlock()
	if id != planned.ID || epoch != planned.Epoch {
		return errors.New("scalar panic cleanup changed the prepared token")
	}
	l.tracked.calls <- []writerlease.Record{planned}
	return l.tracked.Manager.Release(ctx, id, epoch)
}

func TestCreateDataWithLeasePanicReturnsCleanupOwnership(t *testing.T) {
	for _, stage := range []string{"before_callback", "after_prepare", "after_committed_range"} {
		t.Run(stage, func(t *testing.T) {
			var leases *createPanicCleanupLeases
			var unblock sync.Once
			resume := func() { unblock.Do(func() { close(leases.resume) }) }
			var committed []cm.Result
			f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
				leases = &createPanicCleanupLeases{
					Manager: cfg.Leases.(*writerlease.Manager),
					calls:   make(chan []writerlease.Record, 4), resume: make(chan struct{}),
				}
				cfg.Leases, cfg.MaxPlans = leases, 1
				base := cfg.CreateLeaseBatch
				cfg.CreateLeaseBatch = func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) ([]cm.Result, error) {
					switch stage {
					case "after_prepare":
						if _, err := prepare(ctx, 41); err != nil {
							return nil, err
						}
					case "after_committed_range":
						var err error
						committed, err = base(ctx, prepare)
						if err != nil {
							return committed, err
						}
					}
					panic("injected scalar create panic " + stage)
				}
			})
			t.Cleanup(resume)
			client, calls := createLeaseClient(t, f.files)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if _, err := client.CreateDataWithLease(ctx, 1, "panic-owned", 64<<10); err == nil || !strings.Contains(err.Error(), "indeterminate") {
				t.Fatalf("panic result=%v", err)
			}
			server := f.files.server
			server.mu.Lock()
			pending, mutations, recovery := server.pendingHandles, server.mutationOps, server.recoveryRequired
			server.mu.Unlock()
			if pending != 0 || mutations != 0 || !recovery || !f.namespace.RecoveryRequired() {
				t.Fatalf("panic ownership/barriers pending=%d mutations=%d server=%t namespace=%t", pending, mutations, recovery, f.namespace.RecoveryRequired())
			}
			if calls.count("create_data_with_lease") != 1 || calls.count("create_data") != 0 {
				t.Fatalf("panic replayed create: %v", calls.methods)
			}
			if _, err := client.CreateData(ctx, 1, "after-panic-owned", 0); !errors.Is(err, syscall.EBUSY) {
				t.Fatalf("panic removed the sticky mutation barrier: %v", err)
			}
			if _, err := f.namespace.LookupAttr(1, "panic-owned"); !errors.Is(err, meta.ErrNotFound) {
				t.Fatalf("panic published an unowned RAM name: %v", err)
			}
			leases.mu.Lock()
			planned := leases.planned
			leases.mu.Unlock()
			if stage == "before_callback" {
				if planned.ID != "" {
					t.Fatal("before-callback panic planned a lease")
				}
				if len(server.cleanupSlots) != 0 {
					t.Fatalf("panic without a prepared token retained its cleanup permit: %d", len(server.cleanupSlots))
				}
			} else {
				if stage == "after_committed_range" {
					if len(committed) != 2 || committed[1].Sequence != committed[0].Sequence+1 {
						t.Fatalf("panic did not follow an actual completed range: %+v", committed)
					}
					if err := leases.Validate(ctx, planned); err != nil {
						t.Fatalf("committed token disappeared before cleanup returned: %v", err)
					}
					t.Logf("actual completed range %d..%d left exact token %q live before cleanup", committed[0].Sequence, committed[1].Sequence, planned.ID)
				} else if got := leases.Snapshot(); len(got) != 0 {
					t.Fatalf("prepare-only panic installed a RAM lease: %+v", got)
				}
				var cleaned []writerlease.Record
				select {
				case cleaned = <-leases.calls:
				case <-time.After(time.Second):
					t.Fatalf("panic lost exact prepared cleanup token %q and retained %d permit(s)", planned.ID, len(server.cleanupSlots))
				}
				if planned.ID == "" || !reflect.DeepEqual(cleaned, []writerlease.Record{planned}) || len(server.cleanupSlots) != 1 {
					t.Fatalf("cleanup ownership planned=%+v cleaned=%+v permits=%d", planned, cleaned, len(server.cleanupSlots))
				}
				resume()
			}
			waitCleanupTasks(t, server)
			if len(server.cleanupSlots) != 0 || len(server.cleanupQueue) != 0 {
				t.Fatalf("panic retained cleanup ownership permits=%d queue=%d", len(server.cleanupSlots), len(server.cleanupQueue))
			}
			if got := leases.Snapshot(); len(got) != 0 {
				t.Fatalf("panic cleanup retained durable leases: %+v", got)
			}
			select {
			case duplicate := <-leases.calls:
				t.Fatalf("panic cleanup was submitted more than once: %+v", duplicate)
			default:
			}
		})
	}
}

func TestCreateDataWithLeasePanicWithoutBatchReturnsCleanupOwnership(t *testing.T) {
	var leases *createPanicCleanupLeases
	var committed []cm.Result
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		leases = &createPanicCleanupLeases{Manager: cfg.Leases.(*writerlease.Manager), calls: make(chan []writerlease.Record, 4)}
		cfg.Leases = &createPanicUnbatchedLeases{WriterLeases: cfg.Leases, tracked: leases}
		base := cfg.CreateLeaseBatch
		cfg.CreateLeaseBatch = func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) ([]cm.Result, error) {
			var err error
			committed, err = base(ctx, prepare)
			if err != nil {
				return committed, err
			}
			panic("injected scalar create panic without batch cleanup")
		}
	})
	client, _ := createLeaseClient(t, f.files)
	if _, err := client.CreateDataWithLease(t.Context(), 1, "panic-unbatched", 64<<10); err == nil || !strings.Contains(err.Error(), "indeterminate") {
		t.Fatalf("panic result=%v", err)
	}
	server := f.files.server
	if server.cleanupSlots != nil || server.cleanupQueue != nil || len(committed) != 2 {
		t.Fatalf("unexpected cleanup/range configuration slots=%v queue=%v results=%+v", server.cleanupSlots, server.cleanupQueue, committed)
	}
	server.mu.Lock()
	pending, mutations, recovery := server.pendingHandles, server.mutationOps, server.recoveryRequired
	server.mu.Unlock()
	if pending != 0 || mutations != 0 || !recovery || !f.namespace.RecoveryRequired() {
		t.Fatalf("panic ownership/barriers pending=%d mutations=%d server=%t namespace=%t", pending, mutations, recovery, f.namespace.RecoveryRequired())
	}
	waitCleanupTasks(t, server)
	leases.mu.Lock()
	planned := leases.planned
	leases.mu.Unlock()
	select {
	case cleaned := <-leases.calls:
		if planned.ID == "" || !reflect.DeepEqual(cleaned, []writerlease.Record{planned}) {
			t.Fatalf("scalar cleanup changed its planned token: planned=%+v cleaned=%+v", planned, cleaned)
		}
	default:
		t.Fatalf("panic lost scalar cleanup token %q; remaining=%+v", planned.ID, leases.Snapshot())
	}
	if got := leases.Snapshot(); len(got) != 0 {
		t.Fatalf("scalar cleanup retained committed token: %+v", got)
	}
	select {
	case duplicate := <-leases.calls:
		t.Fatalf("scalar cleanup submitted twice: %+v", duplicate)
	default:
	}
}

func TestCreateDataWithLeaseDefinitePreparedFailureReturnsOnlyPermit(t *testing.T) {
	var leases *createPanicCleanupLeases
	want := errors.New("injected definite failure after preparation")
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		leases = &createPanicCleanupLeases{Manager: cfg.Leases.(*writerlease.Manager), calls: make(chan []writerlease.Record, 4)}
		cfg.Leases, cfg.MaxPlans = leases, 1
		cfg.CreateLeaseBatch = func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) ([]cm.Result, error) {
			if _, err := prepare(ctx, 41); err != nil {
				return nil, err
			}
			return nil, want
		}
	})
	client, _ := createLeaseClient(t, f.files)
	before := f.nodes["a"].a.Status().Last
	if _, err := client.CreateDataWithLease(t.Context(), 1, "definite-prepared", 64<<10); err == nil || !strings.Contains(err.Error(), want.Error()) {
		t.Fatalf("definite result=%v", err)
	}
	server := f.files.server
	server.mu.Lock()
	pending, mutations, recovery := server.pendingHandles, server.mutationOps, server.recoveryRequired
	server.mu.Unlock()
	if pending != 0 || mutations != 0 || recovery || f.namespace.RecoveryRequired() || len(server.cleanupSlots) != 0 {
		t.Fatalf("definite failure retained ownership/barrier pending=%d mutations=%d server=%t namespace=%t permits=%d", pending, mutations, recovery, f.namespace.RecoveryRequired(), len(server.cleanupSlots))
	}
	waitCleanupTasks(t, server)
	select {
	case unexpected := <-leases.calls:
		t.Fatalf("definite pre-proposal failure submitted cleanup: %+v", unexpected)
	default:
	}
	if got := f.nodes["a"].a.Status().Last; got != before {
		t.Fatalf("definite failure allocated Authority commands: %d -> %d", before, got)
	}
	if _, err := f.namespace.LookupAttr(1, "definite-prepared"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("definite failure published a name: %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}
