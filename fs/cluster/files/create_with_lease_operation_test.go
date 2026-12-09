package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/meta"
)

func createLeaseClient(t *testing.T, f *directFixture) (*Client, *publishCommitCalls) {
	t.Helper()
	return newPublishCommitClient(t, f, false, func(ctx context.Context, method string, raw json.RawMessage, next func() (any, error)) (any, error) {
		result, err := next()
		if method == "volume" && err == nil {
			r := result.(reply)
			v := *r.Volume
			v.BeginPrepare = true
			r.Volume = &v
			result = r
		}
		return result, err
	})
}

func TestCreateDataWithLeaseThreeVotersSingleRangeAndFirstWriteReuse(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := createLeaseClient(t, f.files)
	if !client.info.CreateWithLease || !client.HasCreateWithLease() || !client.info.BeginPrepare {
		t.Fatalf("capabilities create=%t begin=%t", client.info.CreateWithLease, client.info.BeginPrepare)
	}
	body := bytes.Repeat([]byte{'l'}, 64<<10)
	created, err := client.CreateDataWithLease(f.ctx, 1, "create-lease", int64(len(body)))
	if err != nil {
		t.Fatal(err)
	}
	remote := created.(*File)
	if !remote.HasFirstWriteLease() || remote.createPlan == nil || remote.createPlan.ID == "" || remote.createPlan.Size != int64(len(body)) {
		t.Fatalf("missing returned first-window plan: %+v", remote.createPlan)
	}
	if calls.count("create_data_with_lease") != 1 || calls.count("create_data") != 0 {
		t.Fatalf("create RPCs new=%d old=%d", calls.count("create_data_with_lease"), calls.count("create_data"))
	}
	groups := f.groupSnapshot()
	if len(groups) != 1 || groups[0].raftTx != 2 || len(groups[0].payloads) != 2 || groups[0].last != groups[0].first+1 {
		t.Fatalf("create+lease groups=%+v", groups)
	}
	var namespacePayload, leasePayload struct {
		Version   int                 `json:"version"`
		Operation string              `json:"operation"`
		Record    *writerlease.Record `json:"record"`
		Ops       []json.RawMessage   `json:"operations"`
		Namespace string              `json:"namespace_id"`
	}
	if err := json.Unmarshal(groups[0].payloads[0], &namespacePayload); err != nil || namespacePayload.Version != 6 || len(namespacePayload.Ops) == 0 {
		t.Fatalf("first payload is not namespace create: %s err=%v", groups[0].payloads[0], err)
	}
	if err := json.Unmarshal(groups[0].payloads[1], &leasePayload); err != nil || leasePayload.Operation != "acquire" ||
		leasePayload.Record == nil || leasePayload.Record.ID != remote.createPlan.ID || leasePayload.Record.FileID != remote.Inode() {
		t.Fatalf("second payload is not matching writerlease acquire: %s err=%v", groups[0].payloads[1], err)
	}
	leader := f.nodes["a"].a.Status()
	if err := f.wait(func() bool {
		for _, n := range f.nodes {
			s := n.a.Status()
			if s.Applied < groups[0].last || s.DomainApplied["namespace"] != groups[0].first || s.DomainApplied[writerlease.Domain] != groups[0].last {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if leader.DomainApplied["namespace"] != groups[0].first {
		t.Fatalf("leader namespace marker=%d want=%d", leader.DomainApplied["namespace"], groups[0].first)
	}
	listed, err := f.nodes["a"].leases.List(f.ctx, writerlease.Selector{SessionID: client.session}, 16)
	if err != nil || len(listed.Leases) != 1 || listed.Leases[0].ID != remote.createPlan.ID {
		t.Fatalf("create lease list=%+v err=%v", listed, err)
	}
	entry, err := f.namespace.LookupAttr(1, "create-lease")
	if err != nil || entry.Inode != remote.Inode() || entry.Size != int64(len(body)) {
		t.Fatalf("namespace create entry=%+v err=%v", entry, err)
	}

	createGroups := f.groupSnapshot()
	if len(createGroups) != 1 {
		t.Fatalf("create groups=%d", len(createGroups))
	}
	createLeaseMarker := f.nodes["a"].a.Status().DomainApplied[writerlease.Domain]
	calls.reset()
	if n, err := remote.WriteAt(f.ctx, body, 0); err != nil || n != len(body) {
		t.Fatalf("first write n=%d err=%v", n, err)
	}
	if calls.count("direct.begin_prepare") != 1 || calls.count("direct.begin") != 0 || calls.count("direct.publish_commit") != 1 {
		t.Fatalf("first-write RPCs begin_prepare=%d begin=%d publish=%d", calls.count("direct.begin_prepare"), calls.count("direct.begin"), calls.count("direct.publish_commit"))
	}
	if marker := f.nodes["a"].a.Status().DomainApplied[writerlease.Domain]; marker != createLeaseMarker {
		t.Fatalf("first write proposed another writerlease command: marker=%d create=%d", marker, createLeaseMarker)
	}
	// Adoption hands the reserved token to the direct plan; its release stays
	// asynchronous and may be coalesced with other abandoned create leases.
	// The postcondition is that no lease survives, not that cleanup already ran
	// inside WriteAt's acknowledgement.
	if err := f.wait(func() bool {
		var listErr error
		listed, listErr = f.nodes["a"].leases.List(f.ctx, writerlease.Selector{SessionID: client.session}, 16)
		return listErr == nil && len(listed.Leases) == 0
	}); err != nil {
		t.Fatalf("first write retained wrong leases: %+v wait=%v", listed, err)
	}
	publishCommitReadback(t, f.files, remote.Inode(), body)
	if err := remote.CloseLocal(f.ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.wait(func() bool {
		return f.nodes["a"].a.Status().DomainApplied[writerlease.Domain] >= createLeaseMarker+1
	}); err != nil {
		t.Fatal(err)
	}
	listed, err = f.nodes["a"].leases.List(f.ctx, writerlease.Selector{SessionID: client.session}, 16)
	if err != nil || len(listed.Leases) != 0 {
		t.Fatalf("closed create retained leases: %+v err=%v", listed, err)
	}
	if err := f.wait(func() bool { return len(f.files.server.cleanupSlots) == 0 }); err != nil {
		t.Fatalf("first-write adoption leaked cleanup permits: %d", len(f.files.server.cleanupSlots))
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateDataWithLeaseNameConflictProposesNothing(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, _ := createLeaseClient(t, f.files)
	if _, err := client.CreateData(f.ctx, 1, "occupied", 0); err != nil {
		t.Fatal(err)
	}
	before := f.nodes["a"].a.Status().Last
	beforeInode := f.core.Namespace().Snapshot().NextInode
	if _, err := client.CreateDataWithLease(f.ctx, 1, "occupied", 64<<10); err == nil || !errors.Is(err, meta.ErrExists) && !strings.Contains(err.Error(), meta.ErrExists.Error()) {
		t.Fatalf("conflicting create-with-lease err=%v", err)
	}
	if after := f.nodes["a"].a.Status().Last; after != before {
		t.Fatalf("rejected create allocated Authority sequence %d -> %d", before, after)
	}
	if groups := f.groupSnapshot(); len(groups) != 0 {
		t.Fatalf("rejected create recorded %d ranges", len(groups))
	}
	if got := f.core.Namespace().Snapshot().NextInode; got != beforeInode {
		t.Fatalf("rejected create allocated inode %d -> %d", beforeInode, got)
	}
	listed, err := f.nodes["a"].leases.List(f.ctx, writerlease.Selector{SessionID: client.session}, 16)
	if err != nil || len(listed.Leases) != 0 {
		t.Fatalf("rejected create published a lease: %+v err=%v", listed, err)
	}
	entry, err := f.namespace.LookupAttr(1, "occupied")
	if err != nil || entry.Inode == 0 {
		t.Fatalf("existing name missing after rejection: %+v err=%v", entry, err)
	}
	if _, err := f.namespace.LookupAttr(1, "occupied"); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateDataWithLeaseUnknownACKIsNotReplayed(t *testing.T) {
	proposals := 0
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		cfg.CreateLeaseBatch = func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) ([]cm.Result, error) {
			proposals++
			commands, err := prepare(ctx, 41)
			if err != nil {
				return nil, err
			}
			if len(commands) != 2 || commands[0].Domain != "namespace" || commands[1].Domain != writerlease.Domain {
				t.Fatalf("unexpected create lease commands: %+v", commands)
			}
			// The ingress was accepted but no durable outcome is known to the
			// caller. The server must return the ambiguity without replaying
			// create_data or proposing a second lease range.
			return nil, cm.ErrIndeterminate
		}
	})
	client, calls := createLeaseClient(t, f.files)
	beforeInode := f.core.Namespace().Snapshot().NextInode
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := client.CreateDataWithLease(ctx, 1, "unknown-ack", 64<<10); err == nil {
		t.Fatal("unknown create ACK reported success")
	}
	if proposals != 1 || calls.count("create_data_with_lease") != 1 || calls.count("create_data") != 0 {
		t.Fatalf("unknown ACK proposals=%d new=%d old=%d", proposals, calls.count("create_data_with_lease"), calls.count("create_data"))
	}
	if _, err := f.core.Namespace().LookupAttr(1, "unknown-ack"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("unknown ACK published a name: %v", err)
	}
	if got := f.core.Namespace().Snapshot().NextInode; got != beforeInode+1 {
		t.Fatalf("uncertain inode was not skipped: next=%d before=%d", got, beforeInode)
	}
	// The namespace poison rejects an operation which was already admitted
	// before the sticky server barrier and still preserves the skipped inode.
	if next, err := f.core.CreateFile(ctx, 1, "after-unknown", 0); !errors.Is(err, meta.ErrNamespaceRecoveryRequired) {
		t.Fatalf("create after indeterminate result=%v err=%v", next, err)
	}
	if got := f.core.Namespace().Snapshot().NextInode; got != beforeInode+1 {
		t.Fatalf("recovery changed uncertain allocator=%d want=%d", got, beforeInode+1)
	}
	// The sticky mutation barrier intentionally rejects session.close too;
	// fixture teardown closes the transport without reusing the namespace.
}

func TestCreateDataWithLeaseLateApplyKeepsMutationBarrier(t *testing.T) {
	var late []byte
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		cfg.CreateLeaseBatch = func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) ([]cm.Result, error) {
			commands, err := prepare(ctx, 41)
			if err != nil {
				return nil, err
			}
			if len(commands) != 2 || commands[0].Domain != "namespace" || commands[1].Domain != writerlease.Domain {
				return nil, errors.New("unexpected create lease payloads")
			}
			late = append([]byte(nil), commands[0].Payload...)
			// Simulate an accepted proposal whose native prefix applies after the
			// caller loses its ACK. No RAM dentry was published by the handler.
			return nil, cm.ErrIndeterminate
		}
	})
	client, calls := createLeaseClient(t, f.files)
	before := f.nodes["a"].a.Status().Last
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := client.CreateDataWithLease(ctx, 1, "late-apply", 64<<10); err == nil {
		t.Fatal("indeterminate create reported success")
	}
	if !f.files.server.recoveryRequired {
		t.Fatal("indeterminate create did not install the local mutation barrier")
	}
	// A rejected later mutation allocates no Authority sequence and cannot
	// reuse the uncertain name while the original Apply may still arrive.
	calls.reset()
	if _, err := client.CreateData(ctx, 1, "late-apply", 0); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("mutation after indeterminate create error=%v", err)
	}
	if calls.count("create_data") != 1 || f.nodes["a"].a.Status().Last != before {
		t.Fatalf("barrier did not stop before proposal: create calls=%v last=%d before=%d", calls.methods, f.nodes["a"].a.Status().Last, before)
	}
	// Apply the delayed native namespace command after the error. RAM remains
	// unpublished, and the sticky barrier still prevents same-name reuse.
	if err := f.nodes["a"].engine.Apply(ctx, 41, late); err != nil {
		t.Fatal(err)
	}
	if _, err := client.CreateData(ctx, 1, "late-apply", 0); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("mutation after late native Apply error=%v", err)
	}
	if _, err := client.GetAttr(ctx, 1); err != nil {
		t.Fatalf("read after recovery barrier failed: %v", err)
	}
	if f.nodes["a"].a.Status().Last != before {
		t.Fatalf("late apply test changed Authority journal: %d -> %d", before, f.nodes["a"].a.Status().Last)
	}
	// No online recovery is claimed. The fixture closes the transport while the
	// process-wide barrier remains installed.
}

// TestCreateDataWithLeasePreAdmittedCreateIsFenced reproduces a same-name
// create racing an in-flight prepared create. The prospective name reservation
// must refuse it without blocking, and once the primary becomes indeterminate a
// fresh attempt must fail closed instead of reusing the uncertain name.
func TestCreateDataWithLeasePreAdmittedCreateIsFenced(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		cfg.CreateLeaseBatch = func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) ([]cm.Result, error) {
			if _, err := prepare(ctx, 41); err != nil {
				return nil, err
			}
			close(entered)
			<-release
			return nil, cm.ErrIndeterminate
		}
	})
	client, _ := createLeaseClient(t, f.files)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	primary := make(chan error, 1)
	go func() {
		_, err := client.CreateDataWithLease(ctx, 1, "uncertain-race", 64<<10)
		primary <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("primary create did not enter the ordered-range callback")
	}
	// The ordinary create passes every header barrier; the namespace's pending
	// name reservation refuses it immediately rather than blocking on the
	// primary's ordered range.
	secondary := make(chan error, 1)
	go func() {
		_, err := client.CreateData(ctx, 1, "uncertain-race", 0)
		secondary <- err
	}()
	select {
	case err := <-secondary:
		if !errors.Is(err, syscall.EEXIST) {
			t.Fatalf("secondary same-name create error=%v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("secondary same-name create blocked instead of observing the reservation")
	}
	close(release)
	if err := <-primary; err == nil {
		t.Fatal("indeterminate range reported success")
	}
	if _, err := client.CreateData(ctx, 1, "uncertain-race", 0); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("fresh create after indeterminate range error=%v", err)
	}
	if _, err := f.namespace.LookupAttr(1, "uncertain-race"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("uncertain name was published: %v", err)
	}
}

func TestCreateDataWithLeaseFirstPlanMismatchFallsBackAndCleansReservation(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := createLeaseClient(t, f.files)
	body := bytes.Repeat([]byte{'m'}, 32<<10)
	created, err := client.CreateDataWithLease(f.ctx, 1, "mismatch", int64(64<<10))
	if err != nil {
		t.Fatal(err)
	}
	remote := created.(*File)
	createMarker := f.nodes["a"].a.Status().DomainApplied[writerlease.Domain]
	calls.reset()
	// A short write is not the full reserved fixed window. The server must
	// release the preacquired lease and perform the ordinary begin Acquire.
	if n, err := remote.WriteAt(f.ctx, body, 0); err != nil || n != len(body) {
		t.Fatalf("mismatched first write n=%d err=%v", n, err)
	}
	if calls.count("direct.begin_prepare") != 1 {
		t.Fatalf("mismatch RPCs=%+v", calls.methods)
	}
	if marker := f.nodes["a"].a.Status().DomainApplied[writerlease.Domain]; marker < createMarker+2 {
		t.Fatalf("mismatch did not replace the create lease: marker=%d create=%d", marker, createMarker)
	}
	listed, err := f.nodes["a"].leases.List(f.ctx, writerlease.Selector{SessionID: client.session}, 16)
	if err != nil || len(listed.Leases) != 0 {
		t.Fatalf("mismatch retained wrong leases: %+v err=%v", listed, err)
	}
	if err := remote.CloseLocal(f.ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.wait(func() bool { return len(f.files.server.cleanupSlots) == 0 }); err != nil {
		t.Fatalf("mismatch fallback leaked cleanup permits: %d", len(f.files.server.cleanupSlots))
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateDataWithLeaseCloseBeforeWriteReleasesReservation(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, _ := createLeaseClient(t, f.files)
	bodySize := int64(64 << 10)
	created, err := client.CreateDataWithLease(f.ctx, 1, "closed-before-write", bodySize)
	if err != nil {
		t.Fatal(err)
	}
	remote := created.(*File)
	marker := f.nodes["a"].a.Status().DomainApplied[writerlease.Domain]
	if err := remote.CloseLocal(f.ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.wait(func() bool {
		listed, err := f.nodes["a"].leases.List(f.ctx, writerlease.Selector{SessionID: client.session}, 16)
		return err == nil && len(listed.Leases) == 0 &&
			f.nodes["a"].a.Status().DomainApplied[writerlease.Domain] >= marker+1 &&
			len(f.files.server.cleanupSlots) == 0
	}); err != nil {
		t.Fatalf("close cleanup did not release create lease: %v", err)
	}
	if entry, err := f.namespace.LookupAttr(1, "closed-before-write"); err != nil || entry.Size != bodySize {
		t.Fatalf("close removed the created namespace entry: %+v err=%v", entry, err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateDataWithLeaseExpiryReleasesReservation(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		cfg.PlanTTL = writerlease.MinTTL
	})
	client, _ := createLeaseClient(t, f.files)
	created, err := client.CreateDataWithLease(f.ctx, 1, "expired-before-write", 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	remote := created.(*File)
	if err := f.wait(func() bool {
		listed, err := f.nodes["a"].leases.List(f.ctx, writerlease.Selector{SessionID: client.session}, 16)
		return err == nil && len(listed.Leases) == 0 && len(f.files.server.cleanupSlots) == 0
	}); err != nil {
		t.Fatalf("expired create lease retained durable or local ownership: %v", err)
	}
	if err := remote.CloseLocal(f.ctx); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateWithLeaseCapabilityRequiresWeightedBatch(t *testing.T) {
	f := newDirectFixture(t, false)
	client, calls := createLeaseClient(t, f)
	if client.info.CreateWithLease {
		t.Fatal("non-batch fixture advertised create_with_lease")
	}
	if client.HasCreateWithLease() {
		t.Fatal("public capability leaked from non-batch fixture")
	}
	created, err := client.CreateDataWithLease(t.Context(), 1, "legacy", 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	_ = created.Close(t.Context())
	if calls.count("create_data_with_lease") != 0 || calls.count("create_data") != 1 {
		t.Fatalf("legacy capability RPCs create-with-lease=%d create=%d", calls.count("create_data_with_lease"), calls.count("create_data"))
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateDataWithLeasePanicAfterPreparePoisonsNamespace(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		cfg.CreateLeaseBatch = func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) ([]cm.Result, error) {
			if _, err := prepare(ctx, 41); err != nil {
				return nil, err
			}
			panic("injected panic after create+lease preparation")
		}
	})
	client, calls := createLeaseClient(t, f.files)
	before := f.namespace.Snapshot().NextInode
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := client.CreateDataWithLease(ctx, 1, "panic-create", 64<<10); err == nil {
		t.Fatal("panic after prepare reported create success")
	}
	if !f.files.server.recoveryRequired || !f.namespace.RecoveryRequired() {
		t.Fatalf("panic did not install both barriers server=%t namespace=%t", f.files.server.recoveryRequired, f.namespace.RecoveryRequired())
	}
	if _, err := f.namespace.LookupAttr(1, "panic-create"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("panicked create published a name: %v", err)
	}
	if got := f.namespace.Snapshot().NextInode; got != before+1 {
		t.Fatalf("panicked create allocator=%d want=%d", got, before+1)
	}
	if calls.count("create_data_with_lease") != 1 || calls.count("create_data") != 0 {
		t.Fatalf("panicked create replayed: calls=%v", calls.methods)
	}
	if _, err := f.core.CreateFile(ctx, 1, "after-panic", 0); !errors.Is(err, meta.ErrNamespaceRecoveryRequired) {
		t.Fatalf("create after panic result=%v", err)
	}
}

func TestCreateDataWithLeaseHandleInstallFailurePoisonsNamespace(t *testing.T) {
	var base func(context.Context, func(context.Context, uint64) ([]cm.DomainPayload, error)) ([]cm.Result, error)
	var f *cdcConsensusFixture
	f = newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		base = cfg.CreateLeaseBatch
		cfg.CreateLeaseBatch = func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) ([]cm.Result, error) {
			results, err := base(ctx, prepare)
			if err == nil {
				// Revoke every admitted request after the durable range, before
				// the handler can attach its shared handle.
				server := f.files.server
				server.mu.Lock()
				for id, session := range server.sessions {
					session.closing = true
					server.sessions[id] = session
				}
				server.mu.Unlock()
			}
			return results, err
		}
	})
	client, calls := createLeaseClient(t, f.files)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	if _, err := client.CreateDataWithLease(ctx, 1, "published-no-handle", 64<<10); err == nil {
		t.Fatal("handle-install failure reported create success")
	}
	if !f.files.server.recoveryRequired || !f.namespace.RecoveryRequired() {
		t.Fatalf("handle-install failure barriers server=%t namespace=%t", f.files.server.recoveryRequired, f.namespace.RecoveryRequired())
	}
	if entry, err := f.namespace.LookupAttr(1, "published-no-handle"); err != nil || entry.Inode == 0 {
		t.Fatalf("successfully published name missing: %+v err=%v", entry, err)
	}
	if calls.count("create_data_with_lease") != 1 || calls.count("create_data") != 0 {
		t.Fatalf("handle-install failure was replayed: %v", calls.methods)
	}
	if err := f.wait(func() bool {
		listed, err := f.nodes["a"].leases.List(context.Background(), writerlease.Selector{}, 16)
		return err == nil && len(listed.Leases) == 0 && len(f.files.server.cleanupSlots) == 0
	}); err != nil {
		t.Fatalf("published create retained durable lease ownership: %v", err)
	}
}

func TestCreateDataWithLeaseResultsWithDefiniteErrorStillFailsClosed(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		cfg.CreateLeaseBatch = func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) ([]cm.Result, error) {
			commands, err := prepare(ctx, 41)
			if err != nil {
				return nil, err
			}
			if len(commands) != 2 {
				return nil, errors.New("missing planned commands")
			}
			// A caller-supplied committer must not turn a returned planned
			// prefix into a definite failure merely because its error is plain.
			return []cm.Result{{Sequence: 41}}, errors.New("post-index committer failure")
		}
	})
	client, _ := createLeaseClient(t, f.files)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := client.CreateDataWithLease(ctx, 1, "results-plain-error", 64<<10); err == nil || !strings.Contains(err.Error(), "indeterminate") {
		t.Fatalf("results plus plain error=%v", err)
	}
	if !f.files.server.recoveryRequired || !f.namespace.RecoveryRequired() {
		t.Fatalf("planned results escaped fail-stop server=%t namespace=%t", f.files.server.recoveryRequired, f.namespace.RecoveryRequired())
	}
	if _, err := f.namespace.LookupAttr(1, "results-plain-error"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("planned-results failure published a name: %v", err)
	}
}

func TestCreateDataWithLeaseFallbackIgnoresAllocatedFields(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newPublishCommitClient(t, f.files, false, func(ctx context.Context, method string, raw json.RawMessage, next func() (any, error)) (any, error) {
		result, err := next()
		if err != nil {
			return result, err
		}
		r := result.(reply)
		if method == "volume" {
			v := *r.Volume
			v.BeginPrepare = true
			r.Volume = &v
		}
		if method == "create_data_with_lease" {
			r.Handle = "must-not-be-adopted"
			r.Entry = meta.Entry{Inode: 999}
			r.Direct = &directPlan{ID: "must-not-be-adopted", Expires: time.Now().Add(time.Minute)}
		}
		return r, nil
	})
	created, err := client.CreateDataWithLease(t.Context(), 1, "fallback-fields", 0)
	if err != nil {
		t.Fatal(err)
	}
	if created.(*File).Inode() == 999 {
		t.Fatal("fallback allocated inode was adopted")
	}
	if calls.count("create_data_with_lease") != 1 || calls.count("create_data") != 1 {
		t.Fatalf("fallback RPCs new=%d old=%d", calls.count("create_data_with_lease"), calls.count("create_data"))
	}
	if err := created.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestCreateDataWithLeaseCleanupPressureFallsBackBeforeProposal(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		cfg.MaxPlans = 1
	})
	// Occupy the one cleanup permit. The optional optimization previously
	// returned EAGAIN even though it had made no durable mutation; a client then
	// turned a temporary internal backlog into a failed file write.
	f.files.server.cleanupSlots <- struct{}{}
	client, calls := createLeaseClient(t, f.files)
	created, err := client.CreateDataWithLease(t.Context(), 1, "cleanup-fallback", 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	if calls.count("create_data_with_lease") != 1 || calls.count("create_data") != 1 {
		t.Fatalf("cleanup fallback RPCs new=%d old=%d", calls.count("create_data_with_lease"), calls.count("create_data"))
	}
	if created.(*File).HasFirstWriteLease() {
		t.Fatal("cleanup fallback adopted a nonexistent first-write lease")
	}
	entry, err := f.namespace.LookupAttr(1, "cleanup-fallback")
	if err != nil || entry.Inode == 0 || entry.Size != 64<<10 {
		t.Fatalf("cleanup fallback entry=%+v err=%v", entry, err)
	}
	listed, err := f.nodes["a"].leases.List(f.ctx, writerlease.Selector{SessionID: client.session}, 16)
	if err != nil || len(listed.Leases) != 0 {
		t.Fatalf("cleanup fallback retained leases: %+v err=%v", listed, err)
	}
	<-f.files.server.cleanupSlots
	if err := created.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateDataWithLeaseOldPeerPreAdmittedScalarIsFenced(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		cfg.CreateLeaseBatch = func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) ([]cm.Result, error) {
			if _, err := prepare(ctx, 41); err != nil {
				return nil, err
			}
			close(entered)
			<-release
			return nil, cm.ErrIndeterminate
		}
	})
	primary, _ := createLeaseClient(t, f.files)
	legacy, legacyCalls := newPublishCommitClient(t, f.files, false, func(ctx context.Context, method string, raw json.RawMessage, next func() (any, error)) (any, error) {
		result, err := next()
		if method == "volume" && err == nil {
			r := result.(reply)
			v := *r.Volume
			v.CreateWithLease = false
			r.Volume = &v
			result = r
		}
		return result, err
	})
	if legacy.info.CreateWithLease {
		t.Fatal("legacy client unexpectedly advertised create-with-lease")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	primaryDone := make(chan error, 1)
	go func() {
		_, err := primary.CreateDataWithLease(ctx, 1, "old-peer-race", 64<<10)
		primaryDone <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("primary create did not prepare its range")
	}
	legacyDone := make(chan error, 1)
	go func() {
		_, err := legacy.CreateDataWithLease(ctx, 1, "old-peer-race", 0)
		legacyDone <- err
	}()
	select {
	case err := <-legacyDone:
		t.Logf("legacy scalar create resolved while the primary range was in flight: %v", err)
		if err == nil {
			t.Fatal("legacy scalar create reused the reserved name")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("legacy scalar create blocked instead of observing the reservation")
	}
	close(release)
	if err := <-primaryDone; err == nil {
		t.Fatal("indeterminate primary create reported success")
	}
	if legacyCalls.count("create_data_with_lease") != 0 || legacyCalls.count("create_data") != 1 {
		t.Fatalf("legacy fallback RPCs new=%d old=%d", legacyCalls.count("create_data_with_lease"), legacyCalls.count("create_data"))
	}
	if _, err := f.namespace.LookupAttr(1, "old-peer-race"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("old-peer race published a name: %v", err)
	}
}

func TestQuiesceAndProofRejectCreateLeaseRecovery(t *testing.T) {
	f := newDirectFixture(t, false)
	server := f.server
	server.enterCreateLeaseRecovery()
	if err := server.Quiesce(t.Context(), func() error { return nil }); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("quiesce after recovery error=%v", err)
	}
	server.mu.Lock()
	server.quiescing = true
	server.mu.Unlock()
	_, err := server.QuiesceProof()
	server.mu.Lock()
	server.quiescing = false
	server.mu.Unlock()
	if !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("quiesce proof after recovery error=%v", err)
	}
}

func TestWritePlanRechecksRecoveryAfterSigning(t *testing.T) {
	f := newDirectFixture(t, false)
	ctx := context.Background()
	data, err := f.client.CreateData(ctx, 1, "plan-recovery", 0)
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	authority := f.server.cfg.Authority
	f.server.cfg.Issue = func(ctx context.Context, principal string, grant cluster.Grant) (cluster.Credentials, error) {
		if grant.Operation == "file.write" {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return cluster.Credentials{}, ctx.Err()
			}
		}
		return authority.Issue(principal, grant)
	}
	done := make(chan error, 1)
	go func() {
		_, err := data.(*File).call(ctx, "write.plan", request{Size: 1, Hash: chunk.Hash([]byte("x"))})
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("write plan did not enter credential signing")
	}
	f.server.enterCreateLeaseRecovery()
	unblock()
	select {
	case err := <-done:
		if !errors.Is(err, syscall.EBUSY) {
			t.Fatalf("pre-admitted write plan crossed recovery: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("write plan did not finish")
	}
	f.server.mu.Lock()
	plans, pending := len(f.server.plans), f.server.pendingPlans.Load()
	f.server.mu.Unlock()
	if plans != 0 || pending != 0 {
		t.Fatalf("rejected write plan retained plans=%d pending=%d", plans, pending)
	}
}

func TestDirectBeginRechecksRecoveryBeforeInstallingGrant(t *testing.T) {
	f := newDirectFixture(t, false)
	ctx := context.Background()
	data, err := f.client.CreateData(ctx, 1, "begin-recovery", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := data.WriteAt(ctx, []byte("data"), 0); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	authority := f.server.cfg.Authority
	f.server.cfg.IssueBatch = func(ctx context.Context, principal string, grants []cluster.Grant) ([]cluster.Credentials, error) {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		credentials := make([]cluster.Credentials, len(grants))
		for i, grant := range grants {
			var err error
			credentials[i], err = authority.Issue(principal, grant)
			if err != nil {
				return nil, err
			}
		}
		return credentials, nil
	}
	done := make(chan error, 1)
	go func() {
		_, err := data.(*File).call(ctx, "direct.begin", request{Offset: 0, Size: 1, GrantFormat: directGrantFormat})
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("direct.begin did not enter grant signing")
	}
	f.server.enterCreateLeaseRecovery()
	unblock()
	select {
	case err := <-done:
		if !errors.Is(err, syscall.EBUSY) {
			t.Fatalf("pre-admitted direct.begin crossed recovery: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("direct.begin did not finish")
	}
	f.server.mu.Lock()
	leases, pending := len(f.server.leases), f.server.pendingBegins
	f.server.mu.Unlock()
	if leases != 0 || pending != 0 {
		t.Fatalf("rejected direct.begin retained leases=%d pending=%d", leases, pending)
	}
}

func TestDirectPrepareRechecksRecoveryBeforePublishingObject(t *testing.T) {
	f, signer := newPrepareFixture(t, false)
	body := []byte("prepared object after the namespace barrier")
	remote, plan := beginPrepare(t, f, "prepare-recovery", int64(len(body)))
	signer.armed.Store(true)
	done := startPrepare(t.Context(), remote, prepareRequest(t, plan, body))
	waitPrepareEntered(t, signer)
	f.server.enterCreateLeaseRecovery()
	signer.resume()
	result := waitPrepareResult(t, done)
	if result.err == nil || result.reply.Object != nil {
		t.Fatalf("pre-admitted direct.prepare crossed recovery: object=%+v err=%v", result.reply.Object, result.err)
	}
	f.server.mu.Lock()
	l := f.server.leases[plan.ID]
	f.server.mu.Unlock()
	if l != nil {
		waitPrepareDrained(t, f.server, l)
	}
}
