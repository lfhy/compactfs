package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestCreateDataWithLeaseBatchK1AndK8(t *testing.T) {
	for _, count := range []int{1, 8} {
		t.Run(fmt.Sprintf("k=%d", count), func(t *testing.T) {
			f := newConsensusFixture(t, false, true, true, nil)
			client, calls := createLeaseClient(t, f.files)
			items := make([]CreateBatchItem, count)
			for index := range items {
				items[index] = CreateBatchItem{Name: fmt.Sprintf("boundary-%02d", index), Size: int64(256 * (index + 1))}
			}
			files, err := client.CreateDataWithLeaseBatch(f.ctx, 1, items)
			if err != nil {
				t.Fatal(err)
			}
			if len(files) != count {
				t.Fatalf("K=%d returned %d files", count, len(files))
			}
			groups := f.groupSnapshot()
			if len(groups) != 1 || len(groups[0].payloads) != count+1 || groups[0].last != groups[0].first+uint64(count) {
				t.Fatalf("K=%d ranges=%+v", count, groups)
			}
			if calls.count("create_data_with_lease_batch") != 1 || calls.count("create_data_with_lease") != 0 || calls.count("create_data") != 0 {
				t.Fatalf("K=%d RPCs=%v", count, calls.methods)
			}
			listed, err := f.nodes["a"].leases.List(f.ctx, writerlease.Selector{SessionID: client.session}, count+1)
			if err != nil || len(listed.Leases) != count {
				t.Fatalf("K=%d leases=%+v err=%v", count, listed, err)
			}
			plans := make(map[string]struct{}, count)
			handles := make(map[string]struct{}, count)
			for index, file := range files {
				remote := file.(*File)
				if remote.createPlan == nil || remote.createPlan.ID == "" || remote.Entry().Name != items[index].Name || remote.Entry().Size != items[index].Size {
					t.Fatalf("K=%d item %d ownership=%+v entry=%+v", count, index, remote.createPlan, remote.Entry())
				}
				if _, duplicate := plans[remote.createPlan.ID]; duplicate {
					t.Fatalf("K=%d duplicate plan %q", count, remote.createPlan.ID)
				}
				if _, duplicate := handles[remote.id]; duplicate {
					t.Fatalf("K=%d duplicate handle %q", count, remote.id)
				}
				plans[remote.createPlan.ID] = struct{}{}
				handles[remote.id] = struct{}{}
			}
			body := bytes.Repeat([]byte{'k'}, int(items[count-1].Size))
			if n, err := files[count-1].WriteAt(f.ctx, body, 0); err != nil || n != len(body) {
				t.Fatalf("K=%d representative first write n=%d err=%v", count, n, err)
			}
			for _, file := range files {
				if err := file.CloseLocal(f.ctx); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.wait(func() bool {
				listed, err := f.nodes["a"].leases.List(f.ctx, writerlease.Selector{SessionID: client.session}, count+1)
				return err == nil && len(listed.Leases) == 0 && len(f.files.server.cleanupSlots) == 0
			}); err != nil {
				t.Fatal(err)
			}
			if err := client.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCreateDataWithLeaseBatchExactCapacityAndTooManyItems(t *testing.T) {
	items := []CreateBatchItem{{Name: "capacity-exact-a", Size: 256}, {Name: "capacity-exact-b", Size: 512}, {Name: "capacity-exact-c", Size: 768}}
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) { cfg.MaxHandles = len(items) })
	client, calls := createLeaseClient(t, f.files)
	files, err := client.CreateDataWithLeaseBatch(f.ctx, 1, items)
	if err != nil || len(files) != len(items) {
		t.Fatalf("exact capacity files=%v err=%v", files, err)
	}
	if len(f.groupSnapshot()) != 1 || calls.count("create_data_with_lease_batch") != 1 || calls.count("create_data_with_lease") != 0 {
		t.Fatalf("exact capacity fell back: ranges=%d calls=%v", len(f.groupSnapshot()), calls.methods)
	}
	for _, file := range files {
		if err := file.CloseLocal(f.ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}

	over := make([]CreateBatchItem, 9)
	for index := range over {
		over[index] = CreateBatchItem{Name: fmt.Sprintf("too-many-%d", index), Size: 1}
	}
	f2 := newConsensusFixture(t, false, true, true, nil)
	client2, calls2 := createLeaseClient(t, f2.files)
	before := f2.namespace.Snapshot().NextInode
	if files, err := client2.CreateDataWithLeaseBatch(f2.ctx, 1, over); !errors.Is(err, syscall.EINVAL) || files != nil {
		t.Fatalf("K=9 files=%v err=%v", files, err)
	}
	if calls2.count("create_data_with_lease_batch") != 0 || calls2.count("create_data_with_lease") != 0 || len(f2.groupSnapshot()) != 0 || f2.namespace.Snapshot().NextInode != before {
		t.Fatalf("K=9 left mutation state: calls=%v ranges=%d inode=%d/%d", calls2.methods, len(f2.groupSnapshot()), f2.namespace.Snapshot().NextInode, before)
	}
	if err := client2.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateDataWithLeaseBatchInitializesMissingCloseTicket(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := createLeaseClient(t, f.files)
	f.files.server.mu.Lock()
	value := f.files.server.sessions[client.session]
	value.closeMu = nil
	f.files.server.sessions[client.session] = value
	f.files.server.mu.Unlock()
	items := []CreateBatchItem{{Name: "nil-close-ticket", Size: 512}}
	files, err := client.CreateDataWithLeaseBatch(f.ctx, 1, items)
	if err != nil || len(files) != 1 {
		t.Fatalf("nil close ticket files=%v err=%v", files, err)
	}
	if calls.count("create_data_with_lease_batch") != 1 || calls.count("create_data_with_lease") != 0 || len(f.groupSnapshot()) != 1 {
		t.Fatalf("nil close ticket silently fell back: RPCs=%v ranges=%d", calls.methods, len(f.groupSnapshot()))
	}
	if err := files[0].CloseLocal(f.ctx); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateDataWithLeaseBatchCloseWaitsForInstalledOwners(t *testing.T) {
	var admissions int
	ready, release := make(chan struct{}), make(chan struct{})
	f, gates := foldedEntryGateFixture(t, func(cfg *ServerConfig) {
		cfg.EntryGateFold.CreateLeaseAdmission = func(context.Context) error {
			admissions++
			if admissions == 2 {
				close(ready)
				<-release
			}
			return nil
		}
	})
	client, calls := createLeaseClient(t, f.files)
	calls.reset()
	gates.Store(0)
	items := []CreateBatchItem{{Name: "closing-a", Size: 256}, {Name: "closing-b", Size: 512}, {Name: "closing-c", Size: 768}}
	type batchResult struct {
		files []core.DataFile
		err   error
	}
	batchDone := make(chan batchResult, 1)
	go func() {
		files, err := client.CreateDataWithLeaseBatch(f.ctx, 1, items)
		batchDone <- batchResult{files: files, err: err}
	}()
	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("batch did not reach its second folded admission")
	}
	closeDone := make(chan error, 1)
	released := false
	defer func() {
		if !released {
			close(release)
		}
	}()
	go func() {
		closeDone <- f.files.server.closeSession(f.ctx, client.session)
	}()
	if err := f.wait(func() bool {
		f.files.server.mu.Lock()
		defer f.files.server.mu.Unlock()
		return f.files.server.sessions[client.session].closing
	}); err != nil {
		t.Fatal(err)
	}
	close(release)
	released = true
	var batch batchResult
	select {
	case batch = <-batchDone:
	case <-time.After(10 * time.Second):
		t.Fatal("batch blocked behind a waiting session close")
	}
	if batch.err != nil || len(batch.files) != len(items) {
		t.Fatalf("batch during close files=%v err=%v", batch.files, batch.err)
	}
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("session close did not drain installed batch owners")
	}
	f.files.server.mu.Lock()
	remainingHandles, remainingFiles, pendingHandles, pendingFiles := len(f.files.server.handles), len(f.files.server.files), f.files.server.pendingHandles, f.files.server.pendingFiles
	f.files.server.mu.Unlock()
	if remainingHandles != 0 || remainingFiles != 0 || pendingHandles != 0 || pendingFiles != 0 {
		t.Fatalf("close retained owners handles=%d files=%d pending=%d/%d", remainingHandles, remainingFiles, pendingHandles, pendingFiles)
	}
	for _, item := range items {
		if entry, err := f.namespace.LookupAttr(1, item.Name); err != nil || entry.Inode == 0 {
			t.Fatalf("committed batch name %q missing after close: %+v err=%v", item.Name, entry, err)
		}
	}
	if calls.count("create_data_with_lease_batch") != 1 || calls.count("create_data_with_lease") != 0 {
		t.Fatalf("concurrent close replayed batch: %v", calls.methods)
	}
}

func TestCreateDataWithLeaseBatchPanicAfterCommittedRangeCleansOwnership(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		base := cfg.CreateLeaseBatch
		cfg.CreateLeaseBatch = func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) ([]cm.Result, error) {
			if _, err := base(ctx, prepare); err != nil {
				return nil, err
			}
			panic("injected panic after batch range")
		}
	})
	client, calls := createLeaseClient(t, f.files)
	items := []CreateBatchItem{{Name: "panic-range-a", Size: 256}, {Name: "panic-range-b", Size: 512}, {Name: "panic-range-c", Size: 768}}
	if files, err := client.CreateDataWithLeaseBatch(f.ctx, 1, items); err == nil || files != nil || !strings.Contains(err.Error(), "indeterminate") {
		t.Fatalf("panic range files=%v err=%v", files, err)
	}
	if calls.count("create_data_with_lease_batch") != 1 || calls.count("create_data_with_lease") != 0 || calls.count("create_data") != 0 {
		t.Fatalf("panic range replayed: %v", calls.methods)
	}
	if err := f.wait(func() bool {
		listed, err := f.nodes["a"].leases.List(f.ctx, writerlease.Selector{SessionID: client.session}, 16)
		f.files.server.mu.Lock()
		defer f.files.server.mu.Unlock()
		return err == nil && len(listed.Leases) == 0 && len(f.files.server.cleanupSlots) == 0 &&
			f.files.server.pendingHandles == 0 && f.files.server.pendingFiles == 0 && f.files.server.mutationOps == 0
	}); err != nil {
		t.Fatal(err)
	}
	if !f.files.server.recoveryRequired || !f.namespace.RecoveryRequired() {
		t.Fatalf("panic range recovery server=%t namespace=%t", f.files.server.recoveryRequired, f.namespace.RecoveryRequired())
	}
}

func TestCreateDataWithLeaseBatchPanicBeforePrepareReleasesReservations(t *testing.T) {
	f, _ := foldedEntryGateFixture(t, func(cfg *ServerConfig) {
		cfg.EntryGateFold.CreateLeaseAdmission = func(context.Context) error {
			panic("injected admission panic")
		}
	})
	client, calls := createLeaseClient(t, f.files)
	before := f.namespace.Snapshot().NextInode
	items := []CreateBatchItem{{Name: "panic-pre-a", Size: 256}, {Name: "panic-pre-b", Size: 512}}
	if files, err := client.CreateDataWithLeaseBatch(f.ctx, 1, items); err == nil || files != nil {
		t.Fatalf("pre-prepare panic files=%v err=%v", files, err)
	}
	if calls.count("create_data_with_lease_batch") != 1 || calls.count("create_data_with_lease") != 0 || calls.count("create_data") != 0 {
		t.Fatalf("pre-prepare panic replayed: %v", calls.methods)
	}
	f.files.server.mu.Lock()
	recovery, cleanup, pendingHandles, pendingFiles, mutations := f.files.server.recoveryRequired, len(f.files.server.cleanupSlots), f.files.server.pendingHandles, f.files.server.pendingFiles, f.files.server.mutationOps
	f.files.server.mu.Unlock()
	if recovery || cleanup != 0 || pendingHandles != 0 || pendingFiles != 0 || mutations != 0 {
		t.Fatalf("pre-prepare panic recovery=%t cleanup=%d pending=%d/%d mutations=%d", recovery, cleanup, pendingHandles, pendingFiles, mutations)
	}
	if len(f.groupSnapshot()) != 0 || f.namespace.Snapshot().NextInode != before {
		t.Fatalf("pre-prepare panic proposed=%d inode=%d want=%d", len(f.groupSnapshot()), f.namespace.Snapshot().NextInode, before)
	}
}

func TestCreateDataWithLeaseBatchPartialNativeApplyAndReopen(t *testing.T) {
	const count = 3
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		base := cfg.CreateLeaseBatch
		cfg.CreateLeaseBatch = func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) ([]cm.Result, error) {
			return base(ctx, func(call context.Context, sequence uint64) ([]cm.DomainPayload, error) {
				commands, err := prepare(call, sequence)
				if err != nil {
					return nil, err
				}
				if len(commands) != count+1 || commands[0].Domain != "namespace" {
					return nil, fmt.Errorf("partial apply commands=%d", len(commands))
				}
				// The real committed range applies the namespace prefix and then
				// reaches a malformed writerlease command. This exercises Authority
				// native Apply, not a fake committer result.
				commands[1].Payload = []byte(`{"operation":"acquire","broken":`)
				return commands, nil
			})
		}
	})
	client, calls := createLeaseClient(t, f.files)
	items := []CreateBatchItem{{Name: "partial-a", Size: 256}, {Name: "partial-b", Size: 512}, {Name: "partial-c", Size: 768}}
	if files, err := client.CreateDataWithLeaseBatch(f.ctx, 1, items); err == nil || files != nil || !strings.Contains(err.Error(), "indeterminate") {
		t.Fatalf("partial native apply files=%v err=%v", files, err)
	}
	if calls.count("create_data_with_lease_batch") != 1 || calls.count("create_data_with_lease") != 0 || calls.count("create_data") != 0 {
		t.Fatalf("partial native apply replayed: %v", calls.methods)
	}
	if !f.files.server.recoveryRequired || !f.namespace.RecoveryRequired() {
		t.Fatalf("partial apply barriers server=%t namespace=%t", f.files.server.recoveryRequired, f.namespace.RecoveryRequired())
	}
	if _, err := f.namespace.LookupAttr(1, items[0].Name); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("partial apply published RAM before restart: %v", err)
	}
	// Stop every Authority, native engine and namespace owner, then load the
	// actual durable native images. The successful namespace prefix must be
	// visible and its names must not be reused by a fresh create.
	f.close(t)
	for id, node := range f.nodes {
		path := filepath.Join(node.directory, "native.db")
		base, err := meta.OpenBolt(path, meta.BoltOptions{SyncPolicy: meta.SyncAlways})
		if err != nil {
			t.Fatalf("reopen %s native engine: %v", id, err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		ns, err := meta.OpenNamespace(ctx, base)
		if err != nil {
			cancel()
			_ = base.Close()
			t.Fatalf("reopen %s namespace: %v", id, err)
		}
		for _, item := range items {
			entry, err := ns.LookupAttr(1, item.Name)
			if err != nil || entry.Inode == 0 || entry.Size != item.Size {
				cancel()
				_ = base.Close()
				t.Fatalf("reopen %s name %q=%+v err=%v", id, item.Name, entry, err)
			}
			if _, err := ns.CreateSized(ctx, 1, item.Name, 0o600, 0, 0, item.Size); !errors.Is(err, meta.ErrExists) {
				cancel()
				_ = base.Close()
				t.Fatalf("reopen %s reused uncertain name %q: %v", id, item.Name, err)
			}
		}
		cancel()
		if err := base.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCreateDataWithLeaseBatchUnexpectedPlannerErrorDoesNotFallback(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	base := f.files.server.cfg.Leases
	sentinel := errors.New("unexpected planner failure")
	f.files.server.cfg.Leases = batchLeasePlanningFailure{WriterLeases: base, preparedWriterLeases: base.(preparedWriterLeases), err: sentinel}
	client, calls := createLeaseClient(t, f.files)
	items := []CreateBatchItem{{Name: "planner-a", Size: 256}, {Name: "planner-b", Size: 512}}
	before := f.namespace.Snapshot().NextInode
	if files, err := client.CreateDataWithLeaseBatch(f.ctx, 1, items); err == nil || files != nil || strings.Contains(err.Error(), "fallback") {
		t.Fatalf("unexpected planner files=%v err=%v", files, err)
	}
	// The namespace reserved both prospective names and inodes before the
	// planner refusal. A definite pre-proposal abort skips those inode numbers
	// rather than rewinding a possibly shared allocator; no name, journal entry
	// or fallback RPC may appear.
	if calls.count("create_data_with_lease_batch") != 1 || calls.count("create_data_with_lease") != 0 || calls.count("create_data") != 0 || len(f.groupSnapshot()) != 0 || f.namespace.Snapshot().NextInode != before+uint64(len(items)) {
		t.Fatalf("unexpected planner mutated or fell back: calls=%v ranges=%d inode=%d/%d", calls.methods, len(f.groupSnapshot()), f.namespace.Snapshot().NextInode, before)
	}
}

func TestCreateDataWithLeaseBatchRejectsGrantFormatBeforeReservation(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, _ := createLeaseClient(t, f.files)
	for _, format := range []int{0, 1, 999} {
		raw, err := json.Marshal(request{Session: client.session, Parent: 1, Items: []CreateBatchItem{{Name: "format", Size: 1}}, GrantFormat: format})
		if err != nil {
			t.Fatal(err)
		}
		before := f.namespace.Snapshot().NextInode
		result, err := f.files.server.handle(f.ctx, cluster.Principal{ID: "writer", Roles: []string{"client"}}, "create_data_with_lease_batch", raw)
		if err != nil {
			t.Fatal(err)
		}
		r := result.(reply)
		if r.Errno != uint32(syscall.EPROTONOSUPPORT) || len(f.groupSnapshot()) != 0 || f.namespace.Snapshot().NextInode != before {
			t.Fatalf("format %d reply=%+v ranges=%d inode=%d/%d", format, r, len(f.groupSnapshot()), f.namespace.Snapshot().NextInode, before)
		}
	}
}

func TestCreateDataWithLeaseBatchCapabilityUpgradeCannotChangeOnReconnect(t *testing.T) {
	f := newReconnectFixture(t, func(volume *VolumeInfo, _ *ClientConfig) { volume.CreateWithLeaseBatch = false })
	next := *f.volume.Load()
	next.CreateWithLeaseBatch = true
	f.volume.Store(&next)
	f.disconnect()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := f.client.GetAttr(ctx, 1); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("create-with-lease batch upgrade: %v", err)
	}
	if f.client.connectionGeneration() != 1 || f.client.info.CreateWithLeaseBatch {
		t.Fatal("upgraded batch capability installed as live session")
	}
}
