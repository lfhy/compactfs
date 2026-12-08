package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestCreateDataWithLeaseBatchThreeVotersSingleRangeAndFirstWindows(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := createLeaseClient(t, f.files)
	if !client.info.CreateWithLeaseBatch || !client.HasCreateWithLeaseBatch() {
		t.Fatal("create-with-lease batch capability was not advertised")
	}
	items := []CreateBatchItem{
		{Name: "batch-a", Size: 1 << 10},
		{Name: "batch-b", Size: 2 << 10},
		{Name: "batch-c", Size: 4 << 10},
	}
	files, err := client.CreateDataWithLeaseBatch(f.ctx, 1, items)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != len(items) {
		t.Fatalf("batch returned %d files, want %d", len(files), len(items))
	}
	if calls.count("create_data_with_lease_batch") != 1 || calls.count("create_data_with_lease") != 0 || calls.count("create_data") != 0 {
		t.Fatalf("batch RPCs=%v", calls.methods)
	}
	groups := f.groupSnapshot()
	if len(groups) != 1 || groups[0].raftTx != 2 || len(groups[0].payloads) != 4 || groups[0].last != groups[0].first+3 {
		t.Fatalf("batch groups=%+v", groups)
	}
	var namespacePayload struct {
		Version   int               `json:"version"`
		Operation string            `json:"operation"`
		Ops       []json.RawMessage `json:"operations"`
	}
	if err := json.Unmarshal(groups[0].payloads[0], &namespacePayload); err != nil || namespacePayload.Version != 6 || len(namespacePayload.Ops) == 0 {
		t.Fatalf("first batch payload is not a namespace create: %s err=%v", groups[0].payloads[0], err)
	}
	leaseIDs := make(map[string]struct{}, len(items))
	for index := 1; index <= len(items); index++ {
		var payload struct {
			Operation string              `json:"operation"`
			Epoch     uint64              `json:"epoch"`
			Record    *writerlease.Record `json:"record"`
		}
		if err := json.Unmarshal(groups[0].payloads[index], &payload); err != nil || payload.Operation != "acquire" || payload.Record == nil || payload.Record.ID == "" {
			t.Fatalf("batch lease payload %d=%s err=%v", index, groups[0].payloads[index], err)
		}
		if payload.Epoch != 1+uint64(index) {
			t.Fatalf("batch lease epoch[%d]=%d", index, payload.Epoch)
		}
		if _, duplicate := leaseIDs[payload.Record.ID]; duplicate {
			t.Fatalf("batch duplicate lease ID %q", payload.Record.ID)
		}
		leaseIDs[payload.Record.ID] = struct{}{}
	}
	if err := f.wait(func() bool {
		for _, node := range f.nodes {
			s := node.a.Status()
			if s.Applied < groups[0].last || s.DomainApplied["namespace"] != groups[0].first || s.DomainApplied[writerlease.Domain] != groups[0].last {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatal(err)
	}
	listed, err := f.nodes["a"].leases.List(f.ctx, writerlease.Selector{SessionID: client.session}, 16)
	if err != nil || len(listed.Leases) != len(items) {
		t.Fatalf("batch leases=%+v err=%v", listed, err)
	}
	for index, item := range items {
		remote := files[index].(*File)
		if !remote.HasFirstWriteLease() || remote.createPlan == nil || remote.createPlan.ID == "" || remote.Entry().Name != item.Name || remote.Entry().Size != item.Size {
			t.Fatalf("batch file %d missing its first-window ownership: plan=%+v entry=%+v", index, remote.createPlan, remote.Entry())
		}
		entry, err := f.namespace.LookupAttr(1, item.Name)
		if err != nil || entry.Inode != remote.Inode() || entry.Size != item.Size {
			t.Fatalf("batch namespace %q=%+v err=%v", item.Name, entry, err)
		}
	}
	calls.reset()
	for index, item := range items {
		body := bytes.Repeat([]byte{byte('a' + index)}, int(item.Size))
		if n, err := files[index].WriteAt(f.ctx, body, 0); err != nil || n != len(body) {
			t.Fatalf("batch first write %d n=%d err=%v", index, n, err)
		}
		if calls.count("direct.begin_prepare") != index+1 || calls.count("direct.begin") != 0 || calls.count("direct.publish_commit") != index+1 {
			t.Fatalf("batch first-write RPCs=%v", calls.methods)
		}
		publishCommitReadback(t, f.files, files[index].Inode(), body)
	}
	// Adopting a create lease removes its durable reservation during final
	// cleanup, so the writerlease watermark may advance by a release. No first
	// window may issue another acquire.
	for _, group := range f.groupSnapshot()[1:] {
		for _, raw := range group.payloads {
			var payload struct {
				Operation string `json:"operation"`
			}
			if json.Unmarshal(raw, &payload) == nil && payload.Operation == "acquire" {
				t.Fatalf("batch first window proposed another acquire: %s", raw)
			}
		}
	}
	for _, file := range files {
		if err := file.CloseLocal(f.ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.wait(func() bool {
		listed, err := f.nodes["a"].leases.List(f.ctx, writerlease.Selector{SessionID: client.session}, 16)
		return err == nil && len(listed.Leases) == 0 && len(f.files.server.cleanupSlots) == 0
	}); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateDataWithLeaseBatchDuplicateNameProposesNothing(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, _ := createLeaseClient(t, f.files)
	raw, err := json.Marshal(request{Session: client.session, Parent: 1, Items: []CreateBatchItem{{Name: "same", Size: 4096}, {Name: "same", Size: 8192}}, GrantFormat: directGrantFormat})
	if err != nil {
		t.Fatal(err)
	}
	before := f.nodes["a"].a.Status().Last
	beforeInode := f.core.Namespace().Snapshot().NextInode
	result, err := f.files.server.handle(f.ctx, cluster.Principal{ID: "writer", Roles: []string{"client"}}, "create_data_with_lease_batch", raw)
	if err != nil {
		t.Fatal(err)
	}
	r := result.(reply)
	if r.Errno != uint32(syscall.EEXIST) || len(r.CreateBatch) != 0 {
		t.Fatalf("duplicate batch reply=%+v", r)
	}
	if f.nodes["a"].a.Status().Last != before || len(f.groupSnapshot()) != 0 {
		t.Fatal("duplicate batch allocated an Authority position")
	}
	if f.core.Namespace().Snapshot().NextInode != beforeInode {
		t.Fatal("duplicate batch allocated an inode")
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateDataWithLeaseBatchOldPeerFallbackKeepsItemErrors(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newPublishCommitClient(t, f.files, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		result, err := next()
		if method == "volume" && err == nil {
			r := result.(reply)
			v := *r.Volume
			v.CreateWithLeaseBatch = false
			v.BeginPrepare = true
			r.Volume = &v
			result = r
		}
		return result, err
	})
	if client.info.CreateWithLeaseBatch {
		t.Fatal("old-peer wrapper retained batch capability")
	}
	if _, err := client.CreateData(f.ctx, 1, "occupied", 0); err != nil {
		t.Fatal(err)
	}
	calls.reset()
	items := []CreateBatchItem{{Name: "occupied", Size: 4096}, {Name: "fresh-a", Size: 4096}, {Name: "fresh-b", Size: 4096}}
	files, err := client.CreateDataWithLeaseBatch(f.ctx, 1, items)
	if err == nil || !errors.Is(err, meta.ErrExists) || !strings.Contains(err.Error(), "item 0") {
		t.Fatalf("batch fallback errors=%v", err)
	}
	if len(files) != len(items) || files[0] != nil || files[1] == nil || files[2] == nil {
		t.Fatalf("batch fallback files=%v", files)
	}
	if calls.count("create_data_with_lease_batch") != 0 || calls.count("create_data_with_lease") != 3 || calls.count("create_data") != 0 {
		t.Fatalf("batch fallback RPCs=%v", calls.methods)
	}
	for _, item := range items[1:] {
		entry, err := f.namespace.LookupAttr(1, item.Name)
		if err != nil || entry.Inode == 0 {
			t.Fatalf("fallback entry %q=%+v err=%v", item.Name, entry, err)
		}
	}
	for _, file := range files {
		if file != nil {
			if err := file.Close(f.ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateDataWithLeaseBatchCleanupPressureFallsBackBeforeMutation(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) { cfg.MaxPlans = 2 })
	client, calls := createLeaseClient(t, f.files)
	for range 2 {
		f.files.server.cleanupSlots <- struct{}{}
	}
	items := []CreateBatchItem{{Name: "pressure-a", Size: 4096}, {Name: "pressure-b", Size: 4096}, {Name: "pressure-c", Size: 4096}}
	files, err := client.CreateDataWithLeaseBatch(f.ctx, 1, items)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != len(items) {
		t.Fatalf("cleanup fallback returned %d files", len(files))
	}
	if calls.count("create_data_with_lease_batch") != 1 || calls.count("create_data_with_lease") != len(items) || calls.count("create_data") != len(items) {
		t.Fatalf("cleanup fallback RPCs=%v", calls.methods)
	}
	if len(f.groupSnapshot()) != 0 {
		t.Fatal("cleanup fallback entered a batch range before mutation")
	}
	for _, item := range items {
		entry, err := f.namespace.LookupAttr(1, item.Name)
		if err != nil || entry.Inode == 0 {
			t.Fatalf("cleanup fallback entry %q=%+v err=%v", item.Name, entry, err)
		}
	}
	<-f.files.server.cleanupSlots
	<-f.files.server.cleanupSlots
	for _, file := range files {
		if err := file.Close(f.ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateDataWithLeaseBatchUnknownACKIsNotReplayed(t *testing.T) {
	proposals := 0
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		cfg.CreateLeaseBatch = func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) ([]cm.Result, error) {
			proposals++
			commands, err := prepare(ctx, 41)
			if err != nil {
				return nil, err
			}
			if len(commands) != 4 || commands[0].Domain != "namespace" {
				t.Fatalf("batch unknown-ACK commands=%+v", commands)
			}
			for index := 1; index < len(commands); index++ {
				if commands[index].Domain != writerlease.Domain {
					t.Fatalf("batch command %d domain=%s", index, commands[index].Domain)
				}
			}
			return nil, cm.ErrIndeterminate
		}
	})
	client, calls := createLeaseClient(t, f.files)
	beforeInode := f.core.Namespace().Snapshot().NextInode
	items := []CreateBatchItem{{Name: "unknown-a", Size: 4096}, {Name: "unknown-b", Size: 4096}, {Name: "unknown-c", Size: 4096}}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if files, err := client.CreateDataWithLeaseBatch(ctx, 1, items); err == nil || files != nil {
		t.Fatalf("unknown batch outcome files=%v err=%v", files, err)
	}
	if proposals != 1 || calls.count("create_data_with_lease_batch") != 1 || calls.count("create_data_with_lease") != 0 || calls.count("create_data") != 0 {
		t.Fatalf("unknown batch replay proposals=%d RPCs=%v", proposals, calls.methods)
	}
	for _, item := range items {
		if _, err := f.namespace.LookupAttr(1, item.Name); !errors.Is(err, meta.ErrNotFound) {
			t.Fatalf("unknown batch published %q: %v", item.Name, err)
		}
	}
	if got := f.core.Namespace().Snapshot().NextInode; got != beforeInode+uint64(len(items)) {
		t.Fatalf("unknown batch allocator=%d want=%d", got, beforeInode+uint64(len(items)))
	}
	if _, err := f.core.CreateFile(ctx, 1, "after-batch-unknown", 0); !errors.Is(err, meta.ErrNamespaceRecoveryRequired) {
		t.Fatalf("batch uncertainty did not poison namespace: %v", err)
	}
}

func TestCreateDataWithLeaseBatchMalformedCommittedReplyIsNotReplayed(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newPublishCommitClient(t, f.files, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		result, err := next()
		if method == "volume" && err == nil {
			r := result.(reply)
			v := *r.Volume
			v.BeginPrepare = true
			r.Volume = &v
			result = r
		}
		if method == "create_data_with_lease_batch" && err == nil {
			r := result.(reply)
			r.CreateBatchSequence++
			result = r
		}
		return result, err
	})
	items := []CreateBatchItem{{Name: "malformed-a", Size: 4096}, {Name: "malformed-b", Size: 4096}, {Name: "malformed-c", Size: 4096}}
	if files, err := client.CreateDataWithLeaseBatch(f.ctx, 1, items); err == nil || files != nil {
		t.Fatalf("malformed batch files=%v err=%v", files, err)
	}
	if calls.count("create_data_with_lease_batch") != 1 || calls.count("create_data_with_lease") != 0 || calls.count("create_data") != 0 {
		t.Fatalf("malformed batch replayed RPCs=%v", calls.methods)
	}
	for _, item := range items {
		if _, err := f.namespace.LookupAttr(1, item.Name); err != nil {
			t.Fatalf("committed malformed batch lost %q: %v", item.Name, err)
		}
	}
	// Session close owns the committed handles and releases their leases even
	// though the client could not safely decode the successful response.
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateDataWithLeaseBatchLeaseCapacityFallsBackBeforeMutation(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	base := f.files.server.cfg.Leases
	f.files.server.cfg.Leases = batchLeasePlanningFailure{WriterLeases: base, preparedWriterLeases: base.(preparedWriterLeases), err: writerlease.ErrCapacity}
	client, calls := createLeaseClient(t, f.files)
	if !client.HasCreateWithLeaseBatch() {
		t.Fatal("batch capability disappeared for a fallback test double")
	}
	calls.reset()
	items := []CreateBatchItem{{Name: "capacity-a", Size: 1024}, {Name: "capacity-b", Size: 2048}, {Name: "capacity-c", Size: 4096}}
	files, err := client.CreateDataWithLeaseBatch(f.ctx, 1, items)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != len(items) {
		t.Fatalf("capacity fallback returned %d files", len(files))
	}
	if calls.count("create_data_with_lease_batch") != 1 || calls.count("create_data_with_lease") != len(items) || calls.count("create_data") != 0 {
		t.Fatalf("capacity fallback RPCs=%v", calls.methods)
	}
	groups := f.groupSnapshot()
	if len(groups) != len(items) {
		t.Fatalf("capacity fallback groups=%d, want %d scalar create ranges", len(groups), len(items))
	}
	for index, group := range groups {
		if len(group.payloads) != 2 {
			t.Fatalf("capacity fallback group %d payloads=%d", index, len(group.payloads))
		}
	}
	for _, file := range files {
		if err := file.Close(f.ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}

type batchLeasePlanningFailure struct {
	WriterLeases
	preparedWriterLeases
	err error
}

func (b batchLeasePlanningFailure) PrepareAcquireBatch(context.Context, []writerlease.Request) ([]*writerlease.PreparedAcquire, error) {
	return nil, b.err
}

func TestCreateDataWithLeaseBatchFoldedEntryGateUsesRangeAdmission(t *testing.T) {
	var admissions atomic.Int32
	f, gates := foldedEntryGateFixture(t, func(cfg *ServerConfig) {
		cfg.EntryGateFold.CreateLeaseAdmission = func(context.Context) error {
			admissions.Add(1)
			return nil
		}
	})
	client, calls := createLeaseClient(t, f.files)
	calls.reset()
	gates.Store(0)
	items := []CreateBatchItem{{Name: "fold-a", Size: 1024}, {Name: "fold-b", Size: 2048}, {Name: "fold-c", Size: 4096}}
	files, err := client.CreateDataWithLeaseBatch(f.ctx, 1, items)
	if err != nil {
		t.Fatal(err)
	}
	if gates.Load() != 0 || admissions.Load() != 2 {
		t.Fatalf("folded batch entry Gates=%d generation checks=%d", gates.Load(), admissions.Load())
	}
	if calls.count("create_data_with_lease_batch") != 1 || calls.count("create_data_with_lease") != 0 {
		t.Fatalf("folded batch RPCs=%v", calls.methods)
	}
	groups := f.groupSnapshot()
	if len(groups) != 1 || len(groups[0].payloads) != len(items)+1 {
		t.Fatalf("folded batch range=%+v", groups)
	}
	for _, file := range files {
		if err := file.CloseLocal(f.ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateDataWithLeaseBatchFoldedEntryGateStaleProposesNothing(t *testing.T) {
	stale := errors.Join(syscall.ESTALE, errors.New("batch generation changed"))
	for _, failAt := range []int32{1, 2} {
		t.Run(fmt.Sprintf("admission-%d", failAt), func(t *testing.T) {
			var admissions atomic.Int32
			f, gates := foldedEntryGateFixture(t, func(cfg *ServerConfig) {
				cfg.EntryGateFold.CreateLeaseAdmission = func(context.Context) error {
					if admissions.Add(1) == failAt {
						return stale
					}
					return nil
				}
			})
			client, calls := createLeaseClient(t, f.files)
			calls.reset()
			gates.Store(0)
			beforeLast := f.nodes["a"].a.Status().Last
			beforeInode := f.namespace.Snapshot().NextInode
			items := []CreateBatchItem{{Name: "fold-stale-a", Size: 1024}, {Name: "fold-stale-b", Size: 2048}, {Name: "fold-stale-c", Size: 4096}}
			if files, err := client.CreateDataWithLeaseBatch(f.ctx, 1, items); !errors.Is(err, syscall.ESTALE) || files != nil {
				t.Fatalf("stale folded batch files=%v err=%v", files, err)
			}
			if gates.Load() != 0 || admissions.Load() != failAt {
				t.Fatalf("stale folded batch entry Gates=%d generation checks=%d", gates.Load(), admissions.Load())
			}
			if calls.count("create_data_with_lease_batch") != 1 || calls.count("create_data_with_lease") != 0 || calls.count("create_data") != 0 {
				t.Fatalf("stale folded batch RPCs=%v", calls.methods)
			}
			wantInode := beforeInode
			if failAt == 2 {
				// The first admission passed, so the namespace had already reserved
				// one inode per item before the stale second check refused. Those
				// prospective numbers stay skipped; nothing is published or proposed.
				wantInode = beforeInode + uint64(len(items))
			}
			if f.nodes["a"].a.Status().Last != beforeLast || f.namespace.Snapshot().NextInode != wantInode || len(f.groupSnapshot()) != 0 {
				t.Fatal("stale folded batch mutated or proposed")
			}
			f.files.server.mu.Lock()
			recovery := f.files.server.recoveryRequired
			cleanup := len(f.files.server.cleanupSlots)
			f.files.server.mu.Unlock()
			if recovery || cleanup != 0 {
				t.Fatalf("definite folded batch refusal recovery=%t cleanup=%d", recovery, cleanup)
			}
			if err := client.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCreateDataWithLeaseBatchReplyStrictValidation(t *testing.T) {
	items := []CreateBatchItem{{Name: "a", Size: 4096}, {Name: "b", Size: 4096}}
	expires := time.Now().Add(time.Minute)
	entryA := meta.Entry{Inode: 11, Parent: 1, Name: "a", Size: 4096}
	entryB := meta.Entry{Inode: 12, Parent: 1, Name: "b", Size: 4096}
	valid := reply{CreateBatchSequence: 10, CreateBatch: []createBatchItemReply{
		{Handle: "h1", Entry: entryA, Direct: directPlan{GrantFormat: directGrantFormat, ID: "l1", LeaseEpoch: 1, LeaseFence: 1, Version: core.ExternalVersion(entryA), Size: 4096, Expires: expires, RenewAfter: expires.Add(-30 * time.Second)}, Sequence: 11},
		{Handle: "h2", Entry: entryB, Direct: directPlan{GrantFormat: directGrantFormat, ID: "l2", LeaseEpoch: 2, LeaseFence: 1, Version: core.ExternalVersion(entryB), Size: 4096, Expires: expires, RenewAfter: expires.Add(-30 * time.Second)}, Sequence: 12},
	}}
	for name, edit := range map[string]func(*reply){
		"count":            func(r *reply) { r.CreateBatch = r.CreateBatch[:1] },
		"sequence":         func(r *reply) { r.CreateBatch[1].Sequence++ },
		"handle":           func(r *reply) { r.CreateBatch[1].Handle = "" },
		"duplicate-handle": func(r *reply) { r.CreateBatch[1].Handle = r.CreateBatch[0].Handle },
		"entry":            func(r *reply) { r.CreateBatch[1].Entry.Name = "wrong" },
		"plan":             func(r *reply) { r.CreateBatch[1].Direct.ID = "" },
		"epoch":            func(r *reply) { r.CreateBatch[1].Direct.LeaseEpoch = 0 },
		"fence":            func(r *reply) { r.CreateBatch[1].Direct.LeaseFence = 0 },
		"version":          func(r *reply) { r.CreateBatch[1].Direct.Version = "wrong" },
		"renew":            func(r *reply) { r.CreateBatch[1].Direct.RenewAfter = time.Time{} },
	} {
		t.Run(name, func(t *testing.T) {
			candidate := valid
			candidate.CreateBatch = append([]createBatchItemReply(nil), valid.CreateBatch...)
			edit(&candidate)
			if _, err := parseCreateBatchReply(nil, 1, 1, items, candidate); err == nil {
				t.Fatal("malformed batch reply was accepted")
			}
		})
	}
	if files, err := parseCreateBatchReply(nil, 1, 1, items, valid); err != nil || len(files) != len(items) {
		t.Fatalf("valid batch reply files=%d err=%v", len(files), err)
	}
}

func BenchmarkParseCreateBatchReplyCheckedK8(b *testing.B) {
	items := make([]CreateBatchItem, 8)
	results := make([]createBatchItemReply, len(items))
	expires := time.Now().Add(time.Hour)
	for index := range items {
		name := fmt.Sprintf("batch-%d", index)
		items[index] = CreateBatchItem{Name: name, Size: 4096}
		entry := meta.Entry{Inode: uint64(index + 1), Parent: 1, Name: name, Size: 4096}
		results[index] = createBatchItemReply{
			Handle: fmt.Sprintf("handle-%d", index), Entry: entry,
			Direct:   directPlan{GrantFormat: directGrantFormat, ID: fmt.Sprintf("lease-%d", index), LeaseEpoch: uint64(index + 1), LeaseFence: 1, Version: core.ExternalVersion(entry), Size: 4096, Expires: expires, RenewAfter: expires.Add(-time.Minute)},
			Sequence: uint64(index + 2),
		}
	}
	response := reply{CreateBatchSequence: 1, CreateBatch: results}
	b.ReportAllocs()
	b.ResetTimer()
	for index := 0; index < b.N; index++ {
		if _, err := parseCreateBatchReply(nil, 1, 1, items, response); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkValidateCreateBatchItemsK8(b *testing.B) {
	items := make([]CreateBatchItem, 8)
	for index := range items {
		items[index] = CreateBatchItem{Name: fmt.Sprintf("batch-%d", index), Size: 4096}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for index := 0; index < b.N; index++ {
		if err := validateCreateBatchItems(items); err != nil {
			b.Fatal(err)
		}
	}
}

func TestCreateDataWithLeaseBatchProtocolIsStrict(t *testing.T) {
	if _, err := decodeBatchRequest(json.RawMessage(`{"session":"s","items":[{"name":"a","size":1}],"unknown":true}`)); err == nil {
		t.Fatal("unknown create-batch field was accepted")
	}
	if _, err := decodeBatchRequest(json.RawMessage(`{"session":"s","items":[{"name":"a","size":1}]} {}`)); err == nil {
		t.Fatal("multiple create-batch JSON values were accepted")
	}
	if err := validateCreateBatchItems([]CreateBatchItem{{Name: "a", Size: 1}, {Name: "a", Size: 2}}); !errors.Is(err, syscall.EEXIST) {
		t.Fatalf("duplicate batch names error=%v", err)
	}
	for _, count := range []int{0, 9} {
		items := make([]CreateBatchItem, count)
		for index := range items {
			items[index] = CreateBatchItem{Name: string(rune('a' + index)), Size: 1}
		}
		if err := validateCreateBatchItems(items); !errors.Is(err, syscall.EINVAL) {
			t.Fatalf("batch item count %d error=%v", count, err)
		}
	}
	if !mutation("create_data_with_lease_batch") || replayableQuery("create_data_with_lease_batch") {
		t.Fatal("create-with-lease batch was not classified as an unreplayable mutation")
	}
}

func TestCreateDataWithLeaseBatchCapabilityCannotChangeOnReconnect(t *testing.T) {
	f := newReconnectFixture(t, func(v *VolumeInfo, _ *ClientConfig) { v.CreateWithLeaseBatch = true })
	next := *f.volume.Load()
	next.CreateWithLeaseBatch = false
	f.volume.Store(&next)
	f.disconnect()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := f.client.GetAttr(ctx, 1); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("create-with-lease batch downgrade: %v", err)
	}
	if f.client.connectionGeneration() != 1 || !f.client.info.CreateWithLeaseBatch {
		t.Fatal("downgraded batch capability installed as live session")
	}
}
