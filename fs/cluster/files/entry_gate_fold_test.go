package files

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
)

func foldedEntryGateFixture(t *testing.T, configure func(*ServerConfig)) (*cdcConsensusFixture, *atomic.Int32) {
	t.Helper()
	gates := &atomic.Int32{}
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		base := cfg.Gate
		cfg.Gate = func(ctx context.Context) error {
			gates.Add(1)
			return base(ctx)
		}
		if configure != nil {
			configure(cfg)
		}
	})
	return f, gates
}

func TestCreateLeaseEntryGateFoldRejectsStaleBeforeReservation(t *testing.T) {
	var admissions atomic.Int32
	stale := errors.Join(syscall.ESTALE, errors.New("captured Files generation changed"))
	f, gates := foldedEntryGateFixture(t, func(cfg *ServerConfig) {
		cfg.EntryGateFold.CreateLeaseAdmission = func(context.Context) error {
			admissions.Add(1)
			return stale
		}
	})
	client, calls := createLeaseClient(t, f.files)
	calls.reset()
	gates.Store(0)
	beforeLast := f.nodes["a"].a.Status().Last
	beforeInode := f.namespace.Snapshot().NextInode
	if _, err := client.CreateDataWithLease(f.ctx, 1, "fold-stale-create", 64<<10); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("stale folded create error=%v", err)
	}
	if admissions.Load() != 1 || gates.Load() != 0 {
		t.Fatalf("stale folded create admissions=%d entry Gates=%d", admissions.Load(), gates.Load())
	}
	if calls.count("create_data_with_lease") != 1 || calls.count("create_data") != 0 {
		t.Fatalf("stale folded create RPCs=%v", calls.methods)
	}
	if after := f.nodes["a"].a.Status().Last; after != beforeLast {
		t.Fatalf("stale create allocated Authority sequence %d -> %d", beforeLast, after)
	}
	if after := f.namespace.Snapshot().NextInode; after != beforeInode {
		t.Fatalf("stale create allocated inode %d -> %d", beforeInode, after)
	}
	if groups := f.groupSnapshot(); len(groups) != 0 {
		t.Fatalf("stale create proposed %d ranges", len(groups))
	}
	if _, err := f.namespace.LookupAttr(1, "fold-stale-create"); err == nil {
		t.Fatalf("stale create published a name: %v", err)
	}
	listed, err := f.nodes["a"].leases.List(f.ctx, writerlease.Selector{SessionID: client.session}, 16)
	if err != nil || len(listed.Leases) != 0 {
		t.Fatalf("stale create published a lease: %+v err=%v", listed, err)
	}
	f.files.server.mu.Lock()
	recovery, cleanup := f.files.server.recoveryRequired, len(f.files.server.cleanupSlots)
	f.files.server.mu.Unlock()
	if recovery || cleanup != 0 {
		t.Fatalf("definite stale refusal installed recovery=%t cleanup=%d", recovery, cleanup)
	}
}

func TestCreateLeaseEntryGateFoldRechecksBeforeProposal(t *testing.T) {
	var admissions atomic.Int32
	stale := errors.Join(syscall.ESTALE, errors.New("generation changed after create preparation"))
	f, gates := foldedEntryGateFixture(t, func(cfg *ServerConfig) {
		cfg.EntryGateFold.CreateLeaseAdmission = func(context.Context) error {
			if admissions.Add(1) == 2 {
				return stale
			}
			return nil
		}
	})
	client, _ := createLeaseClient(t, f.files)
	gates.Store(0)
	beforeLast := f.nodes["a"].a.Status().Last
	if _, err := client.CreateDataWithLease(f.ctx, 1, "fold-change-create", 64<<10); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("in-range stale create error=%v", err)
	}
	if admissions.Load() != 2 || gates.Load() != 0 {
		t.Fatalf("in-range create admissions=%d entry Gates=%d", admissions.Load(), gates.Load())
	}
	if after := f.nodes["a"].a.Status().Last; after != beforeLast {
		t.Fatalf("in-range stale create allocated Authority sequence %d -> %d", beforeLast, after)
	}
	if groups := f.groupSnapshot(); len(groups) != 0 {
		t.Fatalf("in-range stale create proposed %d ranges", len(groups))
	}
	if _, err := f.namespace.LookupAttr(1, "fold-change-create"); err == nil {
		t.Fatal("in-range stale create published a name")
	}
	listed, err := f.nodes["a"].leases.List(f.ctx, writerlease.Selector{SessionID: client.session}, 16)
	if err != nil || len(listed.Leases) != 0 {
		t.Fatalf("in-range stale create published a lease: %+v err=%v", listed, err)
	}
	f.files.server.mu.Lock()
	recovery := f.files.server.recoveryRequired
	f.files.server.mu.Unlock()
	if recovery {
		t.Fatal("pre-index stale refusal installed the indeterminate recovery barrier")
	}
}

func TestCreateLeaseEntryGateFoldStillUsesOneTwoPayloadRange(t *testing.T) {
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
	created, err := client.CreateDataWithLease(f.ctx, 1, "fold-success-create", 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	remote := created.(*File)
	if gates.Load() != 0 || admissions.Load() != 2 {
		t.Fatalf("successful folded create entry Gates=%d generation checks=%d", gates.Load(), admissions.Load())
	}
	groups := f.groupSnapshot()
	if len(groups) != 1 || groups[0].raftTx != 2 || len(groups[0].payloads) != 2 {
		t.Fatalf("folded create changed the ordered range: %+v", groups)
	}
	if remote.createPlan == nil || remote.createPlan.ID == "" {
		t.Fatal("folded create lost its first-write lease plan")
	}
}

func TestWholeFileFinalEntryGateFoldUsesStrictRangeAdmission(t *testing.T) {
	var admissions atomic.Int32
	f, gates := foldedEntryGateFixture(t, func(cfg *ServerConfig) {
		cfg.DirectCommitAdmission = func(context.Context) error {
			admissions.Add(1)
			return nil
		}
		cfg.EntryGateFold.PublishCommitClose = true
	})
	client, _ := newWholeFileClient(t, f.files, false, nil)
	body := bytes.Repeat([]byte("folded-final"), 4096)
	file, prepared := wholeFilePrepare(t, client, "folded-final", body)
	gates.Store(0)
	admissions.Store(0)
	before := f.nodes["a"].a.Status().Last
	beforeRanges := len(f.groupSnapshot())
	ack, err := file.call(f.ctx, "direct.publish_commit_close", request{Lease: prepared.plan.ID, ObjectID: prepared.object.ID, Receipts: prepared.receipts})
	if err != nil || ack.WholeFileStatus != wholeFileDurableClosed {
		t.Fatalf("folded final ack=%+v err=%v", ack, err)
	}
	if gates.Load() != 0 || admissions.Load() != 1 {
		t.Fatalf("folded final entry Gates=%d strict admissions=%d", gates.Load(), admissions.Load())
	}
	if after := f.nodes["a"].a.Status().Last; after <= before {
		t.Fatalf("folded final did not use its ordered mapping range: %d -> %d", before, after)
	}
	groups := f.groupSnapshot()
	if len(groups) != beforeRanges+1 {
		t.Fatalf("folded final changed ordered-range count: %d -> %d", beforeRanges, len(groups))
	}
	finalRange := groups[len(groups)-1]
	if finalRange.raftTx != 2 || len(finalRange.payloads) != 2 {
		t.Fatalf("folded final ordered range=%+v", finalRange)
	}
	publishCommitReadback(t, f.files, file.Inode(), body)
}

func TestWholeFileFinalEntryGateFoldStaleAdmissionProposesNothing(t *testing.T) {
	var admissions atomic.Int32
	stale := errors.Join(syscall.ESTALE, errors.New("final generation changed"))
	f, gates := foldedEntryGateFixture(t, func(cfg *ServerConfig) {
		cfg.DirectCommitAdmission = func(context.Context) error {
			admissions.Add(1)
			return stale
		}
		cfg.EntryGateFold.PublishCommitClose = true
	})
	client, _ := newWholeFileClient(t, f.files, false, nil)
	body := bytes.Repeat([]byte("stale-final"), 512)
	file, prepared := wholeFilePrepare(t, client, "stale-final", body)
	gates.Store(0)
	admissions.Store(0)
	before := f.nodes["a"].a.Status().Last
	ranges := len(f.groupSnapshot())
	ack, err := file.call(f.ctx, "direct.publish_commit_close", request{Lease: prepared.plan.ID, ObjectID: prepared.object.ID, Receipts: prepared.receipts})
	if !errors.Is(err, syscall.ESTALE) || ack.WholeFileStatus != wholeFileRejected {
		t.Fatalf("stale final ack=%+v err=%v", ack, err)
	}
	if gates.Load() != 0 || admissions.Load() != 1 {
		t.Fatalf("stale final entry Gates=%d strict admissions=%d", gates.Load(), admissions.Load())
	}
	if after := f.nodes["a"].a.Status().Last; after != before {
		t.Fatalf("stale final allocated Authority sequence %d -> %d", before, after)
	}
	if after := len(f.groupSnapshot()); after != ranges {
		t.Fatalf("stale final proposed %d new ranges", after-ranges)
	}
	entry, err := f.namespace.Get(file.Inode())
	if err != nil || len(entry.Chunks) != 0 {
		t.Fatalf("stale final changed the mapping: %+v err=%v", entry, err)
	}
	if _, err := f.files.server.cfg.Store.ResolveChunkReference(f.ctx, chunk.Hash(body), int64(len(body))); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("stale final published placement: %v", err)
	}
}

func TestWholeFileFinalEntryGateFoldCanonicalStillUsesStrictAdmission(t *testing.T) {
	var admissions atomic.Int32
	var reject atomic.Bool
	stale := errors.Join(syscall.ESTALE, errors.New("canonical final generation changed"))
	f, gates := foldedEntryGateFixture(t, func(cfg *ServerConfig) {
		cfg.DirectCommitAdmission = func(context.Context) error {
			admissions.Add(1)
			if reject.Load() {
				return stale
			}
			return nil
		}
		cfg.EntryGateFold.PublishCommitClose = true
	})
	client, _ := newWholeFileClient(t, f.files, false, nil)
	body := bytes.Repeat([]byte("canonical-fold"), 512)
	seed, err := client.CreateDataWriteClose(f.ctx, 1, "canonical-fold-seed", body)
	if err != nil || seed.Outcome != WholeFileCloseDurableClosed {
		t.Fatalf("canonical seed result=%+v err=%v", seed, err)
	}
	file, prepared := wholeFilePrepare(t, client, "canonical-fold-final", body)
	if !prepared.object.Existing {
		t.Fatal("canonical final fixture did not hit an existing object")
	}
	reject.Store(true)
	gates.Store(0)
	admissions.Store(0)
	before := f.nodes["a"].a.Status().Last
	ack, err := file.call(f.ctx, "direct.publish_commit_close", request{Lease: prepared.plan.ID, ObjectID: prepared.object.ID})
	if !errors.Is(err, syscall.ESTALE) || ack.WholeFileStatus != wholeFileOutcomeUnknown {
		t.Fatalf("canonical stale final ack=%+v err=%v", ack, err)
	}
	if gates.Load() != 0 || admissions.Load() != 1 {
		t.Fatalf("canonical stale final entry Gates=%d strict admissions=%d", gates.Load(), admissions.Load())
	}
	if after := f.nodes["a"].a.Status().Last; after != before {
		t.Fatalf("canonical stale final allocated Authority sequence %d -> %d", before, after)
	}
	entry, err := f.namespace.Get(file.Inode())
	if err != nil || len(entry.Chunks) != 0 {
		t.Fatalf("canonical stale final changed the mapping: %+v err=%v", entry, err)
	}
}

func TestEntryGateFoldIsLimitedToConfiguredWholeFileMethods(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	base := f.files.server.cfg
	base.DirectCommitAdmission = func(context.Context) error { return nil }
	base.EntryGateFold.CreateLeaseAdmission = func(context.Context) error { return nil }
	base.EntryGateFold.PublishCommitClose = true
	server := &Server{cfg: base}
	for _, method := range []string{"create_data_with_lease", "create_data_with_lease_batch", "direct.publish_commit_close"} {
		if !server.entryGateFolded(method) {
			t.Fatalf("configured method %s retained the entry Gate", method)
		}
	}
	for _, method := range []string{"direct.create_data_with_lease_begin_prepare", "direct.publish_commit", "direct.begin_prepare", "direct.commit", "create_data", "file.sync", "volume"} {
		if server.entryGateFolded(method) {
			t.Fatalf("unrelated method %s skipped its entry Gate", method)
		}
	}
	base.EntryGateFold = EntryGateFold{}
	server.cfg = base
	for _, method := range []string{"create_data_with_lease", "create_data_with_lease_batch", "direct.publish_commit_close"} {
		if server.entryGateFolded(method) {
			t.Fatalf("unconfigured method %s skipped its entry Gate", method)
		}
	}
}
