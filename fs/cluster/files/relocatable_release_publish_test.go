package files

import (
	"bytes"
	"context"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster/writerlease"
)

func relocatableReleaseFixture(t *testing.T, fuse bool) *cdcConsensusFixture {
	t.Helper()
	var fixture *cdcConsensusFixture
	fixture = newConsensusFixtureAtRootWithNativeRange(t, t.TempDir(), true, false, true, true, true, true,
		cdcConsensusNodeHooks{AfterLeaseRegistration: func(id string, n *cdcConsensusNode) {
			if err := n.a.RegisterNativeRangeWALSuffix([]string{"placement", "namespace"}, writerlease.Domain); err != nil {
				t.Errorf("%s mixed range registration: %v", id, err)
			}
		}}, func(cfg *ServerConfig) {
			if !fuse {
				cfg.FusedRelease = func(context.Context, writerlease.Record) ([]byte, bool) { return nil, false }
				cfg.FusedReleaseBatch = func(context.Context, []writerlease.Record) ([]byte, bool) { return nil, false }
				return
			}
			cfg.FusedRelease = func(ctx context.Context, record writerlease.Record) ([]byte, bool) {
				if !fixture.nodes["a"].a.RelocatableReleaseReady(ctx) {
					return nil, false
				}
				payload, err := writerlease.RelocatableReleasePayload(record)
				if err != nil {
					return nil, false
				}
				return payload, true
			}
			cfg.FusedReleaseBatch = func(ctx context.Context, records []writerlease.Record) ([]byte, bool) {
				if !fixture.nodes["a"].a.RelocatableReleaseBatchReady(ctx) {
					return nil, false
				}
				payload, err := writerlease.RelocatableReleaseBatchPayload(records)
				if err != nil {
					return nil, false
				}
				return payload, true
			}
		})
	return fixture
}

func assertFusedReleaseGroup(t *testing.T, f *cdcConsensusFixture, group cdcConsensusGroup, wantPayloads int) {
	t.Helper()
	if len(group.payloads) != wantPayloads {
		t.Fatalf("final range payloads=%d want=%d", len(group.payloads), wantPayloads)
	}
	status := f.nodes["a"].a.Status()
	if status.DomainApplied[writerlease.Domain] != group.last {
		t.Fatalf("writerlease domain applied=%d want final range tail=%d status=%+v", status.DomainApplied[writerlease.Domain], group.last, status)
	}
	if active := f.nodes["a"].leases.Snapshot(); len(active) != 0 {
		t.Fatalf("fused releases left active leases: %+v", active)
	}
	if len(f.files.server.leases) != 0 {
		t.Fatalf("fused releases left local leases: %d", len(f.files.server.leases))
	}
	if len(f.files.server.cleanupSlots) != 0 {
		t.Fatalf("fused releases leaked %d cleanup permits", len(f.files.server.cleanupSlots))
	}
}

func TestWholeFilePublishFusesRelocatableRelease(t *testing.T) {
	f := relocatableReleaseFixture(t, true)
	client, _ := newWholeFileClient(t, f.files, false, nil)
	body := bytes.Repeat([]byte("f"), 4096)
	result, err := client.CreateDataWriteClose(f.ctx, 1, "fused-release", body)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Closed || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined || result.File == nil || result.Object == nil {
		t.Fatalf("fused close result=%+v", result)
	}
	groups := f.groupSnapshot()
	if len(groups) != 2 {
		t.Fatalf("create/final ranges=%d want 2", len(groups))
	}
	assertFusedReleaseGroup(t, f, groups[1], 3)
	publishCommitReadback(t, f.files, result.File.Inode(), body)
}

func TestWholeFilePublishBatchFusesRelocatableReleases(t *testing.T) {
	f := relocatableReleaseFixture(t, true)
	client, _ := newWholeFileClient(t, f.files, false, nil)
	items := []WholeFileWriteItem{
		{Name: "fused-batch-a", Body: bytes.Repeat([]byte("a"), 4096)},
		{Name: "fused-batch-b", Body: bytes.Repeat([]byte("b"), 4096)},
		{Name: "fused-batch-c", Body: bytes.Repeat([]byte("c"), 4096)},
	}
	results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, items)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != len(items) {
		t.Fatalf("results=%d want=%d", len(results), len(items))
	}
	for index, result := range results {
		if !result.Closed || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined || result.File == nil || result.Object == nil {
			t.Fatalf("fused batch result %d=%+v", index, result)
		}
	}
	groups := f.groupSnapshot()
	if len(groups) != 2 {
		t.Fatalf("create/final ranges=%d want 2", len(groups))
	}
	assertFusedReleaseGroup(t, f, groups[1], len(items)+2)
	for index, result := range results {
		publishCommitReadback(t, f.files, result.File.Inode(), items[index].Body)
	}
}

func TestWholeFilePublishBatchFallsBackToPerLeaseReleaseWithoutBatchCapability(t *testing.T) {
	f := relocatableReleaseFixture(t, true)
	f.files.server.cfg.FusedReleaseBatch = nil
	client, _ := newWholeFileClient(t, f.files, false, nil)
	items := []WholeFileWriteItem{
		{Name: "fallback-batch-a", Body: bytes.Repeat([]byte("a"), 4096)},
		{Name: "fallback-batch-b", Body: bytes.Repeat([]byte("b"), 4096)},
		{Name: "fallback-batch-c", Body: bytes.Repeat([]byte("c"), 4096)},
	}
	results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, items)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != len(items) {
		t.Fatalf("results=%d want=%d", len(results), len(items))
	}
	for _, result := range results {
		if !result.Closed || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined {
			t.Fatalf("fallback batch result=%+v", result)
		}
	}
	groups := f.groupSnapshot()
	if len(groups) != 2 {
		t.Fatalf("create/final ranges=%d want 2", len(groups))
	}
	assertFusedReleaseGroup(t, f, groups[1], 2*len(items)+1)
}

func TestWholeFilePublishFallsBackWithoutReleaseCapability(t *testing.T) {
	f := relocatableReleaseFixture(t, false)
	client, _ := newWholeFileClient(t, f.files, false, nil)
	body := bytes.Repeat([]byte("b"), 4096)
	result, err := client.CreateDataWriteClose(f.ctx, 1, "unfused-release", body)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Closed || result.Outcome != WholeFileCloseDurableClosed || result.File == nil || result.Object == nil {
		t.Fatalf("fallback close result=%+v", result)
	}
	groups := f.groupSnapshot()
	if len(groups) < 2 {
		t.Fatalf("create/final ranges=%d want at least 2", len(groups))
	}
	final := groups[1]
	if len(final.payloads) != 2 {
		t.Fatalf("unfused final range payloads=%d want placement+namespace=2", len(final.payloads))
	}
	if status := f.nodes["a"].a.Status(); status.DomainApplied[writerlease.Domain] == final.last {
		t.Fatalf("unfused final range advanced writerlease at its tail: %+v", status)
	}
	publishCommitReadback(t, f.files, result.File.Inode(), body)
}
