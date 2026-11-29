package files

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// Publication is deliberately completed before changing durable ownership,
// the accepted inode version, or the actual plan deadline. The separate original
// mapping admission must still reject. The fixture uses three real weighted
// voters and three Local Data servers in one process, not a power-loss test.
func TestDirectPublishBatchPreservesNativeAdmissionAfterPublication(t *testing.T) {
	for _, scenario := range []string{"fenced", "CAS", "expired"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			fixture := newCDCConsensusFixture(t, true)
			client, calls := newPublishCommitClient(t, fixture.files, false, nil)
			remote := publishCommitFile(t, client, "batch-native-admission")
			t.Cleanup(func() {
				cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := remote.CloseLocal(cleanup); err != nil && !errors.Is(err, syscall.EIO) {
					t.Error(err)
				}
			})
			baseline := publicationBatchBody(64 << 10)
			if n, err := remote.WriteAt(ctx, baseline, 0); err != nil || n != len(baseline) {
				t.Fatalf("baseline write: n=%d err=%v", n, err)
			}
			if scenario == "expired" {
				fixture.files.server.mu.Lock()
				fixture.files.server.cfg.PlanTTL = 2 * time.Second
				fixture.files.server.mu.Unlock()
			}
			calls.reset()
			begun, err := remote.call(ctx, "direct.begin", request{Offset: int64(len(baseline)), Size: int64(len(baseline))})
			if err != nil || begun.Direct == nil {
				t.Fatalf("begin extension: %v", err)
			}
			plan := *begun.Direct
			candidate := append([]byte(nil), baseline...)
			for i := range candidate {
				candidate[i] ^= 0x5a
			}
			reference, err := remote.uploadWindow(ctx, &plan, candidate, int64(len(baseline)))
			if err != nil {
				t.Fatalf("complete batch publication before rejection: %v", err)
			}
			leaves, err := chunk.LeafRefs(reference.ref())
			if err != nil || len(leaves) < 2 || reference.ref().Codec != chunk.CDCCodec {
				t.Fatalf("candidate is not a genuine multi-leaf CDC manifest: leaves=%d err=%v", len(leaves), err)
			}
			if calls.count("direct.publish_batch") != 1 || calls.count("direct.publish") != 0 || calls.count("direct.commit") != 0 {
				t.Fatalf("unexpected pre-admission lane: batch=%d scalar=%d mapping=%d", calls.count("direct.publish_batch"), calls.count("direct.publish"), calls.count("direct.commit"))
			}
			expected, err := fixture.namespace.Get(remote.Inode())
			if err != nil || expected.Size != int64(len(baseline)) {
				t.Fatalf("publication prematurely changed EOF: %+v err=%v", expected, err)
			}
			leader := fixture.nodes["a"]
			switch scenario {
			case "fenced":
				if _, err := leader.leases.FenceAll(ctx, "batch published before native admission"); err != nil {
					t.Fatal(err)
				}
			case "CAS":
				mode := uint32(0640)
				if _, err := fixture.namespace.UpdateAttributes(ctx, remote.Inode(), meta.AttributeUpdate{Mode: &mode}); err != nil {
					t.Fatal(err)
				}
				expected, err = fixture.namespace.Get(remote.Inode())
				if err != nil {
					t.Fatal(err)
				}
			case "expired":
				timer := time.NewTimer(time.Until(plan.Expires) + 20*time.Millisecond)
				defer timer.Stop()
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-timer.C:
				}
			}
			beforeNamespace := leader.a.Status().DomainApplied["namespace"]
			response, commitErr := remote.call(ctx, "direct.commit", request{Lease: plan.ID, Reference: reference})
			if commitErr == nil {
				t.Fatal("completed publication bypassed final mapping admission")
			}
			if scenario == "fenced" && (!errors.Is(commitErr, syscall.ESTALE) || !strings.Contains(response.Message, writerlease.ErrStale.Error())) {
				t.Fatalf("durable fencing cause was lost: %+v %v", response, commitErr)
			}
			if scenario == "CAS" && !strings.Contains(response.Message, "external file version conflict") {
				t.Fatalf("accepted inode version conflict was lost: %+v %v", response, commitErr)
			}
			if scenario == "expired" && !errors.Is(commitErr, syscall.ESTALE) {
				t.Fatalf("expired plan was not stale: %+v %v", response, commitErr)
			}
			after, err := fixture.namespace.Get(remote.Inode())
			if err != nil || core.ExternalVersion(after) != core.ExternalVersion(expected) {
				t.Fatalf("rejected mapping changed the accepted inode: before=%+v after=%+v err=%v", expected, after, err)
			}
			if leader.a.Status().DomainApplied["namespace"] != beforeNamespace {
				t.Fatal("rejected mapping advanced native namespace watermark")
			}
			canonical := make(map[chunk.Ref]bool, len(leaves))
			for _, ref := range leaves {
				key, err := chunk.Key(ref.Hash)
				if err != nil {
					t.Fatal(err)
				}
				for id, node := range fixture.nodes {
					record, err := node.store.Lookup(ctx, key)
					if err != nil || record.Reference() != ref {
						t.Fatalf("node %s lost confirmed publication after mapping rejection: %+v err=%v", id, record, err)
					}
				}
				canonical[ref] = true
			}
			if scenario != "expired" {
				fixture.files.server.mu.Lock()
				lease := fixture.files.server.leases[plan.ID]
				retained := lease != nil && len(lease.objects) == len(leaves)
				if lease != nil {
					for _, object := range lease.objects {
						retained = retained && object.published && canonical[object.ref]
					}
				}
				fixture.files.server.mu.Unlock()
				if !retained {
					t.Fatal("failed final commit dropped the live plan or part of its confirmed page")
				}
				if _, err := remote.call(ctx, "direct.abort", request{Lease: plan.ID}); err != nil {
					t.Fatal(err)
				}
			}
			got := make([]byte, len(baseline))
			if n, err := remote.ReadAt(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, baseline) {
				t.Fatalf("baseline changed after refused extension: n=%d err=%v", n, err)
			}
		})
	}
}
