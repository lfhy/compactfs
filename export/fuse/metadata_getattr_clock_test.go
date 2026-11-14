package fuse

import (
	"sync/atomic"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestExclusiveMetadataClockReadBeginsInsideMutation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		query   uint64
		generic bool
		want    time.Duration
	}{
		{"same-parent", 17, false, 0},
		{"collision", 17 + 256, false, 0},
		{"unrelated-parent", 18, false, time.Hour},
		{"generic-empty-ids", 18, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			delegate := &scopeReplyRaw{RawFileSystem: gofuse.NewDefaultRawFileSystem()}
			_, raw, jobs := newScopeRaw(t, delegate)
			mutationGate, readGate := jobs.gate(), jobs.gate()
			delegate.mutate = func(string, uint64) gofuse.Status { return mutationGate.hold() }
			delegate.getattr = func(in *gofuse.GetAttrIn, _ *gofuse.AttrOut) gofuse.Status {
				if in.Unique == 101 {
					return readGate.hold()
				}
				return gofuse.OK
			}
			mutation := jobs.start(func() gofuse.Status {
				if tc.generic {
					// An ordinary cached write has no explicit fence IDs, but
					// still opens the generic mutation interval.
					_, status := raw.Write(nil, &gofuse.WriteIn{InHeader: gofuse.InHeader{NodeId: 17}}, []byte("x"))
					return status
				}
				return scopeCreate(raw, 17)
			})
			waitScopeGate(t, mutationGate)
			var out gofuse.AttrOut
			read := jobs.start(func() gofuse.Status {
				return raw.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: tc.query, Unique: 101}}, &out)
			})
			waitScopeGate(t, readGate)
			// The scalar stamp was acquired after begin. End must advance
			// the relevant domain too, or this old snapshot would gain a lease.
			mutationGate.release()
			waitScopeJob(t, mutation)
			readGate.release()
			waitScopeJob(t, read)
			if out.Timeout() != tc.want {
				t.Fatalf("read began during mutation and ended after it: ttl=%v want=%v", out.Timeout(), tc.want)
			}
			if fresh := scopeGetAttr(t, raw, tc.query); fresh.Timeout() != time.Hour {
				t.Fatalf("fresh post-mutation reply lost lease: %v", fresh.Timeout())
			}
		})
	}
}

func TestExclusiveMetadataClockEachPhaseAdvancesRelevantDomain(t *testing.T) {
	delegate := &scopeReplyRaw{RawFileSystem: gofuse.NewDefaultRawFileSystem()}
	_, raw, _ := newScopeRaw(t, delegate)
	c := raw.metadataCache
	before := c.getAttrStamp()
	var during uint64
	func() {
		if status := c.beginCreate(17); status != gofuse.OK {
			t.Fatal(status)
		}
		defer c.endCreate(17)
		during = c.getAttrStamp()
		if during <= before || c.validGetAttr(17, during) || c.validGetAttr(17, before) {
			t.Fatal("begin did not advance the clock and reject the active parent")
		}
		if !c.validGetAttr(18, before) || !c.validGetAttr(18, during) {
			t.Fatal("an unrelated active stripe revoked a valid lease")
		}
	}()
	after := c.getAttrStamp()
	if after <= during || c.validGetAttr(17, during) || !c.validGetAttr(17, after) || !c.validGetAttr(18, before) {
		t.Fatal("end did not reject the inside-interval stamp while preserving unrelated leases")
	}
	var genericDuring uint64
	func() {
		if status := c.begin(); status != gofuse.OK {
			t.Fatal(status)
		}
		defer c.end()
		genericDuring = c.getAttrStamp()
		if genericDuring <= after || c.validGetAttr(17, genericDuring) || c.validGetAttr(18, genericDuring) {
			t.Fatal("empty-ID generic begin did not reject every scope")
		}
	}()
	fresh := c.getAttrStamp()
	if fresh <= genericDuring || c.validGetAttr(17, genericDuring) || c.validGetAttr(18, after) || !c.validGetAttr(18, fresh) {
		t.Fatal("generic end did not invalidate old stamps in every scope")
	}
}

func TestExclusiveMetadataClockExhaustionKeepsAllRawRepliesConservative(t *testing.T) {
	for _, cause := range []string{"scoped-create", "generic-empty-ids", "failed-prefence"} {
		t.Run(cause, func(t *testing.T) {
			delegate := &scopeReplyRaw{RawFileSystem: gofuse.NewDefaultRawFileSystem()}
			root, raw, _ := newScopeRaw(t, delegate)
			if _, err := root.FS.Create(t.Context(), 1, "entry", meta.KindFile, 0600, 0, 0); err != nil {
				t.Fatal(err)
			}
			c := raw.metadataCache
			c.mu.Lock()
			c.epoch = ^uint64(0) - 2
			c.mu.Unlock()
			if status := scopeCreate(raw, 17); status != gofuse.OK {
				t.Fatal(status)
			}
			atMax := c.getAttrStamp()
			legacyAtMax := c.replyStamp()
			if atMax != ^uint64(0) || !c.validGetAttr(17, atMax) || !c.validReply(legacyAtMax) {
				t.Fatal("reaching MaxUint64 without a further advance must remain valid")
			}
			if out := scopeGetAttr(t, raw, 18); out.Timeout() != time.Hour {
				t.Fatal("MaxUint64 alone prematurely disabled leases")
			}
			var rejectedDelegateCalls atomic.Uint32
			if cause == "failed-prefence" {
				delegate.mutate = func(string, uint64) gofuse.Status { rejectedDelegateCalls.Add(1); return gofuse.OK }
				c.notify = func(uint64, int64, int64) gofuse.Status { return gofuse.EIO }
				if status := scopeCreate(raw, 17); status != gofuse.EIO || rejectedDelegateCalls.Load() != 0 {
					t.Fatalf("failed prefence reached delegate or changed status: %v calls=%d", status, rejectedDelegateCalls.Load())
				}
				c.notify = func(uint64, int64, int64) gofuse.Status { return gofuse.OK }
			} else if cause == "generic-empty-ids" {
				if _, status := raw.Write(nil, &gofuse.WriteIn{InHeader: gofuse.InHeader{NodeId: 17}}, []byte("x")); status != gofuse.OK {
					t.Fatal(status)
				}
			} else if status := scopeCreate(raw, 17); status != gofuse.OK {
				t.Fatal(status)
			}
			// More successful mutations cannot reset exhaustion or wrap the
			// clock; failed begin already balanced its own interval exactly once.
			if status := scopeCreate(raw, 18); status != gofuse.OK {
				t.Fatal(status)
			}
			c.mu.Lock()
			balanced := c.active == 0 && c.genericAttr.active == 0 && c.attrStripes[17].active == 0 && c.attrStripes[18].active == 0
			sticky := c.clockExhausted && c.epoch == ^uint64(0)
			c.mu.Unlock()
			if !balanced || !sticky || c.validReply(legacyAtMax) || c.validReply(c.replyStamp()) || c.validGetAttr(18, c.getAttrStamp()) {
				t.Fatalf("exhaustion was not permanent and balanced: balanced=%v sticky=%v", balanced, sticky)
			}
			for _, id := range []uint64{17, 18, 17 + 256} {
				if out := scopeGetAttr(t, raw, id); out.Timeout() != 0 {
					t.Fatalf("exhausted GETATTR leased node %d", id)
				}
			}
			var lookup gofuse.EntryOut
			if status := raw.Lookup(nil, &gofuse.InHeader{NodeId: 41}, "entry", &lookup); status != gofuse.OK || lookup.AttrTimeout() != 0 || lookup.EntryTimeout() != time.Hour {
				t.Fatalf("exhausted Lookup changed status/dentry policy or leased attrs: %v %+v", status, lookup)
			}
			raw.dirs[55] = &rawDirectory{nodeID: 41, handle: directoryHandle{node: root}}
			defer raw.ReleaseDir(&gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: 41}, Fh: 55})
			list := gofuse.NewDirEntryList(make([]byte, 4096), 0)
			if status := raw.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: 41}, Fh: 55}, list); status != gofuse.OK {
				t.Fatal(status)
			}
			entries, attrs, err := gofuse.ParseDirLookupEntries(list.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for i, entry := range entries {
				if entry.Name == "entry" {
					found = true
					if attrs[i].AttrTimeout() != 0 || attrs[i].EntryTimeout() != time.Hour {
						t.Fatal("exhausted internal PLUS Lookup leased attributes or cleared dentry TTL")
					}
				}
			}
			if !found {
				t.Fatal("PLUS did not exercise its real-entry Lookup")
			}
		})
	}
}

func TestExclusiveMetadataClockOverflowOnEnd(t *testing.T) {
	_, raw, _ := newScopeRaw(t, &scopeReplyRaw{RawFileSystem: gofuse.NewDefaultRawFileSystem()})
	c := raw.metadataCache
	c.mu.Lock()
	c.epoch = ^uint64(0) - 1
	c.mu.Unlock()
	func() {
		if status := c.beginCreate(17); status != gofuse.OK {
			t.Fatal(status)
		}
		defer c.endCreate(17)
		if c.getAttrStamp() != ^uint64(0) || !c.validGetAttr(18, c.getAttrStamp()) {
			t.Fatal("begin reaching MaxUint64 must still permit an unrelated scope")
		}
	}()
	if c.validGetAttr(18, c.getAttrStamp()) || c.validReply(c.replyStamp()) {
		t.Fatal("end advancing past MaxUint64 failed to permanently revoke leases")
	}
}
