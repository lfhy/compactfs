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

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/utils/raft"
)

// This is an authenticated Files/RF3 RPC regression with one real weighted
// voter and an offline zero-weight observer. The observer's higher-term vote
// forces a genuine step-down/re-election without supplying quorum or invoking
// FenceAll. It is not a cross-process or cross-host network qualification.
func TestDirectPublishCommitRejectsRetiredServiceBeforeReplacementFence(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	const reason = "retired Files service generation"
	var admissions atomic.Int32
	f := newPublishCommitAdmissionFixtureConfigured(t, func(config *raft.Config) {
		config.Members = append(config.Members, raft.Member{ID: "observer"})
		config.Call = func(context.Context, string, raft.Request) (raft.Response, error) {
			return raft.Response{}, errors.New("test observer is offline")
		}
	}, func(config *ServerConfig, authority *cm.Authority) {
		bound := authority.Status()
		config.RequireDurableLeases = true
		config.DirectCommitAdmission = func(call context.Context) error {
			admissions.Add(1)
			if err := call.Err(); err != nil {
				return err
			}
			now := authority.Status() // Already in Transact prepare; no recursive barrier.
			if now.Active && now.Term == bound.Term && now.Activation == bound.Activation {
				return nil
			}
			return fmt.Errorf("%w: %s: bound term=%d activation=%d, current term=%d activation=%d active=%t", syscall.ESTALE, reason, bound.Term, bound.Activation, now.Term, now.Activation, now.Active)
		}
	})
	initial := f.authority.Status()
	if !initial.Active || initial.Term == 0 || initial.Activation == 0 {
		t.Fatalf("fixture has no active service generation: %+v", initial)
	}
	opened, err := f.files.client.CreateData(ctx, 1, "retired-generation", 0)
	if err != nil {
		t.Fatal(err)
	}
	remote := opened.(*File)
	baseline := bytes.Repeat([]byte{'b'}, 4096)
	if _, err := remote.WriteAt(ctx, baseline, 0); err != nil {
		t.Fatal(err)
	}
	before, err := f.namespace.Get(remote.Inode())
	if err != nil {
		t.Fatal(err)
	}
	beforeNamespace := f.authority.Status().DomainApplied["namespace"]
	begin, err := remote.call(ctx, "direct.begin", request{Offset: int64(len(baseline)), Size: int64(len(baseline))})
	if err != nil || begin.Direct == nil {
		t.Fatalf("begin: reply=%+v err=%v", begin, err)
	}
	plan := *begin.Direct
	candidate := append(append([]byte(nil), baseline...), bytes.Repeat([]byte{'n'}, len(baseline))...)
	object, receipts, err := remote.uploadLeaf(ctx, &plan, candidate, chunk.Hash(candidate), directObject{})
	if err != nil || object.Existing {
		t.Fatalf("fresh real RF3 upload: existing=%t err=%v", object.Existing, err)
	}
	f.files.server.mu.Lock()
	local := f.files.server.leases[plan.ID]
	if local == nil || local.durable == nil || local.objects[object.ID] == nil {
		f.files.server.mu.Unlock()
		t.Fatal("original local plan, upload and durable lease must remain present")
	}
	durable := *local.durable
	f.files.server.mu.Unlock()
	listedBefore, err := f.leases.List(ctx, writerlease.Selector{SessionID: durable.SessionID}, 32)
	if err != nil || len(listedBefore.Leases) != 1 || listedBefore.Leases[0].ID != durable.ID || listedBefore.Fence != durable.Fence {
		t.Fatalf("pre-transition lease inventory: %+v err=%v", listedBefore, err)
	}
	type transitionEvidence struct {
		status cm.Status
		leases writerlease.ListResult
		err    error
	}
	transition := make(chan transitionEvidence, 1)
	f.afterNextPublish(func(call context.Context) (err error) {
		evidence := transitionEvidence{}
		defer func() { evidence.err = err; transition <- evidence }()
		// The request was already admitted, and placement is now committed.
		// The vote changes actual Raft term before the original native prepare.
		prior := f.authority.RaftStatus()
		vote, err := json.Marshal(raft.Request{Operation: "vote", ClusterID: "publish-commit", ConfigHash: prior.ConfigHash, NodeID: "observer", Term: prior.Term + 1})
		if err != nil {
			return err
		}
		if _, err := f.authority.HandleRPC(call, cluster.Principal{ID: "observer", Roles: []string{"meta"}}, "authority.raft", vote); err != nil {
			return fmt.Errorf("force actual Raft term change: %w", err)
		}
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			evidence.status = f.authority.Status()
			if evidence.status.Active && evidence.status.Term > initial.Term && evidence.status.Activation > initial.Activation {
				break
			}
			select {
			case <-call.Done():
				return fmt.Errorf("wait replacement activation: %w", call.Err())
			case <-ticker.C:
			}
		}
		// Deliberately do not FenceAll. A still-valid old durable token makes
		// this test specifically exercise the independent service-generation guard.
		if err := f.leases.Validate(call, durable); err != nil {
			return fmt.Errorf("old lease must still validate before replacement fence: %w", err)
		}
		evidence.leases, err = f.leases.List(call, writerlease.Selector{SessionID: durable.SessionID}, 32)
		if err != nil {
			return err
		}
		if evidence.leases.Fence != listedBefore.Fence || evidence.leases.Epoch != listedBefore.Epoch || len(evidence.leases.Leases) != 1 || evidence.leases.Leases[0] != listedBefore.Leases[0] {
			return fmt.Errorf("replacement activation changed durable lease without FenceAll: before=%+v after=%+v", listedBefore, evidence.leases)
		}
		return nil
	})
	admissions.Store(0)
	// Save the exact original mutation; neither a fresh handle nor a replacement
	// RPC is used after the generation transition inside this same handler.
	originalRequest := request{Lease: plan.ID, ObjectID: object.ID, Receipts: receipts}
	reply, commitErr := remote.call(ctx, "direct.publish_commit", originalRequest)
	var changed transitionEvidence
	select {
	case changed = <-transition:
	case <-ctx.Done():
		t.Fatal("original RPC never reached the post-publication generation transition")
	}
	if changed.err != nil {
		t.Fatalf("generation transition fixture failed: %v", changed.err)
	}
	after, err := f.namespace.Get(remote.Inode())
	if err != nil {
		t.Fatal(err)
	}
	afterNamespace := f.authority.Status().DomainApplied["namespace"]
	key, _ := chunk.Key(chunk.Hash(candidate))
	published, err := f.files.server.cfg.Store.Lookup(ctx, key)
	if err != nil || published.Reference().Hash != chunk.Hash(candidate) {
		t.Fatalf("durable RF3 placement must survive refusal: record=%+v err=%v", published, err)
	}
	if commitErr == nil {
		t.Fatalf("retired service committed before replacement FenceAll: namespace=%d->%d size=%d->%d mappingChanged=%t publishedRefInstalled=%t", beforeNamespace, afterNamespace, before.Size, after.Size, core.ExternalVersion(before) != core.ExternalVersion(after), len(after.Chunks) == 1 && after.Chunks[0] == published.Reference())
	}
	if !errors.Is(commitErr, syscall.ESTALE) || !strings.Contains(reply.Message, reason) || admissions.Load() != 1 {
		t.Fatalf("serialized generation refusal lost: reply=%+v err=%v admissions=%d", reply, commitErr, admissions.Load())
	}
	if core.ExternalVersion(after) != core.ExternalVersion(before) || after.Size != before.Size || afterNamespace != beforeNamespace {
		t.Fatalf("refused native commit changed mapping/version/size/watermark: namespace=%d->%d before=%+v after=%+v", beforeNamespace, afterNamespace, before, after)
	}
	f.files.server.mu.Lock()
	retained := f.files.server.leases[plan.ID]
	owned := retained == local && retained.objects[object.ID] != nil && retained.objects[object.ID].published && retained.objects[object.ID].ref == published.Reference() && retained.durable != nil && *retained.durable == durable
	f.files.server.mu.Unlock()
	if !owned {
		t.Fatal("generation refusal lost original plan, durable owner or canonical published reference")
	}
	got := make([]byte, len(baseline))
	if n, err := remote.ReadAt(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, baseline) {
		t.Fatalf("generation refusal changed baseline body: n=%d err=%v", n, err)
	}
	if _, err := remote.call(ctx, "direct.abort", request{Lease: plan.ID}); err != nil {
		t.Fatalf("explicit abort of retained original plan: %v", err)
	}
	if err := f.files.server.Close(ctx); err != nil {
		t.Fatalf("Close could not drain old plan and exact lease cleanup: %v", err)
	}
	f.files.server.mu.Lock()
	remaining := len(f.files.server.leases)
	slots := len(f.files.server.cleanupSlots)
	f.files.server.mu.Unlock()
	if remaining != 0 || slots != 0 {
		t.Fatalf("generation refusal leaked plan/cleanup budget: plans=%d slots=%d", remaining, slots)
	}
}
