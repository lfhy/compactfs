package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

// This is an actual singleton HashiCorp Authority plus native Auth mechanism
// test. It does not run AuthServer.Run, three products, remote FSM delivery,
// a complete migration, a physical partition, or a power-loss experiment.
func TestAuthMigrationQuiesceHashiCorpNativeVerifyLockOrder(t *testing.T) {
	for _, entry := range []string{"admin-handler", "public-install"} {
		t.Run(entry, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			var observe atomic.Bool
			entered := make(chan struct{})
			var enteredOnce sync.Once
			node := openAuthMigrationQuiesceNativeNode(t, func() {
				if observe.Load() {
					enteredOnce.Do(func() { close(entered) })
				}
			})
			if err := startAuthStartupNode(ctx, node); err != nil {
				t.Fatal(err)
			}
			waitAuthStartupNode(t, ctx, node)
			if _, err := node.native.CreateNamespace(ctx, NamespacePolicy{Name: "quiesce-lock-order", QuotaBytes: 4096}); err != nil {
				t.Fatal(err)
			}
			image, err := node.authority.CaptureAuthoritySnapshotImage(ctx)
			if err != nil {
				t.Fatal(err)
			}
			before := node.authority.Status()
			if !before.Active || before.Last == 0 || before.Last != before.Applied || before.Last != before.Committed {
				t.Fatalf("source is not a nonempty stable active cut: %+v", before)
			}
			digest, err := node.native.ReplicationDigest(ctx)
			if err != nil {
				t.Fatal(err)
			}
			fence := authMigrationQuiesceNativeFence(before)
			request, err := json.Marshal(authority.MigrationFenceRequest{Fence: fence})
			if err != nil {
				t.Fatal(err)
			}
			principal := cluster.Principal{ID: "operator", Roles: []string{"admin"}}
			nativeHeld := make(chan struct{})
			continueFence := make(chan struct{})
			var continueOnce sync.Once
			continueNative := func() { continueOnce.Do(func() { close(continueFence) }) }
			defer continueNative()
			var sampledBefore, sampledAfter QuiesceProof
			quiesce := func(call context.Context, callback func() error) (json.RawMessage, error) {
				var proof QuiesceProof
				err := node.native.QuiesceForAuthorityMigration(call, func() error {
					var err error
					proof, err = node.native.QuiesceProof()
					if err != nil {
						return err
					}
					sampledBefore = proof
					close(nativeHeld)
					select {
					case <-continueFence:
					case <-call.Done():
						return call.Err()
					}
					err = callback()
					sampledAfter, _ = node.native.QuiesceProof()
					return err
				})
				if err != nil {
					return nil, err
				}
				return json.Marshal(proof)
			}
			type fenceResult struct {
				value      any
				err        error
				contextErr error
				elapsed    time.Duration
			}
			fenceDone := make(chan fenceResult, 1)
			// The old gate acquisition is context-cancellable. Keep this bounded
			// and report its actual deadline refusal, never an uncancellable claim.
			fenceCtx, stopFence := context.WithTimeout(ctx, 1500*time.Millisecond)
			defer stopFence()
			go func() {
				started := time.Now()
				var value any
				var err error
				if entry == "admin-handler" {
					value, err = authority.AdminMigrationHandlerWithQuiesce(node.authority, quiesce)(fenceCtx, principal, authority.MethodMigrationFence, request)
				} else {
					_, err = quiesce(fenceCtx, func() error { return node.authority.InstallMigrationFence(fenceCtx, fence) })
				}
				fenceDone <- fenceResult{value: value, err: err, contextErr: fenceCtx.Err(), elapsed: time.Since(started)}
			}()
			select {
			case <-nativeHeld:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			type verifyResult struct {
				value authority.HashiCorpNativeStateVerification
				err   error
			}
			verified := make(chan verifyResult, 1)
			observe.Store(true)
			go func() {
				value, err := node.authority.VerifyHashiCorpNativeState(ctx, image, raftstore.ObservationLimits{Records: 65536, Bytes: 64 << 20})
				verified <- verifyResult{value: value, err: err}
			}()
			select {
			case <-entered:
				// RegisterSnapshotParticipant's real Verify entry is called only
				// inside the public verifier's Authority gate and Apply window.
				// Its original native verifier now waits on the held applyMu.
			case result := <-verified:
				continueNative()
				t.Fatalf("native Verify observer was not reached: %+v %v", result.value, result.err)
			case <-ctx.Done():
				continueNative()
				t.Fatal(ctx.Err())
			}
			continueNative()
			var refusal fenceResult
			select {
			case refusal = <-fenceDone:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			t.Logf("actual %s contested fence refusal: elapsed=%s err=%v", entry, refusal.elapsed, refusal.err)
			// Join the original complete-content verifier before any fatal
			// assertion or shutdown; it must complete after native is released.
			var full verifyResult
			select {
			case full = <-verified:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if full.err != nil || full.value.Version != 1 || full.value.Application.Last != before.Last || full.value.Application.HeadHash != before.HeadHash {
				t.Fatalf("original full native Verify after release: %+v %v", full.value, full.err)
			}
			if entry == "admin-handler" {
				var remote *cluster.RPCError
				if !errors.As(refusal.err, &remote) || remote.Code != cluster.CodeUnavailable {
					t.Errorf("contended handler must refuse before context expiry with unavailable: %v", refusal.err)
				}
				if proof, ok := refusal.value.(authority.MigrationAdminResult); !ok || !reflect.DeepEqual(proof, authority.MigrationAdminResult{}) {
					t.Errorf("failed handler returned proof: %T %+v", refusal.value, refusal.value)
				}
			} else if !errors.Is(refusal.err, authority.ErrNotReady) {
				t.Errorf("public contended install must return ErrNotReady: %v", refusal.err)
			}
			if refusal.contextErr != nil || errors.Is(refusal.err, context.DeadlineExceeded) || errors.Is(refusal.err, context.Canceled) {
				t.Errorf("contended native callback waited until context expired: %v", refusal.err)
			}
			if sampledBefore != sampledAfter || sampledBefore.Sequence != before.DomainApplied["auth"] {
				t.Fatalf("native proof changed during callback: before=%+v after=%+v cut=%+v", sampledBefore, sampledAfter, before)
			}
			if _, err := node.native.QuiesceProof(); !errors.Is(err, ErrQuiesceProofUnavailable) {
				t.Fatalf("proof survived callback: %v", err)
			}
			after := node.authority.Status()
			if !authStartupSameCut(before, after) || !after.Active {
				t.Fatalf("refusal changed/retired source cut: before=%+v after=%+v", before, after)
			}
			if _, installed := node.authority.MigrationFence(); installed {
				t.Fatal("contended refusal installed a fence")
			}
			if err := node.authority.Check(ctx); err != nil {
				t.Fatalf("refused source lost readiness: %v", err)
			}
			if got, err := node.native.ReplicationDigest(ctx); err != nil || got != digest {
				t.Fatalf("native contents changed during refusal/verification: %s %v", got, err)
			}

			// An independent request owns a new native quiesce window. The
			// original exact source cut and full native contents are unchanged.
			freshQuiesce := func(call context.Context, callback func() error) (json.RawMessage, error) {
				var proof QuiesceProof
				err := node.native.QuiesceForAuthorityMigration(call, func() error {
					var err error
					proof, err = node.native.QuiesceProof()
					if err != nil {
						return err
					}
					return callback()
				})
				if err != nil {
					return nil, err
				}
				return json.Marshal(proof)
			}
			freshHandler := authority.AdminMigrationHandlerWithQuiesce(node.authority, freshQuiesce)
			var initialProof authority.MigrationAdminResult
			for attempt := 0; attempt < 2; attempt++ {
				value, err := freshHandler(ctx, principal, authority.MethodMigrationFence, request)
				if err != nil {
					t.Fatalf("independent exact-cut fence attempt=%d: %v", attempt, err)
				}
				proof, ok := value.(authority.MigrationAdminResult)
				if !ok || !proof.Quiesced || proof.ProofVersion != authority.MigrationProofVersion || proof.Fence == nil || *proof.Fence != fence || proof.StableCut != fence.Source {
					t.Fatalf("exact-cut fence proof attempt=%d: %T %+v", attempt, value, value)
				}
				var nativeProof QuiesceProof
				if err := json.Unmarshal(proof.QuiesceEvidence, &nativeProof); err != nil || nativeProof != sampledBefore {
					t.Fatalf("native fence evidence attempt=%d: %+v %v", attempt, nativeProof, err)
				}
				if attempt == 0 {
					initialProof = proof
				} else if !reflect.DeepEqual(proof.DomainApplied, initialProof.DomainApplied) || !reflect.DeepEqual(proof.QuiesceEvidence, initialProof.QuiesceEvidence) {
					t.Fatalf("same-canonical retry changed proof: initial=%+v retry=%+v", initialProof, proof)
				}
			}
			// A fenced native verifier is refused before any native callback;
			// it cannot be used to fabricate a same-fence contention schedule.
			value, err := node.authority.VerifyHashiCorpNativeState(ctx, image, raftstore.ObservationLimits{Records: 65536, Bytes: 64 << 20})
			if !errors.Is(err, authority.ErrMigrationFenced) || !reflect.DeepEqual(value, authority.HashiCorpNativeStateVerification{}) {
				t.Fatalf("fenced verifier must return zero/fenced: %+v %v", value, err)
			}
			if got, err := node.native.ReplicationDigest(ctx); err != nil || got != digest {
				t.Fatalf("fence/same-canonical retry changed native contents: %s %v", got, err)
			}
		})
	}
}

func openAuthMigrationQuiesceNativeNode(t *testing.T, observe func()) *authStartupNode {
	t.Helper()
	root := t.TempDir()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	address := listener.Addr().String()
	nativeConfig := adminConfig(t)
	nativeConfig.StatePath = filepath.Join(root, "auth.db")
	transport := authStartupTransport(t)
	transport.Listen = func(network, bind string) (net.Listener, error) {
		if network != "tcp" || bind != address {
			return nil, fmt.Errorf("unexpected migration-native transport listen %s %s", network, bind)
		}
		return listener, nil
	}
	consensus := authority.Config{
		Directory: filepath.Join(root, "authority"), ClusterID: nativeConfig.Identity.ClusterID, NodeID: "auth", PeerNodeID: "raft:auth-startup",
		Incarnation: nativeConfig.Identity.Incarnation, Epoch: nativeConfig.Identity.AuthEpoch, Role: authority.Follower,
		Engine: authority.EngineHashiCorpRaft, EngineVersion: authority.EngineVersionV1, ReplicationTimeout: 3 * time.Second,
		Hashicorp: &authority.HashicorpConfig{
			GroupID: "auth-migration-native-lock-order", Generation: 1, Bind: address, Advertise: address,
			Members: []hashicorpraft.Member{{ID: "auth", Address: address}}, Transport: transport,
			Heartbeat: 100 * time.Millisecond, Election: 100 * time.Millisecond, LeaderLease: 50 * time.Millisecond,
			SnapshotThreshold: 1 << 20, SnapshotInterval: time.Hour, TrailingLogs: 1024, RetainSnapshots: 2,
		},
	}
	a, err := authority.Open(consensus)
	if err != nil {
		t.Fatal(err)
	}
	nativeConfig.Gate = a.Check
	native, err := NewServer(nativeConfig)
	if err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	node := &authStartupNode{authority: a, native: native}
	t.Cleanup(func() { node.close(t) })
	if err := a.Register("auth", native.Apply); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("auth", native.AppliedSequence); err != nil {
		t.Fatal(err)
	}
	participant := native.SnapshotParticipant()
	realVerify := participant.Verify
	participant.Verify = func(ctx context.Context, image authority.SnapshotDomain, replay authority.NativeSnapshotReplay) error {
		observe()
		return realVerify(ctx, image, replay)
	}
	// Register once, before Start. The observer leaves the real complete
	// native reconstruction in place and never supplies an alternate result.
	if err := a.RegisterSnapshotParticipant("auth", participant); err != nil {
		t.Fatal(err)
	}
	native.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		_, err := a.Transact(ctx, "auth", prepare)
		return err
	})
	return node
}

func authMigrationQuiesceNativeFence(s authority.Status) authority.MigrationFence {
	return authority.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: strings.Repeat("a", 32), AuthorityMigrationID: strings.Repeat("b", 32), NativeMigrationID: strings.Repeat("c", 32),
		Destination: authority.MigrationEngine{Engine: authority.EngineHashiCorpRaft, Version: authority.EngineVersionV1},
		Source: authority.MigrationCut{
			Engine: authority.EngineHashiCorpRaft, EngineVersion: authority.EngineVersionV1,
			ClusterID: s.ClusterID, NodeID: s.NodeID, Incarnation: s.Incarnation, Epoch: s.Epoch,
			Last: s.Last, Committed: s.Committed, Applied: s.Applied, HeadHash: s.HeadHash,
		},
	}
}
