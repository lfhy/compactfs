//go:build linux

package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/raftstore"
	bolt "go.etcd.io/bbolt"
)

// These are real mTLS three-voter Authority/FSM tests with an independently
// reconstructed durable toy native map. The canonical first-start records are
// explicit mechanism fixtures published after these runtimes start. They do
// not assert weighted conversion, actual product initialization, distributed
// permission, cross-host or physical power-loss qualification.
type memberIndependentFixture struct {
	f             *nativeVerificationFixture
	leader        *Authority
	follower      *Authority
	followerIndex int
	base          ProductInitializationCaptureRequest
	owner         ProductInitializationOwner
	request       HashiCorpMemberStateCaptureRequest
}

func newMemberIndependentFixture(t *testing.T) *memberIndependentFixture {
	t.Helper()
	f, leader, base, owner := productCaptureFixture(t, "meta")
	manifest, exists, err := readAuthorityMigration(leader.cfg.Directory)
	if err != nil || !exists {
		t.Fatalf("fixture migration: %v exists=%v", err, exists)
	}
	target, err := LoadHashiCorpTargetManifest(HashiCorpTargetManifestPath(leader.cfg.Directory))
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := LoadAuthorityConversionReceipt(AuthorityConversionReceiptPath(leader.cfg.Directory))
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := LoadHashiCorpTargetStateInventory(AuthorityConversionInventoryPath(leader.cfg.Directory), target)
	if err != nil {
		t.Fatal(err)
	}
	hold, err := LoadHashiCorpFirstStartActivationHold(leader.cfg.Directory)
	if err != nil {
		t.Fatal(err)
	}
	release, err := loadHashiCorpFirstStartActivationRelease(leader.cfg.Directory)
	if err != nil {
		t.Fatal(err)
	}
	at, err := time.Parse(time.RFC3339, release.ReleasedAt)
	if err != nil {
		t.Fatal(err)
	}
	seed := firstStartSeedInventory(target)
	out := &memberIndependentFixture{f: f, leader: leader, base: base, owner: owner}
	for i, node := range f.nodes {
		if node == leader {
			continue
		}
		if out.follower == nil {
			out.follower, out.followerIndex = node, i
		}
		if err := publishAuthorityMigration(node.cfg.Directory, manifest, nil); err != nil {
			t.Fatal(err)
		}
		if err := PublishHashiCorpTargetManifest(HashiCorpTargetManifestPath(node.cfg.Directory), target); err != nil {
			t.Fatal(err)
		}
		if err := PublishAuthorityConversionReceipt(AuthorityConversionReceiptPath(node.cfg.Directory), receipt); err != nil {
			t.Fatal(err)
		}
		if err := PublishHashiCorpTargetStateInventory(AuthorityConversionInventoryPath(node.cfg.Directory), target, inventory); err != nil {
			t.Fatal(err)
		}
		sidecar, err := BuildHashiCorpFirstStartRestore(manifest, target, receipt, seed, node.cfg.NodeID, at)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishHashiCorpFirstStartRestore(HashiCorpFirstStartRestorePath(node.cfg.Directory), sidecar); err != nil {
			t.Fatal(err)
		}
		if err := PublishHashiCorpFirstStartActivationHold(node.cfg.Directory, hold); err != nil {
			t.Fatal(err)
		}
		if err := PublishHashiCorpFirstStartServingHold(node.cfg.Directory, node.cfg.NodeID, "meta"); err != nil {
			t.Fatal(err)
		}
		if err := PublishHashiCorpFirstStartActivationRelease(node.cfg.Directory, hold, release.CompletedInventorySHA256, at); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Lstat(HashiCorpFirstStartActivationCompletePath(node.cfg.Directory)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("follower must have no Complete: %v", err)
		}
	}
	if out.follower == nil {
		t.Fatal("real follower missing")
	}
	out.refresh(t)
	return out
}

func (f *memberIndependentFixture) refresh(t *testing.T) {
	t.Helper()
	proof, err := f.leader.CaptureHashiCorpProductInitialization(f.f.ctx, f.base, func(context.Context, ProductInitializationWindow) (ProductInitializationOwner, error) {
		return f.owner, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(proof)
	if err != nil {
		t.Fatal(err)
	}
	f.request = HashiCorpMemberStateCaptureRequest{Version: 1, Base: f.base, ExpectedNodeID: f.follower.cfg.NodeID, ExpectedApplication: proof.Durable.Native.Application, LeaderNodeID: f.leader.cfg.NodeID, LeaderTerm: proof.Live.Term, LeaderEvidenceSHA256: nativeVerificationSHA(raw)}
	for _, a := range f.f.nodes {
		f.await(t, a)
	}
}

func (f *memberIndependentFixture) await(t *testing.T, a *Authority) {
	t.Helper()
	r, err := a.hashicorpRuntime()
	if err != nil {
		t.Fatal(err)
	}
	hashicorpReadWaitUntil(t, f.f.ctx, "member exact shared application and complete local Raft frontier", func() bool {
		app := hashicorpApplicationCut(a.journalStatus())
		app.NodeID, app.PeerNodeID = f.request.ExpectedApplication.NodeID, f.request.ExpectedApplication.PeerNodeID
		s := r.node.Status()
		return reflect.DeepEqual(app, f.request.ExpectedApplication) && s.Term == f.request.LeaderTerm && s.LeaderID == f.request.LeaderNodeID && s.Last == s.Commit && s.Commit == s.Applied
	})
}

func memberIndependentZero(t *testing.T, got HashiCorpMemberStateCapture, err error) {
	t.Helper()
	if err == nil || !reflect.DeepEqual(got, HashiCorpMemberStateCapture{}) {
		t.Fatalf("local member result was not wholly zero: %+v / %v", got, err)
	}
}

func memberIndependentObserver(context.Context, HashiCorpMemberStateWindow) error { return nil }

func TestMemberStateIndependentRealFollowersAndOwnedWindow(t *testing.T) {
	f := newMemberIndependentFixture(t)
	for _, a := range f.f.nodes {
		req := f.request
		req.Base.SourceImage = bytes.Clone(f.base.SourceImage)
		req.ExpectedNodeID = a.cfg.NodeID
		r, _ := a.hashicorpRuntime()
		before := r.node.Status()
		appBefore := a.journalStatus()
		dbBefore := bytes.Clone(mustRead(t, filepath.Join(a.cfg.Directory, "authority.db")))
		nativeBefore := map[string][]byte{}
		index := -1
		for i, n := range f.f.nodes {
			if n == a {
				index = i
			}
		}
		if index < 0 {
			t.Fatal("fixture member index missing")
		}
		for name, d := range f.f.domains[index] {
			if raw, err := os.ReadFile(d.file); err == nil {
				nativeBefore[name] = raw
			} else if !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			} else {
				nativeBefore[name] = nil
			}
		}
		calls := 0
		got, err := a.CaptureHashiCorpMemberState(f.f.ctx, req, func(_ context.Context, w HashiCorpMemberStateWindow) error {
			calls++
			if calls == 1 {
				req.Base.SourceImage[0] ^= 1
			}
			if w.Application.NodeID != a.cfg.NodeID || w.Application.DomainApplied["alpha"] != appBefore.DomainApplied["alpha"] {
				t.Error("observer did not receive independent exact local application")
			}
			w.Application.DomainApplied["alpha"] = 999
			return nil
		})
		if err != nil {
			t.Fatalf("actual member %s: %v", a.cfg.NodeID, err)
		}
		if calls != 2 || !got.LocalOnly || got.Identity.NodeID != a.cfg.NodeID || got.Application.NodeID != a.cfg.NodeID || got.Application.PeerNodeID != a.cfg.PeerNodeID || got.Application.DomainApplied["alpha"] != appBefore.DomainApplied["alpha"] {
			t.Fatalf("wrong local identity/window: %+v calls=%d", got, calls)
		}
		if got.RaftBefore.Last != before.Last || got.RaftAfter.Last != before.Last || got.RaftBefore.Last != got.RaftBefore.Commit || got.RaftBefore.Commit != got.RaftBefore.Applied {
			t.Fatal("local capture appended a barrier or accepted an incomplete endpoint")
		}
		if a != f.leader && (appBefore.Active || got.RaftBefore.State != "Follower") {
			t.Fatal("local follower proof accidentally required active leader")
		}
		if !reflect.DeepEqual(a.journalStatus(), appBefore) || !bytes.Equal(mustRead(t, filepath.Join(a.cfg.Directory, "authority.db")), dbBefore) {
			t.Fatal("local capture modified Authority application storage")
		}
		for name, d := range f.f.domains[index] {
			previous := nativeBefore[name]
			if previous == nil {
				if _, err := os.Lstat(d.file); !errors.Is(err, os.ErrNotExist) {
					t.Fatal("local capture created an absent native file", err)
				}
			} else if !bytes.Equal(mustRead(t, d.file), previous) {
				t.Fatal("local capture modified active native contents")
			}
		}
		raw, err := MarshalHashiCorpMemberStateCapture(got)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := DecodeHashiCorpMemberStateCapture(raw)
		if err != nil || !reflect.DeepEqual(decoded, got) {
			t.Fatal("local capture canonical digest round trip differs", err)
		}
		if got.SourceImageSHA256 != req.Base.SourceImageSHA256 || got.LeaderEvidenceSHA256 != req.LeaderEvidenceSHA256 || !reflect.DeepEqual(got.ExpectedApplication, req.ExpectedApplication) {
			t.Fatal("local capture changed original caller anchor")
		}
		got.Application.DomainApplied["alpha"] = 777
		if a.journalStatus().DomainApplied["alpha"] == 777 || req.ExpectedApplication.DomainApplied["alpha"] == 999 || got.ExpectedApplication.DomainApplied["alpha"] == 777 {
			t.Fatal("callback/result map aliases native/request state")
		}
		if a != f.leader {
			if _, err := os.Lstat(HashiCorpFirstStartActivationCompletePath(a.cfg.Directory)); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("local capture required or wrote follower Complete", err)
			}
			v, e := a.VerifyHashiCorpNativeState(f.f.ctx, f.base.SourceImage, f.base.Limits)
			requireZeroNativeVerification(t, v, e, ErrNotLeader)
			d, e := a.VerifyHashiCorpDurableState(f.f.ctx, f.base.SourceImage, f.base.Limits)
			requireZeroDurableVerification(t, d, e)
			p, e := a.CaptureHashiCorpProductInitialization(f.f.ctx, f.base, func(context.Context, ProductInitializationWindow) (ProductInitializationOwner, error) {
				return f.owner, nil
			})
			requireZeroProductCapture(t, p, e)
		}
	}
}

func TestMemberStateIndependentRejectsCorruptStateAndInputs(t *testing.T) {
	f := newMemberIndependentFixture(t)
	a := f.follower
	for _, kind := range []string{"nil-context", "nil-authority", "nil-observer", "wrong-member", "wrong-shared-cut", "wrong-leader", "invalid-limits", "source-budget", "malformed-source", "missing-verifier", "missing-reader"} {
		t.Run(kind, func(t *testing.T) {
			req := f.request
			req.ExpectedApplication.DomainApplied = cloneDomainApplied(req.ExpectedApplication.DomainApplied)
			ctx := f.f.ctx
			who := a
			observe := HashiCorpMemberStateObserver(memberIndependentObserver)
			switch kind {
			case "nil-context":
				ctx = nil
			case "nil-authority":
				who = nil
			case "nil-observer":
				observe = nil
			case "wrong-member":
				req.ExpectedNodeID = f.leader.cfg.NodeID
			case "wrong-shared-cut":
				req.ExpectedApplication.HeadHash = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
			case "wrong-leader":
				req.LeaderNodeID = a.cfg.NodeID
			case "invalid-limits":
				req.Base.Limits = raftstore.ObservationLimits{}
			case "source-budget":
				req.Base.Limits.Bytes = uint64(len(req.Base.SourceImage) - 1)
			case "malformed-source":
				req.Base.SourceImage = []byte("not CPFSAIM1")
				req.Base.SourceImageSHA256 = nativeVerificationSHA(req.Base.SourceImage)
			case "missing-verifier":
				a.mu.Lock()
				saved := a.snapshots["beta"]
				missing := saved
				missing.Verify = nil
				a.snapshots["beta"] = missing
				a.mu.Unlock()
				defer func() { a.mu.Lock(); a.snapshots["beta"] = saved; a.mu.Unlock() }()
			case "missing-reader":
				a.mu.Lock()
				saved := a.watermarks["beta"]
				a.watermarks["beta"] = nil
				a.mu.Unlock()
				defer func() { a.mu.Lock(); a.watermarks["beta"] = saved; a.mu.Unlock() }()
			}
			got, err := who.CaptureHashiCorpMemberState(ctx, req, observe)
			memberIndependentZero(t, got, err)
		})
	}
	d := f.f.domains[f.followerIndex]["alpha"]
	d.mu.Lock()
	original := d.values["base"]
	d.values["base"] = "same-marker native corruption"
	err := d.persistLocked(authorityHCDomainImage{Applied: d.applied, Values: d.values})
	d.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	got, err := a.CaptureHashiCorpMemberState(f.f.ctx, f.request, memberIndependentObserver)
	memberIndependentZero(t, got, err)
	if !strings.Contains(err.Error(), "native contents differ") {
		t.Fatal("same-marker corruption failed outside complete native comparison", err)
	}
	d.mu.Lock()
	d.values["base"] = original
	err = d.persistLocked(authorityHCDomainImage{Applied: d.applied, Values: d.values})
	d.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.CaptureHashiCorpMemberState(f.f.ctx, f.request, memberIndependentObserver); err != nil {
		t.Fatal("valid state failed after exact restoration", err)
	}
	// A canonical but corrupt original persisted journal must be rejected
	// before either owner callback or the native reconstruction is invoked.
	var saved []byte
	if err := a.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(entriesBucket)
		saved = bytes.Clone(b.Get(seqKey(1)))
		var e Entry
		if err := json.Unmarshal(saved, &e); err != nil {
			return err
		}
		e.Payload = []byte(`{"key":"base","value":"corrupt journal"}`)
		return b.Put(seqKey(1), mustJSON(t, e))
	}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := a.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(entriesBucket).Put(seqKey(1), saved) }); err != nil {
			t.Error(err)
		}
	}()
	before := f.f.calls.Load()
	ownerCalls := 0
	got, err = a.CaptureHashiCorpMemberState(f.f.ctx, f.request, func(context.Context, HashiCorpMemberStateWindow) error { ownerCalls++; return nil })
	memberIndependentZero(t, got, err)
	if ownerCalls != 0 || f.f.calls.Load() != before {
		t.Fatal("corrupt persisted journal reached callbacks")
	}
}

func TestMemberStateIndependentRealSnapshotContents(t *testing.T) {
	f := newMemberIndependentFixture(t)
	a := f.follower
	r, _ := a.hashicorpRuntime()
	if err := a.CreateHashiCorpSnapshot(f.f.ctx); !errors.Is(err, ErrNotLeader) {
		t.Fatal("old public snapshot API no longer requires real leadership", err)
	}
	// Upstream's owned local Snapshot operation legitimately captures a
	// follower; it neither fabricates a payload nor changes product admission.
	if err := r.node.Snapshot(f.f.ctx); err != nil {
		t.Fatal(err)
	}
	stored, err := r.node.ObserveDurableState(f.f.ctx, f.base.Limits)
	if err != nil || len(stored.Snapshots) == 0 {
		t.Fatal("actual follower snapshot absent", err)
	}
	if _, err := a.CaptureHashiCorpMemberState(f.f.ctx, f.request, memberIndependentObserver); err != nil {
		t.Fatal("complete actual follower snapshot rejected", err)
	}
	// Append an actual command so a second upstream snapshot is new; then
	// capture same-watermark wrong native contents and restore only live state.
	if _, err := f.leader.Commit(f.f.ctx, "alpha", []byte(`{"key":"after-snapshot","value":"tail"}`)); err != nil {
		t.Fatal(err)
	}
	f.refresh(t)
	if _, err := a.CaptureHashiCorpMemberState(f.f.ctx, f.request, memberIndependentObserver); err != nil {
		t.Fatal("actual follower snapshot plus committed suffix rejected", err)
	}
	d := f.f.domains[f.followerIndex]["alpha"]
	d.mu.Lock()
	original := d.values["base"]
	d.values["base"] = "corruption confined to a real published snapshot"
	err = d.persistLocked(authorityHCDomainImage{Applied: d.applied, Values: d.values})
	d.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err := r.node.Snapshot(f.f.ctx); err != nil {
		t.Fatal(err)
	}
	d.mu.Lock()
	d.values["base"] = original
	err = d.persistLocked(authorityHCDomainImage{Applied: d.applied, Values: d.values})
	d.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.node.ObserveDurableState(f.f.ctx, f.base.Limits); err != nil {
		t.Fatal("snapshot structure/CRC fixture is not valid", err)
	}
	got, err := a.CaptureHashiCorpMemberState(f.f.ctx, f.request, memberIndependentObserver)
	memberIndependentZero(t, got, err)
	if !strings.Contains(err.Error(), "native contents differ") {
		t.Fatal("published snapshot corruption failed outside complete native comparison", err)
	}
}

func TestMemberStateIndependentPendingApplyAndFrontierDrift(t *testing.T) {
	f := newMemberIndependentFixture(t)
	a := f.follower
	d := f.f.domains[f.followerIndex]["alpha"]
	d.mu.Lock()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(d.mu.Unlock) }
	defer release()
	if _, err := f.leader.Commit(f.f.ctx, "alpha", []byte(`{"key":"pending","value":"native apply must finish"}`)); err != nil {
		t.Fatal(err)
	}
	hashicorpReadWaitUntil(t, f.f.ctx, "actual follower native Apply pending", func() bool { return a.journalStatus().Pending })
	ctx, cancel := context.WithCancel(f.f.ctx)
	defer cancel()
	type outcome struct {
		got HashiCorpMemberStateCapture
		err error
	}
	done := make(chan outcome, 1)
	joined := false
	t.Cleanup(func() {
		cancel()
		release()
		if !joined {
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Error("pending local capture failed to join")
			}
		}
	})
	go func() {
		got, err := a.CaptureHashiCorpMemberState(ctx, f.request, memberIndependentObserver)
		done <- outcome{got, err}
	}()
	select {
	case result := <-done:
		joined = true
		t.Fatalf("local capture returned while actual native FSM was pending: %+v", result)
	case <-time.After(25 * time.Millisecond):
	}
	cancel()
	release()
	select {
	case result := <-done:
		joined = true
		memberIndependentZero(t, result.got, result.err)
		if !errors.Is(result.err, context.Canceled) {
			t.Fatalf("pending cancellation cause lost: %v", result.err)
		}
	case <-f.f.ctx.Done():
		t.Fatal(f.f.ctx.Err())
	}
	// The old expected cut now really lags an applied replicated command.
	f.awaitCurrentApplication(t)
	got, err := a.CaptureHashiCorpMemberState(f.f.ctx, f.request, memberIndependentObserver)
	memberIndependentZero(t, got, err)
	f.refresh(t)
	if _, err := a.CaptureHashiCorpMemberState(f.f.ctx, f.request, memberIndependentObserver); err != nil {
		t.Fatal(err)
	}
	r, _ := a.hashicorpRuntime()
	leaderRuntime, _ := f.leader.hashicorpRuntime()
	before := r.node.Status().Last
	var once sync.Once
	f.f.mu.Lock()
	f.f.hook = func(ctx context.Context, _ SnapshotDomain, _ NativeSnapshotReplay) error {
		var barrierErr error
		once.Do(func() {
			barrierErr = leaderRuntime.node.ReadBarrier(ctx)
			if barrierErr == nil {
				hashicorpReadWaitUntil(t, ctx, "remote real barrier reaches observed follower", func() bool { return r.node.Status().Last > before })
			}
		})
		return barrierErr
	}
	f.f.mu.Unlock()
	got, err = a.CaptureHashiCorpMemberState(f.f.ctx, f.request, memberIndependentObserver)
	memberIndependentZero(t, got, err)
	if !errors.Is(err, ErrNotReady) || r.node.Status().Last <= before {
		t.Fatal("actual frontier drift was not the rejection boundary", err)
	}
	f.f.mu.Lock()
	f.f.hook = nil
	f.f.mu.Unlock()
}

func (f *memberIndependentFixture) awaitCurrentApplication(t *testing.T) {
	t.Helper()
	want := f.leader.journalStatus().Last
	hashicorpReadWaitUntil(t, f.f.ctx, "actual follower application caught up", func() bool { s := f.follower.journalStatus(); return s.Last == want && s.Applied == want && !s.Pending })
}

func TestMemberStateIndependentCancellationCloseAndPoison(t *testing.T) {
	t.Run("close-joins-local-observer", func(t *testing.T) {
		f := newMemberIndependentFixture(t)
		ctx, cancel := context.WithCancel(f.f.ctx)
		defer cancel()
		entered := make(chan struct{})
		var once sync.Once
		type outcome struct {
			got HashiCorpMemberStateCapture
			err error
		}
		done := make(chan outcome, 1)
		closed := make(chan error, 1)
		captureJoined, closeJoined, closeStarted := false, false, false
		t.Cleanup(func() {
			cancel()
			if !captureJoined {
				select {
				case <-done:
				case <-time.After(3 * time.Second):
					t.Error("local observer capture failed to join")
				}
			}
			if closeStarted && !closeJoined {
				select {
				case err := <-closed:
					if err != nil {
						t.Error(err)
					}
				case <-time.After(3 * time.Second):
					t.Error("local observer Close failed to join")
				}
			}
		})
		go func() {
			got, err := f.follower.CaptureHashiCorpMemberState(ctx, f.request, func(ctx context.Context, _ HashiCorpMemberStateWindow) error {
				once.Do(func() { close(entered) })
				<-ctx.Done()
				return ctx.Err()
			})
			done <- outcome{got, err}
		}()
		select {
		case <-entered:
		case <-f.f.ctx.Done():
			t.Fatal(f.f.ctx.Err())
		}
		closeStarted = true
		go func() { closed <- f.follower.Close() }()
		select {
		case err := <-closed:
			closeJoined = true
			t.Fatalf("Close returned while local observer was borrowed: %v", err)
		case <-time.After(25 * time.Millisecond):
		}
		cancel()
		select {
		case result := <-done:
			captureJoined = true
			memberIndependentZero(t, result.got, result.err)
			if !errors.Is(result.err, context.Canceled) {
				t.Fatal(result.err)
			}
		case <-f.f.ctx.Done():
			t.Fatal(f.f.ctx.Err())
		}
		select {
		case err := <-closed:
			closeJoined = true
			if err != nil {
				t.Fatal(err)
			}
		case <-f.f.ctx.Done():
			t.Fatal(f.f.ctx.Err())
		}
		got, err := f.follower.CaptureHashiCorpMemberState(f.f.ctx, f.request, memberIndependentObserver)
		memberIndependentZero(t, got, err)
		if !errors.Is(err, ErrClosed) {
			t.Fatal("closed local capture did not preserve cause", err)
		}
	})
	t.Run("real-committed-malformed-command", func(t *testing.T) {
		f := newMemberIndependentFixture(t)
		r, _ := f.leader.hashicorpRuntime()
		if _, err := r.node.ProposeInTerm(f.f.ctx, f.request.LeaderTerm, []byte("malformed committed Authority command")); err == nil {
			t.Fatal("real malformed command unexpectedly succeeded")
		}
		followerRuntime, _ := f.follower.hashicorpRuntime()
		hashicorpReadWaitUntil(t, f.f.ctx, "actual follower poison after committed malformed command", func() bool { return followerRuntime.poisoned() != nil })
		before := f.f.calls.Load()
		got, err := f.follower.CaptureHashiCorpMemberState(f.f.ctx, f.request, memberIndependentObserver)
		memberIndependentZero(t, got, err)
		if f.f.calls.Load() != before {
			t.Fatal("poisoned local capture reached native reconstruction")
		}
	})
}
