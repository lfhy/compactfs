//go:build linux

package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raftstore"
	bolt "go.etcd.io/bbolt"
)

// These real mTLS Raft runtimes use a durable toy native map to test the owner
// boundary. Independent replica/Auth/placement/lease tests qualify the complete
// production-native consumers. No startup capability is injected here.
type nativeVerificationFixture struct {
	ctx       context.Context
	nodes     []*Authority
	domains   []map[string]*authorityHCDomain
	calls     atomic.Uint64
	mu        sync.Mutex
	hook      func(context.Context, SnapshotDomain, NativeSnapshotReplay) error
	applyHook func(context.Context) error
}

func newNativeVerificationFixture(t *testing.T, count int) (*nativeVerificationFixture, *Authority, []byte) {
	return newNativeVerificationFixtureWithConfig(t, count, nil)
}

func newNativeVerificationFixtureWithConfig(t *testing.T, count int, configure func(*Config)) (*nativeVerificationFixture, *Authority, []byte) {
	return newNativeVerificationFixtureWithDomains(t, count, []string{"alpha", "beta"}, configure)
}

func newNativeVerificationFixtureWithDomains(t *testing.T, count int, domainNames []string, configure func(*Config)) (*nativeVerificationFixture, *Authority, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	t.Cleanup(cancel)
	f := &nativeVerificationFixture{ctx: ctx}
	root := t.TempDir()
	ids := make([]string, count)
	listeners := make([]net.Listener, count)
	members := make([]hashicorpraft.Member, count)
	for i := range ids {
		ids[i] = fmt.Sprintf("verify-%d", i)
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = listener
		t.Cleanup(func() { _ = listener.Close() })
		members[i] = hashicorpraft.Member{ID: ids[i], Address: listener.Addr().String()}
	}
	tlsFixture := buildAuthorityHCTestTLS(t, root, ids)
	for i, id := range ids {
		cfg := hashicorpMarkerConfig(t, filepath.Join(root, id))
		cfg.NodeID = id
		cfg.PeerNodeID = "raft:native-verification"
		cfg.ReplicationTimeout = 3 * time.Second
		cfg.Hashicorp.Members = members
		cfg.Hashicorp.Bind, cfg.Hashicorp.Advertise = members[i].Address, members[i].Address
		cfg.Hashicorp.Heartbeat, cfg.Hashicorp.Election, cfg.Hashicorp.LeaderLease = 100*time.Millisecond, 100*time.Millisecond, 50*time.Millisecond
		spec := authorityHCProcessSpec{NodeID: id, CertFile: filepath.Join(root, id+".crt"), KeyFile: filepath.Join(root, id+".key"), CAFile: tlsFixture.caFile, Peers: tlsFixture.pins}
		transport, err := loadAuthorityHCTransport(spec)
		if err != nil {
			t.Fatal(err)
		}
		listener := listeners[i]
		transport.Listen = func(string, string) (net.Listener, error) { return listener, nil }
		cfg.Hashicorp.Transport = transport
		if configure != nil {
			configure(&cfg)
		}
		a, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		f.nodes = append(f.nodes, a)
		t.Cleanup(func() {
			if err := a.Close(); err != nil {
				t.Error(err)
			}
		})
		domains := map[string]*authorityHCDomain{}
		for _, name := range domainNames {
			d, err := newAuthorityHCDomain(cfg.Directory, name)
			if err != nil {
				t.Fatal(err)
			}
			domains[name] = d
			if err := a.Register(name, func(ctx context.Context, sequence uint64, payload []byte) error {
				f.mu.Lock()
				hook := f.applyHook
				f.mu.Unlock()
				if hook != nil {
					if err := hook(ctx); err != nil {
						return err
					}
				}
				return d.apply(ctx, sequence, payload)
			}); err != nil {
				t.Fatal(err)
			}
			if err := a.RegisterWatermark(name, d.watermark); err != nil {
				t.Fatal(err)
			}
			participant := d.participant()
			participant.Verify = func(call context.Context, image SnapshotDomain, tail NativeSnapshotReplay) error {
				f.calls.Add(1)
				f.mu.Lock()
				hook := f.hook
				f.mu.Unlock()
				if hook != nil {
					if err := hook(call, image, tail); err != nil {
						return err
					}
				}
				if tail.Version != 1 || tail.SourceLast < image.Applied {
					return errors.New("invalid explicit verification source cut")
				}
				previous := tail.SourceLast
				for _, entry := range tail.Entries {
					if entry.Domain != image.Domain || entry.Decision != "commit" || entry.Sequence <= previous || entry.Sequence > tail.Applied {
						return errors.New("invalid explicit verification tail")
					}
					previous = entry.Sequence
				}
				var decoded authorityHCDomainImage
				if err := json.Unmarshal(image.Payload, &decoded); err != nil {
					return err
				}
				d.mu.Lock()
				defer d.mu.Unlock()
				return d.verifyStartupReplayLocked(call, image, decoded, SnapshotStartupReplayProof{Version: tail.Version, Applied: tail.Applied, Entries: tail.Entries})
			}
			if err := a.RegisterSnapshotParticipant(name, participant); err != nil {
				t.Fatal(err)
			}
		}
		f.domains = append(f.domains, domains)
		if err := a.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	var leader *Authority
	hashicorpReadWaitUntil(t, ctx, "actual native verification leader", func() bool {
		for _, a := range f.nodes {
			if a.Status().Active {
				leader = a
				return true
			}
		}
		return false
	})
	if _, err := leader.Commit(ctx, domainNames[0], []byte(`{"key":"base","value":"before"}`)); err != nil {
		t.Fatal(err)
	}
	source, err := leader.CaptureAuthoritySnapshotImage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return f, leader, source
}

func requireZeroNativeVerification(t *testing.T, got HashiCorpNativeStateVerification, err, want error) {
	t.Helper()
	if err == nil || want != nil && !errors.Is(err, want) || !reflect.DeepEqual(got, HashiCorpNativeStateVerification{}) {
		t.Fatalf("verification=%+v error=%v want zero/%v", got, err, want)
	}
}

func TestVerifyHashiCorpNativeStateRealCutTailOwnershipAndLimits(t *testing.T) {
	f, a, source := newNativeVerificationFixture(t, 1)
	original := bytes.Clone(source)
	limits := hashicorpObservationLimits()
	zeroDelta, err := a.VerifyHashiCorpNativeState(f.ctx, source, limits)
	if err != nil || zeroDelta.Version != 1 || zeroDelta.Application.Last != 1 || len(zeroDelta.Domains) != 2 {
		t.Fatalf("zero delta=%+v %v", zeroDelta, err)
	}
	for _, d := range zeroDelta.Domains {
		if d.Entries != 0 {
			t.Fatal("zero delta has tail")
		}
	}
	for _, domain := range []string{"alpha", "beta"} {
		if _, err := a.Commit(f.ctx, domain, []byte(`{"key":"tail","value":"after"}`)); err != nil {
			t.Fatal(err)
		}
	}
	before := a.RaftStatus()
	got, err := a.VerifyHashiCorpNativeState(f.ctx, source, limits)
	if err != nil || got.Application.Last != 3 || got.FSM.Sequence != 3 || got.SourceLast != 1 || got.SourceImageSHA256 != nativeVerificationSHA(source) {
		t.Fatalf("full tail=%+v %v", got, err)
	}
	if got.RaftBefore.Last <= before.Last || got.RaftBefore.Term != got.RaftAfter.Term {
		t.Fatal("verification did not join real same-term barrier")
	}
	for _, d := range got.Domains {
		if d.Entries != 1 {
			t.Fatalf("wrong exact domain tail: %+v", d)
		}
	}
	wantSHA := got.SHA256
	got.SHA256 = ""
	raw, _ := json.Marshal(got)
	if wantSHA != nativeVerificationSHA(raw) {
		t.Fatal("whole result digest mismatch")
	}
	got.Application.DomainApplied["alpha"] = 999
	exact := raftstore.ObservationLimits{Records: got.Records, Bytes: got.Bytes}
	again, err := a.VerifyHashiCorpNativeState(f.ctx, source, exact)
	if err != nil || again.Application.DomainApplied["alpha"] != 2 {
		t.Fatalf("exact shared bounds or owned map failed: %+v %v", again, err)
	}
	for _, bound := range []raftstore.ObservationLimits{{Records: exact.Records - 1, Bytes: exact.Bytes}, {Records: exact.Records, Bytes: exact.Bytes - 1}, {Records: 1, Bytes: uint64(len(source)) - 1}} {
		v, e := a.VerifyHashiCorpNativeState(f.ctx, source, bound)
		requireZeroNativeVerification(t, v, e, raftstore.ErrObservationLimit)
	}
	// The wrapper mutates only callback-owned inputs after the real verifier.
	a.mu.Lock()
	originalParticipant := a.snapshots["alpha"]
	mutating := originalParticipant
	mutating.Verify = func(ctx context.Context, image SnapshotDomain, tail NativeSnapshotReplay) error {
		if err := originalParticipant.Verify(ctx, image, tail); err != nil {
			return err
		}
		image.Payload[0] ^= 1
		tail.Entries[0].Payload[0] ^= 1
		return nil
	}
	a.snapshots["alpha"] = mutating
	a.mu.Unlock()
	if _, err := a.VerifyHashiCorpNativeState(f.ctx, source, limits); err != nil {
		t.Fatal(err)
	}
	a.mu.Lock()
	a.snapshots["alpha"] = originalParticipant
	a.mu.Unlock()
	last, err := a.VerifyHashiCorpNativeState(f.ctx, source, limits)
	if err != nil || !bytes.Equal(source, original) || last.Domains[0].TailSHA256 != again.Domains[0].TailSHA256 {
		t.Fatalf("callback input mutation leaked: %+v %v", last, err)
	}
}

func TestVerifyHashiCorpNativeStateRejectsBeforeCallbacks(t *testing.T) {
	f, a, source := newNativeVerificationFixture(t, 1)
	limits := hashicorpObservationLimits()
	before := f.calls.Load()
	for _, bound := range []raftstore.ObservationLimits{{}, {Records: raftstore.MaxObservationRecords + 1, Bytes: 1}} {
		v, e := a.VerifyHashiCorpNativeState(f.ctx, source, bound)
		requireZeroNativeVerification(t, v, e, raftstore.ErrObservationLimit)
	}
	v, e := a.VerifyHashiCorpNativeState(nil, source, limits)
	requireZeroNativeVerification(t, v, e, nil)
	image, err := DecodeAuthoritySnapshotImage(source)
	if err != nil {
		t.Fatal(err)
	}
	image.Journal[0].Payload = []byte(`{"key":"base","value":"foreign"}`)
	image.Journal[0].Hash = entryHash(image.Journal[0])
	image.HeadHash = image.Journal[0].Hash
	foreign, err := EncodeAuthoritySnapshotImage(image)
	if err != nil {
		t.Fatal(err)
	}
	v, e = a.VerifyHashiCorpNativeState(f.ctx, foreign, limits)
	requireZeroNativeVerification(t, v, e, ErrRaftFSMRestoreOrder)
	if f.calls.Load() != before {
		t.Fatal("invalid prefix reached a native callback")
	}
	a.mu.Lock()
	p := a.snapshots["beta"]
	missing := p
	missing.Verify = nil
	a.snapshots["beta"] = missing
	a.mu.Unlock()
	// Verify is optional for the original capture/restore registration path.
	if _, err := a.CaptureAuthoritySnapshotImage(f.ctx); err != nil {
		t.Fatalf("missing optional Verify changed ordinary Capture: %v", err)
	}
	v, e = a.VerifyHashiCorpNativeState(f.ctx, source, limits)
	requireZeroNativeVerification(t, v, e, ErrNotReady)
	a.mu.Lock()
	a.snapshots["beta"] = p
	a.mu.Unlock()
	// Same-watermark complete contents corruption must not be accepted.
	f.domains[0]["alpha"].mu.Lock()
	f.domains[0]["alpha"].values["base"] = "corrupt"
	f.domains[0]["alpha"].mu.Unlock()
	v, e = a.VerifyHashiCorpNativeState(f.ctx, source, limits)
	requireZeroNativeVerification(t, v, e, nil)
	f.domains[0]["alpha"].mu.Lock()
	f.domains[0]["alpha"].values["base"] = "before"
	f.domains[0]["alpha"].mu.Unlock()
	// Canonical but corrupt journal content is rejected before callbacks.
	var saved []byte
	if err := a.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(entriesBucket)
		saved = bytes.Clone(b.Get(seqKey(1)))
		var x Entry
		if err := json.Unmarshal(saved, &x); err != nil {
			return err
		}
		x.Payload = []byte("corrupt")
		raw, err := json.Marshal(x)
		if err != nil {
			return err
		}
		return b.Put(seqKey(1), raw)
	}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := a.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(entriesBucket).Put(seqKey(1), saved) }); err != nil {
			t.Error(err)
		}
	}()
	before = f.calls.Load()
	v, e = a.VerifyHashiCorpNativeState(f.ctx, source, limits)
	requireZeroNativeVerification(t, v, e, nil)
	if f.calls.Load() != before {
		t.Fatal("corrupt journal reached native verifier")
	}
}

func TestVerifyHashiCorpNativeStateCancellationAndCloseOwnCallbacks(t *testing.T) {
	f, a, source := newNativeVerificationFixture(t, 1)
	entered := make(chan struct{})
	f.mu.Lock()
	f.hook = func(ctx context.Context, _ SnapshotDomain, _ NativeSnapshotReplay) error {
		close(entered)
		<-ctx.Done()
		return ctx.Err()
	}
	f.mu.Unlock()
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	type outcome struct {
		v HashiCorpNativeStateVerification
		e error
	}
	done := make(chan outcome, 1)
	go func() {
		v, e := a.VerifyHashiCorpNativeState(ctx, source, hashicorpObservationLimits())
		done <- outcome{v, e}
	}()
	select {
	case <-entered:
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	closed := make(chan error, 1)
	go func() { closed <- a.Close() }()
	select {
	case err := <-closed:
		t.Fatalf("Close returned with callback borrowed: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	cancel()
	result := <-done
	requireZeroNativeVerification(t, result.v, result.e, context.Canceled)
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	v, e := a.VerifyHashiCorpNativeState(f.ctx, source, hashicorpObservationLimits())
	requireZeroNativeVerification(t, v, e, ErrClosed)
}

func TestVerifyHashiCorpNativeStateRealFollowerAndLostQuorum(t *testing.T) {
	f, a, source := newNativeVerificationFixture(t, 3)
	for _, other := range f.nodes {
		if other != a {
			v, e := other.VerifyHashiCorpNativeState(f.ctx, source, hashicorpObservationLimits())
			requireZeroNativeVerification(t, v, e, ErrNotLeader)
		}
	}
	for _, other := range f.nodes {
		if other != a {
			if err := other.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
	ctx, cancel := context.WithTimeout(f.ctx, 500*time.Millisecond)
	defer cancel()
	before := f.calls.Load()
	v, e := a.VerifyHashiCorpNativeState(ctx, source, hashicorpObservationLimits())
	requireZeroNativeVerification(t, v, e, nil)
	if f.calls.Load() != before {
		t.Fatal("lost-quorum verification reached native callbacks")
	}
}

func TestVerifyHashiCorpNativeStateWaitsForRealNativeFSM(t *testing.T) {
	f, a, source := newNativeVerificationFixture(t, 1)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	f.mu.Lock()
	f.applyHook = func(ctx context.Context) error {
		close(entered)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	f.mu.Unlock()
	r, err := a.hashicorpRuntime()
	if err != nil {
		t.Fatal(err)
	}
	state := a.Status()
	entry := Entry{Sequence: state.Last + 1, Epoch: state.Epoch, Incarnation: state.Incarnation, Domain: "alpha", Payload: []byte(`{"key":"tail","value":"after"}`), Previous: state.HeadHash}
	entry.Hash = entryHash(entry)
	command, err := EncodeCommand(entry)
	if err != nil {
		t.Fatal(err)
	}
	proposed := make(chan error, 1)
	go func() { _, err := r.node.ProposeInTerm(f.ctx, state.Term, command); proposed <- err }()
	select {
	case <-entered:
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	before := r.node.Status().Last
	verified := make(chan error, 1)
	go func() {
		_, err := a.VerifyHashiCorpNativeState(f.ctx, source, hashicorpObservationLimits())
		verified <- err
	}()
	hashicorpReadWaitUntil(t, f.ctx, "committed real verification barrier", func() bool { s := r.node.Status(); return s.Last > before && s.Commit > before })
	select {
	case err := <-verified:
		t.Fatalf("verification returned before native completion: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	if f.calls.Load() != 0 {
		t.Fatal("callback ran before native completion")
	}
	unblock()
	if err := <-proposed; err != nil {
		t.Fatal(err)
	}
	if err := <-verified; err != nil {
		t.Fatal(err)
	}
}

func TestVerifyHashiCorpNativeStateFSMShapeAndRawBudget(t *testing.T) {
	f, a, source := newNativeVerificationFixture(t, 1)
	var original []byte
	if err := a.db.View(func(tx *bolt.Tx) error {
		original = bytes.Clone(tx.Bucket(fsmBucket).Get([]byte(raftFSMWatermarkKey)))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := a.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(fsmBucket).Put([]byte(raftFSMWatermarkKey), original) }); err != nil {
			t.Error(err)
		}
	}()
	for _, kind := range []string{"kind", "sha-shape", "sha-valid-wrong", "raw-budget"} {
		t.Run(kind, func(t *testing.T) {
			wm, err := decodeRaftWatermark(original)
			if err != nil {
				t.Fatal(err)
			}
			want := ErrRaftFSMWatermark
			switch kind {
			case "kind":
				wm.Kind = "garbage"
			case "sha-shape":
				wm.PayloadSHA256 = "bad"
			case "sha-valid-wrong":
				wm.PayloadSHA256 = string(bytes.Repeat([]byte("a"), 64))
			case "raw-budget":
				wm.PayloadSHA256 = string(bytes.Repeat([]byte("a"), 1<<20))
				want = raftstore.ErrObservationLimit
			}
			raw, err := json.Marshal(wm)
			if err != nil {
				t.Fatal(err)
			}
			if err := a.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(fsmBucket).Put([]byte(raftFSMWatermarkKey), raw) }); err != nil {
				t.Fatal(err)
			}
			limits := hashicorpObservationLimits()
			if kind == "raw-budget" {
				limits.Bytes = uint64(len(source)) + 16384
			}
			before := f.calls.Load()
			v, e := a.VerifyHashiCorpNativeState(f.ctx, source, limits)
			requireZeroNativeVerification(t, v, e, want)
			if f.calls.Load() != before {
				t.Fatal("invalid FSM reached callbacks")
			}
		})
	}
}

func TestVerifyHashiCorpNativeStateRejectsNonHashiCorpAndOptionalRegistration(t *testing.T) {
	a, err := Open(Config{Directory: t.TempDir(), ClusterID: "local", NodeID: "local-a", PeerNodeID: "local-b", Incarnation: "local-generation", Epoch: 1, Role: Leader})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
	})
	d, err := newAuthorityHCDomain(a.cfg.Directory, "native")
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Register("native", d.apply); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("native", d.watermark); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterSnapshotParticipant("native", d.participant()); err != nil {
		t.Fatalf("optional nil Verify rejected: %v", err)
	}
	// An explicitly constructed codec fixture is enough here: the new method
	// must reject this non-HashiCorp owner before any native callback.
	entry := Entry{Sequence: 1, Epoch: 1, Incarnation: a.cfg.Incarnation, Domain: "native", Payload: []byte(`{"key":"fixture","value":"only"}`), Decision: "commit"}
	entry.Hash = entryHash(entry)
	source, err := EncodeAuthoritySnapshotImage(AuthoritySnapshotImage{AuthorityVersion: Version, ClusterID: a.cfg.ClusterID, SourceNodeID: a.cfg.NodeID, SourceIncarnation: a.cfg.Incarnation, SourceEpoch: 1, Last: 1, Committed: 1, Applied: 1, HeadHash: entry.Hash, DomainApplied: map[string]uint64{"native": 1}, Journal: []Entry{entry}, Domains: []SnapshotDomain{{Version: SnapshotDomainVersion, Domain: "native", Applied: 1, Payload: []byte(`{"fixture":true}`)}}})
	if err != nil {
		t.Fatal(err)
	}
	v, e := a.VerifyHashiCorpNativeState(t.Context(), source, hashicorpObservationLimits())
	requireZeroNativeVerification(t, v, e, ErrNotReady)
}

func TestVerifyHashiCorpNativeStateLegacyCommand(t *testing.T) {
	f, a, source := newNativeVerificationFixture(t, 1)
	r, err := a.hashicorpRuntime()
	if err != nil {
		t.Fatal(err)
	}
	state := a.Status()
	entry := Entry{Sequence: state.Last + 1, Epoch: state.Epoch, Incarnation: state.Incarnation, Domain: "alpha", Payload: []byte(`{"key":"legacy-tail","value":"compatible"}`), Previous: state.HeadHash}
	entry.Hash = entryHash(entry)
	command, err := encodeLegacyCommand(entry)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("exact fixture source image (hex): %x\nexact legacy command: %s", source, command)
	if _, err := r.node.ProposeInTerm(f.ctx, state.Term, command); err != nil {
		t.Fatal(err)
	}
	wm, err := a.readRaftWatermark()
	if err != nil || wm.Kind != "command" || wm.Sequence != entry.Sequence || wm.PayloadSHA256 != nativeVerificationSHA(command) {
		t.Fatalf("real legacy command was not durably applied: wm=%+v err=%v", wm, err)
	}
	verified, err := a.VerifyHashiCorpNativeState(f.ctx, source, hashicorpObservationLimits())
	if err != nil || verified.Application.Last != entry.Sequence || verified.FSM.PayloadSHA256 != nativeVerificationSHA(command) || len(verified.Domains) != 2 || verified.Domains[0].Entries != 1 {
		t.Fatalf("compatible legacy command must verify complete native contents: result=%+v err=%v", verified, err)
	}
}

func TestVerifyHashiCorpNativeStateAbortCommands(t *testing.T) {
	f, a, source := newNativeVerificationFixture(t, 1)
	r, err := a.hashicorpRuntime()
	if err != nil {
		t.Fatal(err)
	}
	beforeNative := make(map[string][]byte)
	for name, d := range f.domains[0] {
		payload, err := d.participant().Capture(f.ctx, SnapshotDomain{Version: SnapshotDomainVersion, Domain: name, Applied: a.Status().DomainApplied[name]})
		if err != nil {
			t.Fatal(err)
		}
		beforeNative[name] = payload
	}
	beforeFile, err := os.ReadFile(f.domains[0]["alpha"].file)
	if err != nil {
		t.Fatal(err)
	}
	for _, legacy := range []bool{false, true} {
		name := "canonical"
		if legacy {
			name = "legacy"
		}
		t.Run(name, func(t *testing.T) {
			state := a.Status()
			entry := Entry{Sequence: state.Last + 1, Epoch: state.Epoch, Incarnation: state.Incarnation, Domain: "alpha", Payload: []byte(`{"key":"abort-must-not-apply","value":"never"}`), Previous: state.HeadHash, Decision: "abort"}
			entry.Hash = entryHash(entry)
			command, err := EncodeCommand(entry)
			if legacy {
				command, err = encodeLegacyCommand(entry)
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("exact fixture source image (hex): %x\nexact abort command: %s", source, command)
			if _, err := r.node.ProposeInTerm(f.ctx, state.Term, command); err != nil {
				t.Fatal(err)
			}
			wm, err := a.readRaftWatermark()
			if err != nil || wm.Sequence != entry.Sequence || wm.PayloadSHA256 != nativeVerificationSHA(command) {
				t.Fatalf("actual abort FSM watermark=%+v err=%v", wm, err)
			}
			verified, err := a.VerifyHashiCorpNativeState(f.ctx, source, hashicorpObservationLimits())
			if err != nil || verified.Application.Last != entry.Sequence || verified.Application.Applied != entry.Sequence || verified.Application.DomainApplied["alpha"] != 1 || verified.FSM.PayloadSHA256 != nativeVerificationSHA(command) || len(verified.Domains) != 2 {
				t.Fatalf("actual applied abort must preserve empty native tail: result=%+v err=%v", verified, err)
			}
			for _, domain := range verified.Domains {
				if domain.Entries != 0 {
					t.Fatalf("abort leaked into native tail: %+v", domain)
				}
			}
		})
	}
	// The aborts advance the journal/FSM, while both full native maps and the
	// existing durable native file must remain byte-for-byte unchanged.
	for name, d := range f.domains[0] {
		payload, err := d.participant().Capture(f.ctx, SnapshotDomain{Version: SnapshotDomainVersion, Domain: name, Applied: a.Status().DomainApplied[name]})
		if err != nil || !bytes.Equal(payload, beforeNative[name]) {
			t.Fatalf("abort changed native %s: %v", name, err)
		}
	}
	afterFile, err := os.ReadFile(f.domains[0]["alpha"].file)
	if err != nil || !bytes.Equal(beforeFile, afterFile) {
		t.Fatalf("abort changed durable native bytes: %v", err)
	}
	var original []byte
	if err := a.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(fsmBucket)
		original = bytes.Clone(b.Get([]byte(raftFSMWatermarkKey)))
		wm, err := decodeRaftWatermark(original)
		if err != nil {
			return err
		}
		wm.PayloadSHA256 = string(bytes.Repeat([]byte("a"), 64))
		raw, err := json.Marshal(wm)
		if err != nil {
			return err
		}
		return b.Put([]byte(raftFSMWatermarkKey), raw)
	}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := a.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(fsmBucket).Put([]byte(raftFSMWatermarkKey), original) }); err != nil {
			t.Error(err)
		}
	}()
	beforeCalls := f.calls.Load()
	v, e := a.VerifyHashiCorpNativeState(f.ctx, source, hashicorpObservationLimits())
	requireZeroNativeVerification(t, v, e, ErrRaftFSMWatermark)
	if f.calls.Load() != beforeCalls {
		t.Fatal("bad abort hash reached native callback")
	}
}
