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
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

// These are real PrepareRootSet/PrepareSeed and elected mTLS Authority runtimes,
// not fabricated runtime flags or injected history DTOs. The existing fixture
// image contains three deterministic toy native domains at nonzero source
// Last=3. Its source database/fence/membership are explicit test assembly, not
// qualification of operator source drain, production native participants,
// cross-host execution, power loss, historical business or serving authority.
// Three voters here share this test process; they are not three OS processes.
type seedHistoryIndependentFixture struct {
	ctx    context.Context
	cancel context.CancelFunc
	source []byte
	nodes  []*Authority
	leader *Authority
	ports  []string
}

func newSeedHistoryIndependentFixture(t *testing.T, count, retain int, trailing uint64) *seedHistoryIndependentFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	f := &seedHistoryIndependentFixture{ctx: ctx, cancel: cancel}
	root := t.TempDir()
	manifest, source := seedProcessMigrationImage(t)
	image, err := DecodeAuthoritySnapshotImage(source)
	if err != nil {
		t.Fatal(err)
	}
	if image.Last != 3 || image.Fence != nil || image.FenceControl != nil || len(image.Domains) != 3 {
		t.Fatal("source fixture is not the unfenced nonempty three-domain seed image")
	}
	f.source = bytes.Clone(source)
	imageDir := filepath.Join(root, "image")
	if err := os.Mkdir(imageDir, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := PublishAuthoritySnapshotImageArtifact(imageDir, manifest, source, time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	sourceDir := filepath.Join(root, "source")
	seedHashiCorpRootSetSource(t, sourceDir, manifest, image)
	fenceID := seedDurableMigrationFence(t, sourceDir, manifest)
	membership := seedWeightedSourceMembershipEvidence(t, sourceDir, manifest, fenceID)
	ids := make([]string, count)
	listeners := make([]net.Listener, count)
	runtimeMembers := make([]hashicorpraft.Member, count)
	roots, states := make(map[string]string, count), make(map[string]string, count)
	// Cleanup is installed before constructors can fail. Stop every runtime
	// before rebinding any owned endpoint; no live voter or worker is abandoned.
	t.Cleanup(func() {
		cancel()
		for _, a := range f.nodes {
			if err := a.Close(); err != nil {
				t.Error(err)
			}
		}
		for _, listener := range listeners {
			if listener != nil {
				_ = listener.Close()
			}
		}
		for _, address := range f.ports {
			listener, err := net.Listen("tcp", address)
			if err != nil {
				t.Errorf("seed-history owned port did not release: %s: %v", address, err)
				continue
			}
			if err := listener.Close(); err != nil {
				t.Error(err)
			}
		}
		t.Logf("seed-history real runtime cleanup voters=%d owned_ports_rebound=%d", len(f.nodes), len(f.ports))
	})
	for i := range ids {
		ids[i] = fmt.Sprintf("seed-history-%d", i+1)
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = listener
		f.ports = append(f.ports, listener.Addr().String())
		runtimeMembers[i] = hashicorpraft.Member{ID: ids[i], Address: listener.Addr().String()}
		roots[ids[i]] = filepath.Join(root, ids[i])
		states[ids[i]] = filepath.Join(roots[ids[i]], hashicorpStateDirName)
	}
	tlsFixture := buildAuthorityHCTestTLS(t, root, ids)
	members := make([]HashiCorpTargetMember, count)
	for i, id := range ids {
		members[i] = HashiCorpTargetMember{NodeID: id, Address: runtimeMembers[i].Address, PeerNodeID: "raft:" + id, Incarnation: manifest.Source.Incarnation, Epoch: manifest.Source.Epoch, CertificateFingerprint: tlsFixture.pins[id]}
	}
	target, err := NewHashiCorpTargetManifest(manifest, manifest.Source.ClusterID, "seed-history-group", 4, manifest.Source.Epoch, members, time.Date(2026, 12, 4, 12, 0, 1, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := PrepareHashiCorpAuthorityRootSet(sourceDir, target, roots, filepath.Join(root, "root-quarantine")); err != nil {
		t.Fatal(err)
	}
	inventory, err := PrepareHashiCorpAuthoritySeed(HashiCorpAuthoritySeedSpec{Authority: manifest, Target: target, SourceDirectory: sourceDir, SourceFenceID: fenceID, SourceMembershipPath: membership, ImageDir: imageDir, Destinations: states, Quarantine: filepath.Join(root, "seed-quarantine"), Inventory: filepath.Join(root, "seed-inventory.json")})
	if err != nil || len(inventory.Members) != count {
		t.Fatalf("real seed materialization: members=%d err=%v", len(inventory.Members), err)
	}
	for i, id := range ids {
		transport, err := loadAuthorityHCTransport(authorityHCProcessSpec{NodeID: id, CertFile: filepath.Join(root, id+".crt"), KeyFile: filepath.Join(root, id+".key"), CAFile: tlsFixture.caFile, Peers: tlsFixture.pins})
		if err != nil {
			t.Fatal(err)
		}
		listener := listeners[i]
		transport.Listen = func(string, string) (net.Listener, error) { return listener, nil }
		cfg := Config{Directory: roots[id], ClusterID: target.ClusterID, NodeID: id, PeerNodeID: "raft:" + id, Incarnation: manifest.Source.Incarnation, Epoch: manifest.Source.Epoch, Role: Follower, Engine: EngineHashiCorpRaft, EngineVersion: EngineVersionV1, ReplicationTimeout: 3 * time.Second,
			Hashicorp: &HashicorpConfig{GroupID: target.GroupID, Generation: target.Generation, Bind: runtimeMembers[i].Address, Advertise: runtimeMembers[i].Address, Members: runtimeMembers, Transport: transport, Heartbeat: 100 * time.Millisecond, Election: 100 * time.Millisecond, LeaderLease: 50 * time.Millisecond, SnapshotThreshold: 1 << 20, SnapshotInterval: time.Hour, TrailingLogs: trailing, RetainSnapshots: retain}}
		a, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		f.nodes = append(f.nodes, a)
		for _, domain := range image.Domains {
			d, err := newAuthorityHCDomain(cfg.Directory, domain.Domain)
			if err != nil {
				t.Fatal(err)
			}
			if err := a.Register(domain.Domain, d.apply); err != nil {
				t.Fatal(err)
			}
			if err := a.RegisterWatermark(domain.Domain, d.watermark); err != nil {
				t.Fatal(err)
			}
			participant := d.participant()
			participant.Verify = func(call context.Context, cut SnapshotDomain, tail NativeSnapshotReplay) error {
				if tail.Version != 1 || tail.SourceLast < cut.Applied {
					return errors.New("invalid seed-history test native source")
				}
				previous := tail.SourceLast
				for _, entry := range tail.Entries {
					if err := call.Err(); err != nil {
						return err
					}
					if entry.Domain != cut.Domain || entry.Decision != "commit" || entry.Sequence <= previous || entry.Sequence > tail.Applied {
						return errors.New("invalid seed-history test native tail")
					}
					previous = entry.Sequence
				}
				var expected authorityHCDomainImage
				if err := json.Unmarshal(cut.Payload, &expected); err != nil {
					return err
				}
				d.mu.Lock()
				defer d.mu.Unlock()
				return d.verifyStartupReplayLocked(call, cut, expected, SnapshotStartupReplayProof{Version: tail.Version, Applied: tail.Applied, Entries: tail.Entries})
			}
			if err := a.RegisterSnapshotParticipant(domain.Domain, participant); err != nil {
				t.Fatal(err)
			}
		}
		if err := a.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	hashicorpReadWaitUntil(t, ctx, "actual seeded leader activation", func() bool {
		for _, a := range f.nodes {
			if a.Status().Active {
				f.leader = a
				return true
			}
		}
		return false
	})
	hashicorpReadWaitUntil(t, ctx, "all actual seeded native application cuts", func() bool {
		for _, a := range f.nodes {
			s := a.Status()
			if s.Last != image.Last || s.Applied != image.Applied || s.HeadHash != image.HeadHash || !reflect.DeepEqual(s.DomainApplied, image.DomainApplied) {
				return false
			}
		}
		return true
	})
	return f
}

func requireZeroSeedHistoryIndependent(t *testing.T, got HashiCorpSeedHistoryVerification, err, want error) {
	t.Helper()
	if err == nil || (want != nil && !errors.Is(err, want)) || !reflect.DeepEqual(got, HashiCorpSeedHistoryVerification{}) {
		t.Fatalf("want zero/error %v, got %+v / %v", want, got, err)
	}
}

func seedHistoryIndependentObserved(t *testing.T, f *seedHistoryIndependentFixture) hashicorpraft.DurableStateObservation {
	t.Helper()
	r, err := f.leader.hashicorpRuntime()
	if err != nil {
		t.Fatal(err)
	}
	out, err := r.node.ObserveDurableState(f.ctx, hashicorpObservationLimits())
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestSeedHistoryIndependentRealSeedSingleAndThreeVoters(t *testing.T) {
	for _, count := range []int{1, 3} {
		t.Run(fmt.Sprintf("voters-%d", count), func(t *testing.T) {
			f := newSeedHistoryIndependentFixture(t, count, 4, 1024)
			original := bytes.Clone(f.source)
			before := f.leader.Status()
			if _, err := f.leader.Commit(f.ctx, "namespace", []byte(`{"key":"post-seed-business","value":"allowed by history-only API"}`)); err != nil {
				t.Fatal(err)
			}
			got, err := f.leader.VerifyHashiCorpSeedHistory(f.ctx, f.source, hashicorpObservationLimits())
			if err != nil {
				t.Fatal(err)
			}
			h := got.History
			if got.Version != 1 || h.Version != 1 || got.Durable.Version != 1 || h.SeedID == "" || h.SeedIndex != 1 || h.SeedTerm != 1 || h.SourceImageSHA256 != nativeVerificationSHA(original) || h.Through != got.Durable.CoveredThrough || h.ThroughTerm != got.Durable.Native.RaftBefore.Term || h.LogCount != h.Through-1 || h.LogCount != h.Commands+h.Configurations+h.Noops+h.Barriers || h.Commands == 0 || h.Barriers == 0 || got.Durable.Native.Application.Last != before.Last+1 {
				t.Fatalf("incomplete real seed history: %+v", got)
			}
			for _, digest := range []string{got.SHA256, h.SeedMetadataSHA256, h.SeedStateSHA256, h.LogsSHA256} {
				if !isLowerHex(digest, 64) {
					t.Fatalf("invalid summary digest: %q", digest)
				}
			}
			want := got.SHA256
			got.SHA256 = ""
			raw, err := json.Marshal(got)
			if err != nil || nativeVerificationSHA(raw) != want {
				t.Fatalf("outer exact digest mismatch: %v", err)
			}
			observed := seedHistoryIndependentObserved(t, f)
			found := false
			for _, snapshot := range observed.Snapshots {
				if snapshot.ID == h.SeedID {
					found = true
					if snapshot.Meta.Index != 1 || snapshot.Meta.Term != 1 || snapshot.PayloadSHA256 != h.SourceImageSHA256 || snapshot.MetadataSHA256 != h.SeedMetadataSHA256 || snapshot.StateSHA256 != h.SeedStateSHA256 || snapshot.Envelope.NodeID != h.SeedProducerNodeID || snapshot.Envelope.PeerNodeID != h.SeedProducerPeerNodeID || !bytes.Equal(snapshot.Payload, original) {
						t.Fatalf("summary not bound to actual persisted seed: %+v", snapshot)
					}
				}
			}
			if !found {
				t.Fatal("summary named an absent seed")
			}
			var commands, configs, noops, barriers uint64
			var tail []raft.Log
			for _, entry := range observed.Store.Store.Logs {
				if entry.Index < 2 || entry.Index > h.Through {
					continue
				}
				tail = append(tail, entry)
				switch entry.Type {
				case raft.LogCommand:
					commands++
				case raft.LogConfiguration:
					configs++
				case raft.LogNoop:
					noops++
				case raft.LogBarrier:
					barriers++
				default:
					t.Fatalf("unexpected actual log type: %v", entry.Type)
				}
			}
			if commands != h.Commands || configs != h.Configurations || noops != h.Noops || barriers != h.Barriers {
				t.Fatalf("summary counts differ from actual owned logs: %+v", h)
			}
			summary := h
			summary.LogsSHA256 = ""
			rawHistory, err := json.Marshal(struct {
				History HashiCorpSeedHistory `json:"history"`
				Logs    []raft.Log           `json:"logs"`
			}{summary, tail})
			if err != nil || nativeVerificationSHA(rawHistory) != h.LogsSHA256 {
				t.Fatalf("complete owned log digest mismatch: %v", err)
			}
			if len(tail) > 0 {
				changed := append([]raft.Log(nil), tail...)
				changed[0].Extensions = append(append([]byte(nil), changed[0].Extensions...), 0xff)
				altered, err := json.Marshal(struct {
					History HashiCorpSeedHistory `json:"history"`
					Logs    []raft.Log           `json:"logs"`
				}{summary, changed})
				if err != nil || nativeVerificationSHA(altered) == h.LogsSHA256 {
					t.Fatal("owned full-log digest omitted Extensions")
				}
			}
			// A returned map must not alias active Authority state or source.
			got.Durable.Native.Application.DomainApplied["namespace"] = 999
			if f.leader.Status().DomainApplied["namespace"] == 999 || !bytes.Equal(f.source, original) {
				t.Fatal("summary aliases Authority/source ownership")
			}
			t.Logf("seed-history voters=%d source_last=%d seed=%s through=%d term=%d logs=%d commands=%d configurations=%d noops=%d barriers=%d logs_sha=%s", count, before.Last, h.SeedID, h.Through, h.ThroughTerm, h.LogCount, h.Commands, h.Configurations, h.Noops, h.Barriers, h.LogsSHA256)
			if count == 3 {
				for _, a := range f.nodes {
					if a == f.leader {
						continue
					}
					zero, err := a.VerifyHashiCorpSeedHistory(f.ctx, f.source, hashicorpObservationLimits())
					requireZeroSeedHistoryIndependent(t, zero, err, ErrNotLeader)
					if err := a.Close(); err != nil {
						t.Fatal(err)
					}
				}
				lost, stop := context.WithTimeout(f.ctx, 250*time.Millisecond)
				zero, err := f.leader.VerifyHashiCorpSeedHistory(lost, f.source, hashicorpObservationLimits())
				stop()
				requireZeroSeedHistoryIndependent(t, zero, err, nil)
			}
		})
	}
}

func TestSeedHistoryIndependentInstallClearRemainsRejectedAfterCompaction(t *testing.T) {
	f := newSeedHistoryIndependentFixture(t, 1, 4, 1)
	if _, err := f.leader.VerifyHashiCorpSeedHistory(f.ctx, f.source, hashicorpObservationLimits()); err != nil {
		t.Fatal(err)
	}
	s := f.leader.Status()
	fence := testMigrationFence()
	fence.MigrationID, fence.AuthorityMigrationID, fence.NativeMigrationID = strings.Repeat("c", 32), strings.Repeat("d", 32), strings.Repeat("e", 32)
	fence.Source = MigrationCut{Engine: EngineHashiCorpRaft, EngineVersion: EngineVersionV1, ClusterID: s.ClusterID, NodeID: s.NodeID, Incarnation: s.Incarnation, Epoch: s.Epoch, Last: s.Last, Committed: s.Committed, Applied: s.Applied, HeadHash: s.HeadHash}
	fence.Destination = MigrationEngine{Engine: EngineHashiCorpRaft, Version: EngineVersionV1}
	if err := f.leader.InstallMigrationFence(f.ctx, fence); err != nil {
		t.Fatal(err)
	}
	if err := f.leader.ClearMigrationFence(f.ctx, fence.MigrationID); err != nil {
		t.Fatal(err)
	}
	hashicorpReadWaitUntil(t, f.ctx, "reactivation after actual foreign clear", func() bool { return f.leader.Status().Active })
	if _, err := f.leader.Commit(f.ctx, "namespace", []byte(`{"key":"after-clear","value":"ordinary"}`)); err != nil {
		t.Fatal(err)
	}
	old, err := f.leader.VerifyHashiCorpDurableState(f.ctx, f.source, hashicorpObservationLimits())
	if err != nil || old.Control == nil || old.Control.Operation != migrationFenceCommandClear {
		t.Fatalf("legacy verifier must preserve lawful install-clear recovery: %+v %v", old, err)
	}
	zero, err := f.leader.VerifyHashiCorpSeedHistory(f.ctx, f.source, hashicorpObservationLimits())
	requireZeroSeedHistoryIndependent(t, zero, err, ErrSeedHistoryControl)
	clearIndex := old.Control.Index
	// Real snapshots/compaction must not turn erased control coverage into a
	// clean-history result. The old recovery verifier intentionally remains
	// compatible with checkpoint-covered clear metadata.
	for i := 0; i < 3; i++ {
		if err := f.leader.LeaderBarrier(f.ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.leader.CreateHashiCorpSnapshot(f.ctx); err != nil {
		t.Fatal(err)
	}
	old, err = f.leader.VerifyHashiCorpDurableState(f.ctx, f.source, hashicorpObservationLimits())
	if err != nil {
		t.Fatalf("legacy verifier rejected valid compacted clear: %v", err)
	}
	observed := seedHistoryIndependentObserved(t, f)
	seedPresent := false
	for _, snapshot := range observed.Snapshots {
		seedPresent = seedPresent || snapshot.Meta.Index == 1 && snapshot.Meta.Term == 1
	}
	if !seedPresent || len(observed.Store.Store.Logs) == 0 || observed.Store.Store.Logs[0].Index <= clearIndex {
		t.Fatalf("actual retained seed/control compaction not established: seed=%v clear=%d logs=%+v", seedPresent, clearIndex, observed.Store.Store.Logs)
	}
	zero, err = f.leader.VerifyHashiCorpSeedHistory(f.ctx, f.source, hashicorpObservationLimits())
	requireZeroSeedHistoryIndependent(t, zero, err, ErrSeedHistoryControl)
	t.Logf("real seed install-clear index=%d compacted_first=%d legacy_durable_pass=true new_control_refusal=true", clearIndex, observed.Store.Store.Logs[0].Index)
}

func TestSeedHistoryIndependentSeedRetentionAndLogCoverageFailClosed(t *testing.T) {
	for _, retain := range []int{1, 4} {
		t.Run(fmt.Sprintf("retain-%d", retain), func(t *testing.T) {
			f := newSeedHistoryIndependentFixture(t, 1, retain, 1)
			if _, err := f.leader.VerifyHashiCorpSeedHistory(f.ctx, f.source, hashicorpObservationLimits()); err != nil {
				t.Fatal(err)
			}
			// Move the completed FSM off the seed snapshot before retention
			// removes it. The old verifier still requires its exact snapshot
			// anchor; establish lawful application recovery before comparing.
			if _, err := f.leader.Commit(f.ctx, "namespace", []byte(`{"key":"retention-anchor","value":"committed before snapshot"}`)); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 3; i++ {
				if err := f.leader.LeaderBarrier(f.ctx); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.leader.CreateHashiCorpSnapshot(f.ctx); err != nil {
				t.Fatal(err)
			}
			old, err := f.leader.VerifyHashiCorpDurableState(f.ctx, f.source, hashicorpObservationLimits())
			if err != nil {
				t.Fatalf("legacy checkpoint recovery must remain available: %v", err)
			}
			observed := seedHistoryIndependentObserved(t, f)
			seedPresent := false
			for _, snapshot := range observed.Snapshots {
				seedPresent = seedPresent || snapshot.Meta.Index == 1 && snapshot.Meta.Term == 1
			}
			if seedPresent != (retain > 1) || len(observed.Store.Store.Logs) == 0 || observed.Store.Store.Logs[0].Index <= 2 {
				t.Fatalf("actual retention/gap fixture incomplete: retain=%d seed=%v logs=%+v", retain, seedPresent, observed.Store.Store.Logs)
			}
			zero, err := f.leader.VerifyHashiCorpSeedHistory(f.ctx, f.source, hashicorpObservationLimits())
			requireZeroSeedHistoryIndependent(t, zero, err, ErrSeedHistoryUnavailable)
			t.Logf("seed-history retention retain=%d seed_present=%v first_log=%d old_base=%s through=%d", retain, seedPresent, observed.Store.Store.Logs[0].Index, old.BaseID, old.CoveredThrough)
		})
	}
}

func TestSeedHistoryIndependentInputsLimitsAndActualMalformedCommand(t *testing.T) {
	f := newSeedHistoryIndependentFixture(t, 1, 4, 1024)
	limits := hashicorpObservationLimits()
	t.Run("nil-authority", func(t *testing.T) {
		var a *Authority
		got, err := a.VerifyHashiCorpSeedHistory(f.ctx, f.source, limits)
		requireZeroSeedHistoryIndependent(t, got, err, ErrClosed)
	})
	t.Run("nil-context", func(t *testing.T) {
		got, err := f.leader.VerifyHashiCorpSeedHistory(nil, f.source, limits)
		requireZeroSeedHistoryIndependent(t, got, err, nil)
	})
	t.Run("empty-image", func(t *testing.T) {
		got, err := f.leader.VerifyHashiCorpSeedHistory(f.ctx, nil, limits)
		requireZeroSeedHistoryIndependent(t, got, err, nil)
	})
	t.Run("unknown-image", func(t *testing.T) {
		got, err := f.leader.VerifyHashiCorpSeedHistory(f.ctx, []byte("not CPFSAIM1"), limits)
		requireZeroSeedHistoryIndependent(t, got, err, nil)
	})
	t.Run("zero-limits", func(t *testing.T) {
		got, err := f.leader.VerifyHashiCorpSeedHistory(f.ctx, f.source, raftstore.ObservationLimits{})
		requireZeroSeedHistoryIndependent(t, got, err, raftstore.ErrObservationLimit)
	})
	t.Run("small-record-budget", func(t *testing.T) {
		got, err := f.leader.VerifyHashiCorpSeedHistory(f.ctx, f.source, raftstore.ObservationLimits{Records: 1, Bytes: limits.Bytes})
		requireZeroSeedHistoryIndependent(t, got, err, raftstore.ErrObservationLimit)
	})
	t.Run("small-byte-budget", func(t *testing.T) {
		got, err := f.leader.VerifyHashiCorpSeedHistory(f.ctx, f.source, raftstore.ObservationLimits{Records: limits.Records, Bytes: 1})
		requireZeroSeedHistoryIndependent(t, got, err, raftstore.ErrObservationLimit)
	})
	t.Run("cancel-before-barrier", func(t *testing.T) {
		ctx, cancel := context.WithCancel(f.ctx)
		cancel()
		before := f.leader.RaftStatus()
		got, err := f.leader.VerifyHashiCorpSeedHistory(ctx, f.source, limits)
		requireZeroSeedHistoryIndependent(t, got, err, context.Canceled)
		if after := f.leader.RaftStatus(); after.Last != before.Last {
			t.Fatalf("pre-canceled verifier appended: before=%+v after=%+v", before, after)
		}
	})
	t.Run("current-image-cannot-replace-original-seed", func(t *testing.T) {
		later, err := f.leader.CaptureAuthoritySnapshotImage(f.ctx)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Equal(later, f.source) {
			t.Fatal("current member capture did not differ from source producer image")
		}
		if _, err := f.leader.VerifyHashiCorpDurableState(f.ctx, later, limits); err != nil {
			t.Fatalf("legacy full verifier rejected lawful current image: %v", err)
		}
		got, err := f.leader.VerifyHashiCorpSeedHistory(f.ctx, later, limits)
		requireZeroSeedHistoryIndependent(t, got, err, ErrSeedHistoryUnavailable)
	})
	t.Run("unknown-actual-committed-command", func(t *testing.T) {
		r, err := f.leader.hashicorpRuntime()
		if err != nil {
			t.Fatal(err)
		}
		before := f.leader.RaftStatus()
		if _, err := r.node.ProposeInTerm(f.ctx, before.Term, []byte(`{"unknown_seed_history_command":true}`)); err == nil {
			t.Fatal("actual malformed committed command unexpectedly applied")
		}
		got, err := f.leader.VerifyHashiCorpSeedHistory(f.ctx, f.source, limits)
		requireZeroSeedHistoryIndependent(t, got, err, nil)
	})
}
